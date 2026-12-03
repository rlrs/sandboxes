package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"

	"github.com/klauspost/compress/zstd"
)

const (
	blockBytes              = 4096
	chunkBytes              = 256 * 1024
	maxPackBytes            = 64 << 20
	maxBootstrapBytes       = 128 << 20
	maxChunkMapBytes        = 48 << 20
	maxTailBytes            = 256 << 20
	maxMapEntries           = 1 << 20
	maxRegions              = 254
	maxClen                 = chunkBytes + 4096
	maxLocatorJSON          = 16 << 20
	flagRaw           uint8 = 0
	flagZstd          uint8 = 1

	packHeaderSize    = 16
	packEntrySize     = 49 // <32sIIIB4x
	packTrailerSize   = 48 // <QI32s4s
	tailHeaderSize    = 12 // <8sI
	tailEntrySize     = 45 // <QI32s?
	locatorHeaderSize = 24 // <8sQII
	locatorEntrySize  = 13 // <IIIB
	erofsSuperMagic   = 0xE0F5E1E2
)

var (
	mapMagic     = [8]byte{'U', 'C', 'C', 'M', 'A', 'P', 0, 1}
	trailerMagic = [4]byte{'U', 'C', 'P', 'T'}
	tailMagic    = [8]byte{'U', 'C', 'T', 'A', 'I', 'L', 0, 1}
	locatorMagic = [8]byte{'U', 'C', 'L', 'O', 'C', 0, 0, 1}

	objectKeyRe  = regexp.MustCompile(`^packs/([0-9a-f]{2})/([0-9a-f]{64})\.pack$|^meta/([0-9a-f]{64})\.(boot\.zst|map|tail|layout)$`)
	metaKinds    = map[string]string{"boot.zst": "boot", "map": "map", "tail": "tail", "layout": "layout"}
	errNotObject = errors.New("not a chunk store object")
)

func objectIdentity(rel string) (string, string, error) {
	m := objectKeyRe.FindStringSubmatch(rel)
	if m == nil || (m[1] != "" && m[1] != m[2][:2]) {
		return "", "", errNotObject
	}
	if m[2] != "" {
		return m[2], "pack", nil
	}
	return m[3], metaKinds[m[4]], nil
}

func objectKey(digest, kind string) string {
	switch kind {
	case "pack":
		return fmt.Sprintf("packs/%s/%s.pack", digest[:2], digest)
	case "boot":
		return fmt.Sprintf("meta/%s.boot.zst", digest)
	default:
		return fmt.Sprintf("meta/%s.%s", digest, kind)
	}
}

func prefixedKey(prefix, rel string) string {
	if prefix == "" {
		return rel
	}
	return prefix + "/" + rel
}

func requireDigest(s string) (string, error) {
	m := digestRe.FindStringSubmatch(s)
	if m == nil {
		return "", errors.New("expected sha256:<64 hex> digest")
	}
	return m[1], nil
}

// --- Packed wire structs (little-endian, matching sandboxes/chunk_store.py) ---

type packEntry struct {
	ID     [32]byte
	Offset uint32
	Clen   uint32
	Ulen   uint32
	Flags  uint8
	_      [4]byte
}

type packTrailer struct {
	FooterLen uint64
	Count     uint32
	FooterSHA [32]byte
	Magic     [4]byte
}

func parsePackTail(tail []byte, packSize int64) ([]packEntry, int64, error) {
	if len(tail) < packTrailerSize || packSize <= 0 || packSize > maxPackBytes || int64(len(tail)) > packSize {
		return nil, 0, errors.New("invalid pack tail")
	}
	var tr packTrailer
	_ = binary.Read(bytes.NewReader(tail[len(tail)-packTrailerSize:]), binary.LittleEndian, &tr)
	if tr.Magic != trailerMagic || tr.FooterLen != uint64(tr.Count)*packEntrySize ||
		tr.FooterLen > uint64(packSize-packTrailerSize) || uint64(packSize)-tr.FooterLen-packTrailerSize < packHeaderSize {
		return nil, 0, errors.New("invalid pack trailer")
	}
	need := int64(tr.FooterLen) + packTrailerSize
	if need > int64(len(tail)) {
		return nil, need, nil
	}
	footer := tail[len(tail)-int(need) : len(tail)-packTrailerSize]
	if sha256.Sum256(footer) != tr.FooterSHA {
		return nil, 0, errors.New("pack footer digest mismatch")
	}
	entries := make([]packEntry, tr.Count)
	_ = binary.Read(bytes.NewReader(footer), binary.LittleEndian, entries)
	for i := 1; i < len(entries); i++ {
		if bytes.Compare(entries[i-1].ID[:], entries[i].ID[:]) >= 0 {
			return nil, 0, errors.New("pack footer is not sorted by chunk id")
		}
	}
	byOff := append([]packEntry(nil), entries...)
	sort.Slice(byOff, func(i, j int) bool { return byOff[i].Offset < byOff[j].Offset })
	dataEnd, end := uint64(packSize)-tr.FooterLen-packTrailerSize, uint64(packHeaderSize)
	for _, e := range byOff {
		if uint64(e.Offset) < end || uint64(e.Offset)+uint64(e.Clen) > dataEnd ||
			(e.Flags != flagRaw && e.Flags != flagZstd) || e.Ulen == 0 || e.Ulen > chunkBytes ||
			e.Clen == 0 || e.Clen > maxClen || (e.Flags == flagRaw && e.Clen != e.Ulen) {
			return nil, 0, errors.New("invalid pack footer entry")
		}
		end = uint64(e.Offset) + uint64(e.Clen)
	}
	return entries, 0, nil
}

func decodeChunkMapIDs(payload []byte) ([][32]byte, error) {
	var hdr struct {
		Magic         [8]byte
		BootstrapSize uint64
		DeviceSize    uint64
		Regions       uint32
		Entries       uint32
	}
	r := bytes.NewReader(payload)
	if err := binary.Read(r, binary.LittleEndian, &hdr); err != nil || hdr.Magic != mapMagic ||
		hdr.BootstrapSize == 0 || hdr.BootstrapSize > maxBootstrapBytes ||
		hdr.Regions > maxRegions || hdr.Entries > maxMapEntries ||
		len(payload) != 32+int(hdr.Regions)*40+int(hdr.Entries)*44 {
		return nil, errors.New("invalid chunk map encoding")
	}
	regions := make([]struct {
		Blob   [32]byte
		Mapped uint32
		Blocks uint32
	}, hdr.Regions)
	_ = binary.Read(r, binary.LittleEndian, regions)
	end := ((hdr.BootstrapSize + blockBytes - 1) / blockBytes) * blockBytes
	for _, reg := range regions {
		if uint64(reg.Mapped)*blockBytes < end || reg.Blocks == 0 {
			return nil, errors.New("chunk map regions overlap")
		}
		end = (uint64(reg.Mapped) + uint64(reg.Blocks)) * blockBytes
	}
	if hdr.DeviceSize != end {
		return nil, errors.New("chunk map device size differs from its regions")
	}
	entries := make([]struct {
		Offset uint64
		Size   uint32
		ID     [32]byte
	}, hdr.Entries)
	_ = binary.Read(r, binary.LittleEndian, entries)
	ids := make([][32]byte, len(entries))
	var prev uint64
	regIdx := 0
	for i, e := range entries {
		if e.Offset%blockBytes != 0 || e.Offset < prev || e.Size == 0 || e.Size > chunkBytes {
			return nil, errors.New("chunk map entries are not sorted, aligned and disjoint")
		}
		for regIdx < len(regions) && e.Offset >= (uint64(regions[regIdx].Mapped)+uint64(regions[regIdx].Blocks))*blockBytes {
			regIdx++
		}
		if regIdx == len(regions) || e.Offset < uint64(regions[regIdx].Mapped)*blockBytes ||
			e.Offset+uint64(e.Size) > (uint64(regions[regIdx].Mapped)+uint64(regions[regIdx].Blocks))*blockBytes {
			return nil, errors.New("chunk map entry lies outside every blob region")
		}
		prev, ids[i] = e.Offset+uint64(e.Size), e.ID
	}
	return ids, nil
}

func parseBootstrapDevicesZstd(compressed []byte, expectedDigest string) ([]string, error) {
	dec, err := zstd.NewReader(bytes.NewReader(compressed), zstd.WithDecoderMaxMemory(maxBootstrapBytes+1<<20))
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	data, err := io.ReadAll(io.LimitReader(dec, maxBootstrapBytes+1))
	if err != nil || len(data) > maxBootstrapBytes {
		return nil, errors.New("invalid zstd bootstrap")
	}
	sum := sha256.Sum256(data)
	if "sha256:"+hex.EncodeToString(sum[:]) != expectedDigest {
		return nil, errors.New("bootstrap identity mismatch")
	}
	sz := uint64(len(data))
	if sz < 1024+128+40 || sz%blockBytes != 0 || binary.LittleEndian.Uint32(data[1024:]) != erofsSuperMagic ||
		data[1024+12] != 12 || binary.LittleEndian.Uint32(data[1024+128+20:]) != chunkBytes {
		return nil, errors.New("unsupported RAFS v6 bootstrap")
	}
	flags := binary.LittleEndian.Uint64(data[1024+128:])
	if flags&0x8 == 0 || flags&0x4 != 0 || flags&0x80 == 0 {
		return nil, errors.New("RAFS bootstrap must use sha256 and zstd")
	}
	extra, slotoff := binary.LittleEndian.Uint16(data[1024+86:]), binary.LittleEndian.Uint16(data[1024+88:])
	if extra > maxRegions || uint64(slotoff)*128+uint64(extra)*128 > sz {
		return nil, errors.New("RAFS bootstrap tables exceed bootstrap")
	}
	devices := make([]string, 0, extra)
	for i := uint16(0); i < extra; i++ {
		off := int(slotoff+i) * 128
		blobID := string(bytes.TrimRight(data[off:off+64], "\x00"))
		if !hex64Re.MatchString(blobID) || binary.LittleEndian.Uint32(data[off+64:]) == 0 || binary.LittleEndian.Uint32(data[off+68:]) == 0 {
			return nil, errors.New("invalid RAFS device slot")
		}
		devices = append(devices, blobID)
	}
	return devices, nil
}

type tailEntry struct {
	Offset     uint64
	Size       uint32
	ID         [32]byte
	Compressed uint8
}

func decodeTailTable(payload []byte) ([]tailEntry, int64, error) {
	if len(payload) < tailHeaderSize || [8]byte(payload[:8]) != tailMagic {
		return nil, 0, errors.New("invalid nydus blob tail")
	}
	count := int64(binary.LittleEndian.Uint32(payload[8:]))
	tableEnd := tailHeaderSize + count*tailEntrySize
	if count > maxMapEntries || int64(len(payload)) < tableEnd {
		return nil, 0, errors.New("invalid nydus blob tail")
	}
	entries := make([]tailEntry, count)
	_ = binary.Read(bytes.NewReader(payload[tailHeaderSize:tableEnd]), binary.LittleEndian, entries)
	var end uint64
	for _, e := range entries {
		if e.Offset != end {
			return nil, 0, errors.New("a blob's chunks do not fill it from 0")
		}
		end = e.Offset + uint64(e.Size)
	}
	return entries, tableEnd, nil
}

type locatedChunk struct {
	Pack   uint32
	Offset uint32
	Clen   uint32
	Flags  uint8
}

func encodeLocator(epoch int64, packs [][2]string, entries []locatedChunk, meta map[string]string) ([]byte, error) {
	if meta == nil {
		meta = map[string]string{}
	}
	if packs == nil {
		packs = [][2]string{}
	}
	doc, err := json.Marshal(struct {
		Meta  map[string]string `json:"meta"`
		Packs [][2]string       `json:"packs"`
	}{meta, packs})
	if err != nil || len(doc) > maxLocatorJSON {
		return nil, errors.New("invalid chunk locator")
	}
	var buf bytes.Buffer
	buf.Grow(locatorHeaderSize + len(doc) + len(entries)*locatorEntrySize)
	_ = binary.Write(&buf, binary.LittleEndian, struct {
		Magic   [8]byte
		Epoch   uint64
		Entries uint32
		JSONLen uint32
	}{locatorMagic, uint64(epoch), uint32(len(entries)), uint32(len(doc))})
	buf.Write(doc)
	_ = binary.Write(&buf, binary.LittleEndian, entries)
	return buf.Bytes(), nil
}

func decodeLocator(payload []byte) ([]string, []locatedChunk, bool) {
	if len(payload) < locatorHeaderSize || [8]byte(payload[:8]) != locatorMagic {
		return nil, nil, false
	}
	count, jSize := int64(binary.LittleEndian.Uint32(payload[16:])), int64(binary.LittleEndian.Uint32(payload[20:]))
	body := locatorHeaderSize + jSize
	if jSize > maxLocatorJSON || count > maxMapEntries || int64(len(payload)) != body+count*locatorEntrySize {
		return nil, nil, false
	}
	var doc struct {
		Packs [][2]string `json:"packs"`
	}
	if json.Unmarshal(payload[locatorHeaderSize:body], &doc) != nil {
		return nil, nil, false
	}
	packs, seen := make([]string, len(doc.Packs)), make(map[string]bool, len(doc.Packs))
	for i, p := range doc.Packs {
		if !hex64Re.MatchString(p[0]) || seen[p[0]] {
			return nil, nil, false
		}
		packs[i], seen[p[0]] = p[0], true
	}
	entries := make([]locatedChunk, count)
	_ = binary.Read(bytes.NewReader(payload[body:]), binary.LittleEndian, entries)
	for _, c := range entries {
		if int(c.Pack) >= len(packs) || c.Offset < packHeaderSize || c.Clen == 0 || c.Clen > maxClen ||
			uint64(c.Offset)+uint64(c.Clen) > maxPackBytes || c.Flags > 1 {
			return nil, nil, false
		}
	}
	return packs, entries, true
}
