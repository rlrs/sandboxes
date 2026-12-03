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
	"strings"

	"github.com/klauspost/compress/zstd"
)

// Constants matching sandboxes/chunk_store.py and sandboxes/environment_artifact.py.
const (
	blockBytes              = 4096
	chunkBytes              = 256 * 1024
	maxPackBytes            = 64 * 1024 * 1024
	maxBootstrapBytes       = 128 * 1024 * 1024
	maxChunkMapBytes        = 48 * 1024 * 1024
	maxTailBytes            = 256 * 1024 * 1024
	maxMapEntries           = 1 << 20
	maxRegions              = 254
	maxClen                 = chunkBytes + 4096
	maxLocatorJSON          = 16 * 1024 * 1024
	maxLocatorPacks         = 1 << 16
	flagRaw           uint8 = 0
	flagZstd          uint8 = 1

	packHeaderSize    = 16
	packEntrySize     = 49 // <32sIIIB4x
	packTrailerSize   = 48 // <QI32s4s
	mapHeaderSize     = 32 // <8sQQII
	mapRegionSize     = 40 // <32sII
	mapEntrySize      = 44 // <QI32s
	tailHeaderSize    = 12 // <8sI
	tailEntrySize     = 45 // <QI32s?
	locatorHeaderSize = 24 // <8sQII
	locatorEntrySize  = 13 // <IIIB

	rafsChunkInfoSize = 80
	rafsFlagSHA256    = 0x8
	rafsFlagBLAKE3    = 0x4
	rafsFlagZSTD      = 0x80
	erofsSuperMagic   = 0xE0F5E1E2
)

var (
	mapMagic     = []byte("UCCMAP\x00\x01")
	trailerMagic = []byte("UCPT")
	tailMagic    = []byte("UCTAIL\x00\x01")
	locatorMagic = []byte("UCLOC\x00\x00\x01")

	objectKeyRe = regexp.MustCompile(`^packs/([0-9a-f]{2})/([0-9a-f]{64})\.pack$|^meta/([0-9a-f]{64})\.(boot\.zst|map|tail|layout)$`)
	metaKinds   = map[string]string{"boot.zst": "boot", "map": "map", "tail": "tail", "layout": "layout"}
)

var errNotObject = errors.New("not a chunk store object")

func objectIdentity(relative string) (digest, kind string, err error) {
	match := objectKeyRe.FindStringSubmatch(relative)
	if match == nil || (match[1] != "" && match[1] != match[2][:2]) {
		return "", "", errNotObject
	}
	if match[2] != "" {
		return match[2], "pack", nil
	}
	return match[3], metaKinds[match[4]], nil
}

func objectKey(digest, kind string) string {
	switch kind {
	case "pack":
		return fmt.Sprintf("packs/%s/%s.pack", digest[:2], digest)
	case "boot":
		return fmt.Sprintf("meta/%s.boot.zst", digest)
	case "map":
		return fmt.Sprintf("meta/%s.map", digest)
	case "tail":
		return fmt.Sprintf("meta/%s.tail", digest)
	case "layout":
		return fmt.Sprintf("meta/%s.layout", digest)
	default:
		panic("unknown chunk store kind: " + kind)
	}
}

func prefixedKey(prefix, relative string) string {
	if prefix == "" {
		return relative
	}
	return prefix + "/" + relative
}

func packKey(prefix, digest string) string {
	return prefixedKey(prefix, objectKey(digest, "pack"))
}

func bootstrapKey(prefix, digest string) string {
	return prefixedKey(prefix, objectKey(digest, "boot"))
}

func chunkMapKey(prefix, digest string) string {
	return prefixedKey(prefix, objectKey(digest, "map"))
}

func tailKey(prefix, blobID string) string {
	return prefixedKey(prefix, objectKey(blobID, "tail"))
}

func blobLayoutKey(prefix, blobID string) string {
	return prefixedKey(prefix, objectKey(blobID, "layout"))
}

func locatorKey(prefix, compHex string, epoch int64) string {
	return prefixedKey(prefix, fmt.Sprintf("meta/%s.%d.loc", compHex, epoch))
}

func requireHex64(s string) (string, error) {
	if !hex64Re.MatchString(s) {
		return "", errors.New("chunk store requires a lowercase sha256 hex digest")
	}
	return s, nil
}

func requireDigest(s string) (string, error) {
	m := digestRe.FindStringSubmatch(s)
	if m == nil {
		return "", errors.New("expected sha256:<64 hex> digest")
	}
	return m[1], nil
}

func roundUp(v, unit uint64) uint64 {
	return ((v + unit - 1) / unit) * unit
}

// --- Pack footer parsing (sandboxes/chunk_store.py: parse_pack_tail) ---

type packEntry struct {
	id     [32]byte
	offset uint32
	clen   uint32
	ulen   uint32
	flags  uint8
}

// parsePackTail parses a pack footer from its tail bytes. Returns (nil, needBytes, nil)
// when tail is too short and the caller must fetch needBytes from the end of the pack.
func parsePackTail(tail []byte, packSize int64) ([]packEntry, int64, error) {
	if len(tail) < packTrailerSize || packSize <= 0 || packSize > maxPackBytes || int64(len(tail)) > packSize {
		return nil, 0, errors.New("invalid pack tail")
	}
	trailerOff := len(tail) - packTrailerSize
	footerLen := binary.LittleEndian.Uint64(tail[trailerOff:])
	count := binary.LittleEndian.Uint32(tail[trailerOff+8:])
	footerSHA := tail[trailerOff+12 : trailerOff+44]
	magic := tail[trailerOff+44 : trailerOff+48]
	if !bytes.Equal(magic, trailerMagic) || footerLen != uint64(count)*packEntrySize {
		return nil, 0, errors.New("invalid pack trailer")
	}
	if footerLen > uint64(packSize-packTrailerSize) {
		return nil, 0, errors.New("invalid pack trailer")
	}
	dataEnd := uint64(packSize) - footerLen - packTrailerSize
	if dataEnd < packHeaderSize {
		return nil, 0, errors.New("invalid pack trailer")
	}
	need := int64(footerLen) + packTrailerSize
	if need > int64(len(tail)) {
		return nil, need, nil
	}
	footer := tail[len(tail)-int(need) : trailerOff]
	sum := sha256.Sum256(footer)
	if !bytes.Equal(sum[:], footerSHA) {
		return nil, 0, errors.New("pack footer digest mismatch")
	}
	entries := make([]packEntry, count)
	for i := uint32(0); i < count; i++ {
		raw := footer[int(i)*packEntrySize:]
		var e packEntry
		copy(e.id[:], raw[:32])
		e.offset = binary.LittleEndian.Uint32(raw[32:])
		e.clen = binary.LittleEndian.Uint32(raw[36:])
		e.ulen = binary.LittleEndian.Uint32(raw[40:])
		e.flags = raw[44]
		if i > 0 && bytes.Compare(entries[i-1].id[:], e.id[:]) >= 0 {
			return nil, 0, errors.New("pack footer is not sorted by chunk id")
		}
		entries[i] = e
	}
	byOffset := make([]packEntry, len(entries))
	copy(byOffset, entries)
	sort.Slice(byOffset, func(i, j int) bool { return byOffset[i].offset < byOffset[j].offset })
	end := uint64(packHeaderSize)
	for _, e := range byOffset {
		if uint64(e.offset) < end || uint64(e.offset)+uint64(e.clen) > dataEnd ||
			(e.flags != flagRaw && e.flags != flagZstd) ||
			e.ulen == 0 || e.ulen > chunkBytes || e.clen == 0 || e.clen > maxClen ||
			(e.flags == flagRaw && e.clen != e.ulen) {
			return nil, 0, errors.New("invalid pack footer entry")
		}
		end = uint64(e.offset) + uint64(e.clen)
	}
	return entries, 0, nil
}

// --- Chunk map parsing (sandboxes/chunk_store.py: ChunkMap.decode) ---

type chunkMapRegion struct {
	blobID string
	mapped uint32
	blocks uint32
}

type parsedChunkMap struct {
	bootstrapSize uint64
	deviceSize    uint64
	regions       []chunkMapRegion
	ids           [][32]byte
}

func decodeChunkMap(payload []byte) (*parsedChunkMap, error) {
	if len(payload) < mapHeaderSize {
		return nil, errors.New("chunk map is truncated")
	}
	if !bytes.Equal(payload[:8], mapMagic) {
		return nil, errors.New("invalid chunk map encoding")
	}
	bootstrapSize := binary.LittleEndian.Uint64(payload[8:])
	deviceSize := binary.LittleEndian.Uint64(payload[16:])
	numRegions := binary.LittleEndian.Uint32(payload[24:])
	numEntries := binary.LittleEndian.Uint32(payload[28:])
	body := mapHeaderSize + int(numRegions)*mapRegionSize
	if numRegions > maxRegions || numEntries > maxMapEntries ||
		len(payload) != body+int(numEntries)*mapEntrySize {
		return nil, errors.New("invalid chunk map encoding")
	}
	if bootstrapSize == 0 || bootstrapSize > maxBootstrapBytes {
		return nil, errors.New("invalid chunk map header")
	}
	regions := make([]chunkMapRegion, numRegions)
	end := roundUp(bootstrapSize, blockBytes)
	for i := uint32(0); i < numRegions; i++ {
		raw := payload[mapHeaderSize+int(i)*mapRegionSize:]
		blobID := hex.EncodeToString(raw[:32])
		mapped := binary.LittleEndian.Uint32(raw[32:])
		blocks := binary.LittleEndian.Uint32(raw[36:])
		if uint64(mapped)*blockBytes < end || blocks == 0 {
			return nil, errors.New("chunk map regions overlap")
		}
		end = (uint64(mapped) + uint64(blocks)) * blockBytes
		regions[i] = chunkMapRegion{blobID: blobID, mapped: mapped, blocks: blocks}
	}
	if deviceSize != end {
		return nil, errors.New("chunk map device size differs from its regions")
	}
	ids := make([][32]byte, numEntries)
	regIdx := 0
	var prev uint64
	for i := uint32(0); i < numEntries; i++ {
		raw := payload[body+int(i)*mapEntrySize:]
		offset := binary.LittleEndian.Uint64(raw[0:])
		size := binary.LittleEndian.Uint32(raw[8:])
		copy(ids[i][:], raw[12:44])
		if offset%blockBytes != 0 || offset < prev || size == 0 || size > chunkBytes {
			return nil, errors.New("chunk map entries are not sorted, aligned and disjoint")
		}
		for regIdx < len(regions) && offset >= (uint64(regions[regIdx].mapped)+uint64(regions[regIdx].blocks))*blockBytes {
			regIdx++
		}
		if regIdx == len(regions) ||
			offset < uint64(regions[regIdx].mapped)*blockBytes ||
			offset+uint64(size) > (uint64(regions[regIdx].mapped)+uint64(regions[regIdx].blocks))*blockBytes {
			return nil, errors.New("chunk map entry lies outside every blob region")
		}
		prev = offset + uint64(size)
	}
	return &parsedChunkMap{
		bootstrapSize: bootstrapSize,
		deviceSize:    deviceSize,
		regions:       regions,
		ids:           ids,
	}, nil
}

// --- RAFS v6 zstd bootstrap device table parsing ---

func zstdDecompressBounded(compressed []byte, limit int64) ([]byte, error) {
	dec, err := zstd.NewReader(bytes.NewReader(compressed), zstd.WithDecoderMaxMemory(uint64(limit)+1<<20))
	if err != nil {
		return nil, fmt.Errorf("zstd decoder: %w", err)
	}
	defer dec.Close()
	out, err := io.ReadAll(io.LimitReader(dec, limit+1))
	if err != nil {
		return nil, fmt.Errorf("zstd decompress: %w", err)
	}
	if int64(len(out)) > limit {
		return nil, errors.New("zstd payload exceeds bound")
	}
	return out, nil
}

// parseBootstrapDevices validates a RAFS v6 bootstrap and returns its blob IDs
// in device-table order, matching sandboxes/chunk_store.py:_bootstrap_tables.
func parseBootstrapDevices(data []byte) ([]string, error) {
	size := uint64(len(data))
	if size < 1024+128+40 || size > maxBootstrapBytes || size%blockBytes != 0 {
		return nil, errors.New("invalid RAFS bootstrap size")
	}
	magic := binary.LittleEndian.Uint32(data[1024:])
	blkszbits := data[1024+12]
	extraDevices := binary.LittleEndian.Uint16(data[1024+86:])
	devtSlotoff := binary.LittleEndian.Uint16(data[1024+88:])
	flags := binary.LittleEndian.Uint64(data[1024+128:])
	chunkSize := binary.LittleEndian.Uint32(data[1024+128+20:])
	ctOff := binary.LittleEndian.Uint64(data[1024+128+24:])
	ctSize := binary.LittleEndian.Uint64(data[1024+128+32:])

	if magic != erofsSuperMagic || blkszbits != 12 || chunkSize != chunkBytes {
		return nil, errors.New("unsupported RAFS v6 bootstrap")
	}
	if flags&rafsFlagSHA256 == 0 || flags&rafsFlagBLAKE3 != 0 || flags&rafsFlagZSTD == 0 {
		return nil, errors.New("RAFS bootstrap must use sha256 chunk digests and zstd")
	}
	if extraDevices > maxRegions ||
		uint64(devtSlotoff)*128+uint64(extraDevices)*128 > size ||
		ctSize%rafsChunkInfoSize != 0 ||
		ctOff+ctSize > size ||
		ctSize/rafsChunkInfoSize > maxMapEntries {
		return nil, errors.New("RAFS bootstrap tables exceed the bootstrap")
	}
	devices := make([]string, 0, extraDevices)
	for i := uint16(0); i < extraDevices; i++ {
		off := int(devtSlotoff)*128 + int(i)*128
		tag := bytes.TrimRight(data[off:off+64], "\x00")
		blobID := string(tag)
		blocks := binary.LittleEndian.Uint32(data[off+64:])
		mapped := binary.LittleEndian.Uint32(data[off+68:])
		if !hex64Re.MatchString(blobID) || blocks == 0 || mapped == 0 {
			return nil, errors.New("invalid RAFS device slot")
		}
		devices = append(devices, blobID)
	}
	return devices, nil
}

// --- Tail table parsing (sandboxes/chunk_store.py: decode_tail_table) ---

type tailChunk struct {
	offset     int64
	size       int64
	id         [32]byte
	compressed bool
}

func decodeTailTable(payload []byte) ([]tailChunk, int64, error) {
	if len(payload) < tailHeaderSize || !bytes.Equal(payload[:8], tailMagic) {
		return nil, 0, errors.New("invalid nydus blob tail")
	}
	count := int64(binary.LittleEndian.Uint32(payload[8:]))
	tableEnd := tailHeaderSize + count*tailEntrySize
	if count > maxMapEntries || int64(len(payload)) < tableEnd {
		return nil, 0, errors.New("invalid nydus blob tail")
	}
	chunks := make([]tailChunk, count)
	var end int64
	for i := int64(0); i < count; i++ {
		raw := payload[tailHeaderSize+i*tailEntrySize:]
		off := int64(binary.LittleEndian.Uint64(raw[0:]))
		sz := int64(binary.LittleEndian.Uint32(raw[8:]))
		if off != end {
			return nil, 0, errors.New("a blob's chunks do not fill it from 0")
		}
		end = off + sz
		chunks[i] = tailChunk{
			offset:     off,
			size:       sz,
			compressed: raw[44] != 0,
		}
		copy(chunks[i].id[:], raw[12:44])
	}
	return chunks, tableEnd, nil
}

// --- Locator encode/decode (sandboxes/chunk_store.py: Locator) ---

type locatedChunk struct {
	pack   uint32
	offset int64
	clen   int64
	flags  uint8
}

type locatorJSON struct {
	Meta  map[string]string `json:"meta"`
	Packs [][2]string       `json:"packs"`
}

func encodeLocator(epoch int64, packs [][2]string, entries []locatedChunk, meta map[string]string) ([]byte, error) {
	if epoch < 0 || len(entries) > maxMapEntries || len(packs) > maxLocatorPacks {
		return nil, errors.New("invalid chunk locator")
	}
	if meta == nil {
		meta = map[string]string{}
	}
	if packs == nil {
		packs = [][2]string{}
	}
	doc, err := json.Marshal(locatorJSON{Meta: meta, Packs: packs})
	if err != nil {
		return nil, err
	}
	if len(doc) > maxLocatorJSON {
		return nil, errors.New("chunk locator JSON exceeds bound")
	}
	out := make([]byte, locatorHeaderSize+len(doc)+len(entries)*locatorEntrySize)
	copy(out[:8], locatorMagic)
	binary.LittleEndian.PutUint64(out[8:], uint64(epoch))
	binary.LittleEndian.PutUint32(out[16:], uint32(len(entries)))
	binary.LittleEndian.PutUint32(out[20:], uint32(len(doc)))
	copy(out[locatorHeaderSize:], doc)
	pos := locatorHeaderSize + len(doc)
	for _, e := range entries {
		binary.LittleEndian.PutUint32(out[pos:], e.pack)
		binary.LittleEndian.PutUint32(out[pos+4:], uint32(e.offset))
		binary.LittleEndian.PutUint32(out[pos+8:], uint32(e.clen))
		out[pos+12] = e.flags
		pos += locatorEntrySize
	}
	return out, nil
}

func decodeLocator(payload []byte) ([]string, []locatedChunk, bool) {
	if len(payload) < locatorHeaderSize || !bytes.Equal(payload[:8], locatorMagic) {
		return nil, nil, false
	}
	count := int64(binary.LittleEndian.Uint32(payload[16:]))
	size := int64(binary.LittleEndian.Uint32(payload[20:]))
	body := locatorHeaderSize + size
	if size > maxLocatorJSON || count > maxMapEntries || int64(len(payload)) != body+count*locatorEntrySize {
		return nil, nil, false
	}
	var doc struct {
		Packs [][2]string `json:"packs"`
	}
	if err := json.Unmarshal(payload[locatorHeaderSize:body], &doc); err != nil {
		return nil, nil, false
	}
	packs := make([]string, len(doc.Packs))
	seen := make(map[string]bool, len(doc.Packs))
	for i, pack := range doc.Packs {
		decoded, err := hex.DecodeString(pack[0])
		if err != nil || len(decoded) != 32 || pack[0] != hex.EncodeToString(decoded) || seen[pack[0]] {
			return nil, nil, false
		}
		packs[i], seen[pack[0]] = pack[0], true
	}
	chunks := make([]locatedChunk, count)
	for i := int64(0); i < count; i++ {
		entry := payload[body+i*locatorEntrySize:]
		chunk := locatedChunk{
			pack:   binary.LittleEndian.Uint32(entry[0:]),
			offset: int64(binary.LittleEndian.Uint32(entry[4:])),
			clen:   int64(binary.LittleEndian.Uint32(entry[8:])),
			flags:  entry[12],
		}
		if int(chunk.pack) >= len(packs) || chunk.offset < packHeaderSize || chunk.clen <= 0 ||
			chunk.clen > maxClen || chunk.offset+chunk.clen > maxPackBytes || chunk.flags > 1 {
			return nil, nil, false
		}
		chunks[i] = chunk
	}
	return packs, chunks, true
}

func isPrintableNonEmpty(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func canonicalURLPath(u string) string {
	return strings.TrimRight(u, "/")
}
