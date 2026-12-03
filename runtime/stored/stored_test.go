package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	testReadTok  = "rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr"
	testWriteTok = "wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww"
)

// fakeS3Server implements a minimal S3 HTTP endpoint (path-style) supporting
// HEAD, PUT, GET (with Range), and GET ?list-type=2.
type fakeS3Server struct {
	mu      sync.Mutex
	objects map[string][]byte
	gets    atomic.Int64
	stall   func(key string, attempt int64) time.Duration
	server  *httptest.Server
}

func newFakeS3Server() *fakeS3Server {
	fs := &fakeS3Server{objects: map[string][]byte{}}
	fs.server = httptest.NewServer(http.HandlerFunc(fs.serve))
	return fs
}

func (f *fakeS3Server) close() { f.server.Close() }

func (f *fakeS3Server) put(key string, data []byte) {
	f.mu.Lock()
	f.objects[key] = append([]byte(nil), data...)
	f.mu.Unlock()
}

func (f *fakeS3Server) get(key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.objects[key]
	return d, ok
}

func (f *fakeS3Server) serve(w http.ResponseWriter, r *http.Request) {
	// Path style: /<bucket>/<key> or /<bucket>?list-type=2&prefix=...
	trimmed := strings.TrimPrefix(r.URL.Path, "/test-bucket")
	key := strings.TrimPrefix(trimmed, "/")

	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		prefix := r.URL.Query().Get("prefix")
		f.mu.Lock()
		var b strings.Builder
		b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>`)
		for k, v := range f.objects {
			if strings.HasPrefix(k, prefix) {
				fmt.Fprintf(&b, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", k, len(v))
			}
		}
		b.WriteString(`</ListBucketResult>`)
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, b.String())
		return
	}

	if r.Method == http.MethodPut {
		body, _ := io.ReadAll(r.Body)
		f.put(key, body)
		w.WriteHeader(http.StatusOK)
		return
	}

	f.mu.Lock()
	data, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		return
	}

	attempt := f.gets.Add(1)
	if f.stall != nil {
		if d := f.stall(key, attempt); d > 0 {
			select {
			case <-time.After(d):
			case <-r.Context().Done():
				return
			}
		}
	}

	rng := r.Header.Get("Range")
	if rng == "" {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}
	pr, ok := parseRange(rng)
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	first, last, ok := pr.resolve(int64(len(data)))
	if !ok {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(data)))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	slice := data[first : last+1]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(slice)
}

// buildPack creates a valid pack binary matching sandboxes/chunk_store.py:PackWriter.
func buildPack(chunks []struct {
	data  []byte
	flags uint8
}) (packBytes []byte, packDigest string, ids [][32]byte) {
	var buf bytes.Buffer
	hdr := make([]byte, packHeaderSize)
	copy(hdr[:4], "UCPK")
	binary.LittleEndian.PutUint16(hdr[4:], 1)
	buf.Write(hdr)

	type rec struct {
		id     [32]byte
		offset uint32
		clen   uint32
		ulen   uint32
		flags  uint8
	}
	recs := make([]rec, len(chunks))
	ids = make([][32]byte, len(chunks))
	for i, ch := range chunks {
		id := sha256.Sum256(ch.data)
		ids[i] = id
		off := uint32(buf.Len())
		buf.Write(ch.data)
		recs[i] = rec{id: id, offset: off, clen: uint32(len(ch.data)), ulen: uint32(len(ch.data)), flags: ch.flags}
	}
	// Sort footer by chunk id.
	for i := 0; i < len(recs); i++ {
		for j := i + 1; j < len(recs); j++ {
			if bytes.Compare(recs[j].id[:], recs[i].id[:]) < 0 {
				recs[i], recs[j] = recs[j], recs[i]
			}
		}
	}
	var footer bytes.Buffer
	for _, r := range recs {
		var e [packEntrySize]byte
		copy(e[:32], r.id[:])
		binary.LittleEndian.PutUint32(e[32:], r.offset)
		binary.LittleEndian.PutUint32(e[36:], r.clen)
		binary.LittleEndian.PutUint32(e[40:], r.ulen)
		e[44] = r.flags
		footer.Write(e[:])
	}
	footerBytes := footer.Bytes()
	footerSHA := sha256.Sum256(footerBytes)
	buf.Write(footerBytes)
	var trailer [packTrailerSize]byte
	binary.LittleEndian.PutUint64(trailer[0:], uint64(len(footerBytes)))
	binary.LittleEndian.PutUint32(trailer[8:], uint32(len(recs)))
	copy(trailer[12:44], footerSHA[:])
	copy(trailer[44:48], trailerMagic)
	buf.Write(trailer[:])

	packBytes = buf.Bytes()
	sum := sha256.Sum256(packBytes)
	packDigest = hex.EncodeToString(sum[:])
	return packBytes, packDigest, ids
}

func buildBootstrap(blobID string) (compressed []byte, rawDigest string) {
	// Minimal valid RAFS v6 bootstrap (2 blocks = 8192 bytes, device slot at slot 16 = offset 2048).
	data := make([]byte, 2*blockBytes)
	binary.LittleEndian.PutUint32(data[1024:], erofsSuperMagic)
	data[1024+12] = 12 // blkszbits
	if blobID != "" {
		binary.LittleEndian.PutUint16(data[1024+86:], 1)  // extra_devices
		binary.LittleEndian.PutUint16(data[1024+88:], 16) // devt_slotoff -> 2048
		off := 16 * 128
		copy(data[off:off+64], blobID)
		binary.LittleEndian.PutUint32(data[off+64:], 1) // blocks
		binary.LittleEndian.PutUint32(data[off+68:], 2) // mapped_blkaddr
	}
	binary.LittleEndian.PutUint64(data[1024+128:], rafsFlagSHA256|rafsFlagZSTD)
	binary.LittleEndian.PutUint32(data[1024+128+20:], chunkBytes)
	sum := sha256.Sum256(data)
	rawDigest = "sha256:" + hex.EncodeToString(sum[:])
	enc, _ := zstd.NewWriter(nil)
	compressed = enc.EncodeAll(data, nil)
	enc.Close()
	return compressed, rawDigest
}

func buildChunkMap(blobID string, ids [][32]byte, chunkLen uint32) ([]byte, string) {
	bootSize := uint64(2 * blockBytes)
	mapped := uint32(2)
	blocks := uint32((len(ids)*int(chunkLen) + blockBytes - 1) / blockBytes)
	if blocks == 0 {
		blocks = 1
	}
	devSize := uint64(mapped+blocks) * blockBytes
	var buf bytes.Buffer
	var hdr [mapHeaderSize]byte
	copy(hdr[:8], mapMagic)
	binary.LittleEndian.PutUint64(hdr[8:], bootSize)
	binary.LittleEndian.PutUint64(hdr[16:], devSize)
	binary.LittleEndian.PutUint32(hdr[24:], 1)
	binary.LittleEndian.PutUint32(hdr[28:], uint32(len(ids)))
	buf.Write(hdr[:])

	blobRaw, _ := hex.DecodeString(blobID)
	var reg [mapRegionSize]byte
	copy(reg[:32], blobRaw)
	binary.LittleEndian.PutUint32(reg[32:], mapped)
	binary.LittleEndian.PutUint32(reg[36:], blocks)
	buf.Write(reg[:])

	for i, id := range ids {
		var ent [mapEntrySize]byte
		binary.LittleEndian.PutUint64(ent[0:], uint64(mapped)*blockBytes+uint64(i)*uint64(chunkLen))
		binary.LittleEndian.PutUint32(ent[8:], chunkLen)
		copy(ent[12:44], id[:])
		buf.Write(ent[:])
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, "sha256:" + hex.EncodeToString(sum[:])
}

func buildTail(ids [][32]byte, chunkLen int64, tailBytes []byte) []byte {
	var buf bytes.Buffer
	var hdr [tailHeaderSize]byte
	copy(hdr[:8], tailMagic)
	binary.LittleEndian.PutUint32(hdr[8:], uint32(len(ids)))
	buf.Write(hdr[:])
	var off uint64
	for _, id := range ids {
		var ent [tailEntrySize]byte
		binary.LittleEndian.PutUint64(ent[0:], off)
		binary.LittleEndian.PutUint32(ent[8:], uint32(chunkLen))
		copy(ent[12:44], id[:])
		ent[44] = 0
		buf.Write(ent[:])
		off += uint64(chunkLen)
	}
	buf.Write(tailBytes)
	return buf.Bytes()
}

func TestStoreIndexVirtualBlobsEndToEnd(t *testing.T) {
	s3Srv := newFakeS3Server()
	defer s3Srv.close()

	signer, err := newS3Signer(s3Srv.server.URL, "test-bucket", "us-east-1", "AKIAEXAMPLE", "SECRETKEY", true)
	if err != nil {
		t.Fatal(err)
	}
	s3Client := newHTTPS3Client(signer, "store", 16, 3600)

	tmp := t.TempDir()
	cache, err := openExtentCache(filepath.Join(tmp, "cache"), 64<<20, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	node := newChunkStoreNode(cache, s3Client, 1<<20, 16)
	auth, err := newTokenAuth([]byte(testReadTok), []byte(testWriteTok))
	if err != nil {
		t.Fatal(err)
	}

	db, err := openChunkIndexDB(filepath.Join(tmp, "index.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Spin up store & index servers.
	var storeSrv *httptest.Server
	idxSvc := newChunkIndexService(db, s3Client, "store", "", 3600)
	blobs := newVirtualBlobs(node, idxSvc)
	storeSrv = httptest.NewServer(&storeHTTPHandler{node: node, blobs: blobs, auth: auth})
	defer storeSrv.Close()
	idxSvc.storeURL = storeSrv.URL
	idxSrv := httptest.NewServer(&indexHTTPHandler{svc: idxSvc, auth: auth})
	defer idxSrv.Close()

	// Build a pack with 2 4 KiB chunks, a bootstrap, a chunk map, and a blob tail.
	c1 := bytes.Repeat([]byte("A"), blockBytes)
	c2 := bytes.Repeat([]byte("B"), blockBytes)
	packBytes, packDigest, ids := buildPack([]struct {
		data  []byte
		flags uint8
	}{{c1, flagRaw}, {c2, flagRaw}})

	blobID := strings.Repeat("b", 64)
	tailPayload := []byte("NYDUS-TAIL-METADATA")
	tailBytes := buildTail(ids, blockBytes, tailPayload)
	bootZst, bootDigest := buildBootstrap(blobID)
	cmBytes, cmDigest := buildChunkMap(blobID, ids, blockBytes)

	s3Srv.put(packKey("store", packDigest), packBytes)
	s3Srv.put(bootstrapKey("store", bootDigest[7:]), bootZst)
	s3Srv.put(chunkMapKey("store", cmDigest[7:]), cmBytes)
	s3Srv.put(tailKey("store", blobID), tailBytes)

	doReq := func(method, url, token string, body []byte) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, url, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. Reserve chunks: owner-1 gets RESERVED (0), owner-2 gets BUSY (2).
	idBody := append(append([]byte(nil), ids[0][:]...), ids[1][:]...)
	resp := doReq(http.MethodPost, idxSrv.URL+"/v1/chunks/reserve?owner=b1", testWriteTok, idBody)
	gotRes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !bytes.Equal(gotRes, []byte{reserveReserved, reserveReserved}) {
		t.Fatalf("reserve b1 = %d %v", resp.StatusCode, gotRes)
	}
	resp = doReq(http.MethodPost, idxSrv.URL+"/v1/chunks/reserve?owner=b2", testWriteTok, idBody)
	gotRes, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !bytes.Equal(gotRes, []byte{reserveBusy, reserveBusy}) {
		t.Fatalf("reserve b2 = %d %v", resp.StatusCode, gotRes)
	}

	// 2. Claim layer + commit pack & layer.
	diffID := "sha256:" + strings.Repeat("1", 64)
	claimBody, _ := json.Marshal(map[string]string{"diff_id": diffID, "converter": "rafs-v6", "owner": "b1"})
	resp = doReq(http.MethodPost, idxSrv.URL+"/v1/layers/claim", testWriteTok, claimBody)
	var claimOut map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&claimOut)
	resp.Body.Close()
	if resp.StatusCode != 200 || claimOut["state"] != "claimed" {
		t.Fatalf("claim = %d %v", resp.StatusCode, claimOut)
	}

	commitBody, _ := json.Marshal(map[string]any{
		"packs": []map[string]any{{"digest": packDigest, "size": len(packBytes)}},
		"layer": map[string]string{"diff_id": diffID, "converter": "rafs-v6", "bootstrap": bootDigest},
	})
	resp = doReq(http.MethodPost, idxSrv.URL+"/v1/chunks/commit", testWriteTok, commitBody)
	var commitOut map[string]int64
	_ = json.NewDecoder(resp.Body).Decode(&commitOut)
	resp.Body.Close()
	if resp.StatusCode != 200 || commitOut["chunks_inserted"] != 2 {
		t.Fatalf("commit = %d %v", resp.StatusCode, commitOut)
	}

	// 3. After commit, reserve returns KNOWN (1) and claim returns complete.
	resp = doReq(http.MethodPost, idxSrv.URL+"/v1/chunks/reserve?owner=b2", testWriteTok, idBody)
	gotRes, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Equal(gotRes, []byte{reserveKnown, reserveKnown}) {
		t.Fatalf("post-commit reserve = %v", gotRes)
	}
	resp = doReq(http.MethodPost, idxSrv.URL+"/v1/layers/claim", testWriteTok, claimBody)
	claimOut = nil
	_ = json.NewDecoder(resp.Body).Decode(&claimOut)
	resp.Body.Close()
	if claimOut["state"] != "complete" || claimOut["bootstrap"] != bootDigest {
		t.Fatalf("post-commit claim = %v", claimOut)
	}

	// 4. Register root -> persists .layout and .loc to S3 + SQLite.
	compDigest := "sha256:" + strings.Repeat("c", 64)
	regBody, _ := json.Marshal(map[string]any{
		"component": compDigest,
		"bootstrap": bootDigest,
		"chunk_map": map[string]any{"digest": cmDigest, "size": len(cmBytes)},
	})
	resp = doReq(http.MethodPost, idxSrv.URL+"/v1/roots/register", testWriteTok, regBody)
	var regOut map[string]int64
	_ = json.NewDecoder(resp.Body).Decode(&regOut)
	resp.Body.Close()
	if resp.StatusCode != 200 || regOut["epoch"] != 1 {
		t.Fatalf("register = %d %v", resp.StatusCode, regOut)
	}

	// 5. Fetch worker locator with read token; verify URLs point to storeSrv.
	resp = doReq(http.MethodGet, idxSrv.URL+"/v1/roots/"+compDigest+"/locator", testReadTok, nil)
	locBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("locator status = %d", resp.StatusCode)
	}
	packs, entries, ok := decodeLocator(locBytes)
	if !ok || len(packs) != 1 || packs[0] != packDigest || len(entries) != 2 {
		t.Fatalf("decoded locator unexpected: ok=%v packs=%v entries=%d", ok, packs, len(entries))
	}

	// 6. Read pack via Store node (cold miss -> S3 fill -> hot cache hit), plus range read.
	packURL := storeSrv.URL + "/v1/objects/" + objectKey(packDigest, "pack")
	resp = doReq(http.MethodGet, packURL, testReadTok, nil)
	gotPack, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !bytes.Equal(gotPack, packBytes) {
		t.Fatalf("store pack GET = %d len=%d", resp.StatusCode, len(gotPack))
	}

	// Range read.
	rReq, _ := http.NewRequest(http.MethodGet, packURL, nil)
	rReq.Header.Set("Authorization", "Bearer "+testReadTok)
	rReq.Header.Set("Range", "bytes=16-31")
	resp, _ = http.DefaultClient.Do(rReq)
	gotRange, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 206 || !bytes.Equal(gotRange, packBytes[16:32]) {
		t.Fatalf("store range GET = %d %q", resp.StatusCode, gotRange)
	}

	// 7. Virtual blob HEAD + GET rebuilds [c1, c2, tailPayload] seamlessly!
	vURL := fmt.Sprintf("%s/v2/virtual/%s/blobs/sha256:%s", storeSrv.URL, compDigest[7:], blobID)
	wantBlob := append(append(append([]byte(nil), c1...), c2...), tailPayload...)
	resp = doReq(http.MethodHead, vURL, testReadTok, nil)
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.ContentLength != int64(len(wantBlob)) {
		t.Fatalf("virtual blob HEAD = %d len=%d want=%d", resp.StatusCode, resp.ContentLength, len(wantBlob))
	}
	resp = doReq(http.MethodGet, vURL, testReadTok, nil)
	gotBlob, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !bytes.Equal(gotBlob, wantBlob) {
		t.Fatalf("virtual blob GET = %d len=%d want=%d", resp.StatusCode, len(gotBlob), len(wantBlob))
	}

	// 8. Resident check + DELETE + Warm job.
	resBody, _ := json.Marshal(map[string]any{"keys": []string{objectKey(packDigest, "pack")}})
	resp = doReq(http.MethodPost, storeSrv.URL+"/v1/resident", testWriteTok, resBody)
	var resOut map[string][]string
	_ = json.NewDecoder(resp.Body).Decode(&resOut)
	resp.Body.Close()
	if len(resOut["missing"]) != 0 {
		t.Fatalf("expected pack resident, got missing=%v", resOut["missing"])
	}

	resp = doReq(http.MethodDelete, packURL, testWriteTok, nil)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("DELETE pack = %d", resp.StatusCode)
	}

	warmBody, _ := json.Marshal(map[string]any{
		"objects":     []map[string]any{{"key": objectKey(packDigest, "pack"), "ranges": nil}},
		"concurrency": 2,
	})
	resp = doReq(http.MethodPost, storeSrv.URL+"/v1/warm", testWriteTok, warmBody)
	var warmOut map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&warmOut)
	resp.Body.Close()
	if resp.StatusCode != 202 {
		t.Fatalf("warm POST = %d", resp.StatusCode)
	}
	jobID := int64(warmOut["job"].(float64))
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp = doReq(http.MethodGet, fmt.Sprintf("%s/v1/warm/%d", storeSrv.URL, jobID), testWriteTok, nil)
		_ = json.NewDecoder(resp.Body).Decode(&warmOut)
		resp.Body.Close()
		if warmOut["state"] == "complete" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if warmOut["state"] != "complete" || int64(warmOut["done"].(float64)) != 1 {
		t.Fatalf("warm job did not complete: %v", warmOut)
	}
}

func TestExtentTornFileRefetchedAndSingleFlightHedged(t *testing.T) {
	s3Srv := newFakeS3Server()
	defer s3Srv.close()
	// Stall attempt 1 so hedge attempt 2 wins.
	s3Srv.stall = func(_ string, attempt int64) time.Duration {
		if attempt == 1 {
			return 2 * time.Second
		}
		return 0
	}

	payload := bytes.Repeat([]byte("Z"), 64*1024)
	sum := sha256.Sum256(payload)
	digest := hex.EncodeToString(sum[:])
	s3Srv.put(packKey("store", digest), payload)

	signer, _ := newS3Signer(s3Srv.server.URL, "test-bucket", "us-east-1", "AK", "SK", true)
	s3Client := newHTTPS3Client(signer, "store", 8, 3600)
	cacheDir := filepath.Join(t.TempDir(), "cache")
	cache, err := openExtentCache(cacheDir, 16<<20, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	node := newChunkStoreNode(cache, s3Client, 1<<20, 8)
	auth, _ := newTokenAuth([]byte(testReadTok), []byte(testWriteTok))
	srv := httptest.NewServer(&storeHTTPHandler{node: node, auth: auth})
	defer srv.Close()

	// Concurrent cold requests coalesce and hedge wins quickly.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/objects/"+objectKey(digest, "pack"), nil)
			req.Header.Set("Authorization", "Bearer "+testReadTok)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("GET failed: %v", err)
				return
			}
			got, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 200 || !bytes.Equal(got, payload) {
				t.Errorf("unexpected response: %d len=%d", resp.StatusCode, len(got))
			}
		}()
	}
	wg.Wait()

	metrics := node.metrics()
	if metrics["coalesced"].(int64) < 1 {
		t.Fatalf("expected coalesced fills, got %v", metrics["coalesced"])
	}
	if metrics["s3"].(map[string]any)["hedge_wins"].(int64) < 1 {
		t.Fatalf("expected hedge win, got s3=%v", metrics["s3"])
	}

	// Corrupt the extent on disk, reopen cache (simulating restart), verify torn file is dropped and refetched!
	s3Srv.stall = nil
	shardEntries, _ := os.ReadDir(filepath.Join(cacheDir, digest[:2]))
	if len(shardEntries) != 1 {
		t.Fatalf("expected 1 extent file, got %d", len(shardEntries))
	}
	corruptPath := filepath.Join(cacheDir, digest[:2], shardEntries[0].Name())
	_ = os.WriteFile(corruptPath, bytes.Repeat([]byte("X"), len(payload)), 0o600)

	cache2, err := openExtentCache(cacheDir, 16<<20, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	node2 := newChunkStoreNode(cache2, s3Client, 1<<20, 8)
	srv2 := httptest.NewServer(&storeHTTPHandler{node: node2, auth: auth})
	defer srv2.Close()

	req, _ := http.NewRequest(http.MethodGet, srv2.URL+"/v1/objects/"+objectKey(digest, "pack"), nil)
	req.Header.Set("Authorization", "Bearer "+testReadTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !bytes.Equal(got, payload) {
		t.Fatalf("expected clean refetch after corruption, got %d", resp.StatusCode)
	}
	if cache2.stats()["verify_failures"].(int64) != 1 {
		t.Fatalf("expected 1 verify_failure, got %v", cache2.stats()["verify_failures"])
	}
}

func TestPackageCacheAndGitHubProxy(t *testing.T) {
	var upstreamHits atomic.Int64
	var failUpstream atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		if failUpstream.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = fmt.Fprintf(w, "body:%s", r.URL.Path)
	}))
	defer upstream.Close()

	ghUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Basic ") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		_, _ = fmt.Fprintf(w, "gh:%s:%s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
	}))
	defer ghUpstream.Close()

	tmp := t.TempDir()
	tokPath := filepath.Join(tmp, "gh.token")
	_ = os.WriteFile(tokPath, []byte("ghp_testtoken12345\n"), 0o600)

	ttl := 10
	pc, err := newPackageCache(&packageCacheConfig{
		Listen:          "127.0.0.1:0",
		URL:             "http://127.0.0.1:0",
		CacheDir:        filepath.Join(tmp, "pkg"),
		MaxBytes:        1 << 20,
		Upstreams:       map[string]string{"archive.ubuntu.com": upstream.URL},
		IndexSeconds:    &ttl,
		GitHubTokenFile: tokPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	pc.github.upstream = ghUpstream.URL
	now := time.Now()
	pc.nowFn = func() time.Time { return now }

	srv := httptest.NewServer(pc)
	defer srv.Close()

	// Immutable /pool/ hit + cached on second request.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/ubuntu/pool/a.deb", nil)
	req.Host = "archive.ubuntu.com"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != "body:/ubuntu/pool/a.deb" {
		t.Fatalf("pkg miss = %d %q", resp.StatusCode, body)
	}
	req2, _ := http.NewRequest(http.MethodGet, srv.URL+"/ubuntu/pool/a.deb", nil)
	req2.Host = "archive.ubuntu.com"
	resp2, _ := http.DefaultClient.Do(req2)
	resp2.Body.Close()
	if upstreamHits.Load() != 1 {
		t.Fatalf("expected 1 upstream fetch, got %d", upstreamHits.Load())
	}

	// Mutable dists/ serves stale on upstream 500 after TTL expiry.
	reqIdx, _ := http.NewRequest(http.MethodGet, srv.URL+"/ubuntu/dists/noble/InRelease", nil)
	reqIdx.Host = "archive.ubuntu.com"
	rIdx, _ := http.DefaultClient.Do(reqIdx)
	rIdx.Body.Close()
	now = now.Add(30 * time.Second)
	failUpstream.Store(true)
	reqIdx2, _ := http.NewRequest(http.MethodGet, srv.URL+"/ubuntu/dists/noble/InRelease", nil)
	reqIdx2.Host = "archive.ubuntu.com"
	rIdx2, _ := http.DefaultClient.Do(reqIdx2)
	staleBody, _ := io.ReadAll(rIdx2.Body)
	rIdx2.Body.Close()
	if rIdx2.StatusCode != 200 || string(staleBody) != "body:/ubuntu/dists/noble/InRelease" {
		t.Fatalf("expected stale 200, got %d %q", rIdx2.StatusCode, staleBody)
	}

	// Non-allowlisted host -> 403.
	reqBad, _ := http.NewRequest(http.MethodGet, srv.URL+"/foo", nil)
	reqBad.Host = "evil.example.com"
	rBad, _ := http.DefaultClient.Do(reqBad)
	rBad.Body.Close()
	if rBad.StatusCode != 403 {
		t.Fatalf("expected 403 for non-allowlisted host, got %d", rBad.StatusCode)
	}

	// GitHub proxy: allowed info/refs + POST git-upload-pack; forbidden receive-pack.
	rGH, _ := http.Get(srv.URL + "/github/octocat/hello/info/refs?service=git-upload-pack")
	ghBody, _ := io.ReadAll(rGH.Body)
	rGH.Body.Close()
	if rGH.StatusCode != 200 || string(ghBody) != "gh:GET:/octocat/hello/info/refs?service=git-upload-pack" {
		t.Fatalf("github info/refs = %d %q", rGH.StatusCode, ghBody)
	}
	rPush, _ := http.Get(srv.URL + "/github/octocat/hello/info/refs?service=git-receive-pack")
	rPush.Body.Close()
	if rPush.StatusCode != 403 {
		t.Fatalf("expected 403 for git-receive-pack, got %d", rPush.StatusCode)
	}
}

func TestSigV4MatchesPythonPresigner(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	p1, err := newS3Signer("https://fsn1.your-objectstorage.com", "my-bucket", "fsn1", "AKIA123", "SECRET456", true)
	if err != nil {
		t.Fatal(err)
	}
	wantPath := "https://fsn1.your-objectstorage.com/my-bucket/store/packs/ab/cd.pack?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIA123%2F20231114%2Ffsn1%2Fs3%2Faws4_request&X-Amz-Date=20231114T221320Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature=cff223a2ca255764901b685a787638bd94cab51d9539117336a5406079153b5d"
	if got := p1.presignURL("store/packs/ab/cd.pack", http.MethodGet, 3600, ts); got != wantPath {
		t.Fatalf("path-style mismatch:\ngot:  %s\nwant: %s", got, wantPath)
	}

	p2, err := newS3Signer("https://fsn1.your-objectstorage.com", "my-bucket", "fsn1", "AKIA123", "SECRET456", false)
	if err != nil {
		t.Fatal(err)
	}
	wantVHost := "https://my-bucket.fsn1.your-objectstorage.com/store/packs/ab/cd.pack?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIA123%2F20231114%2Ffsn1%2Fs3%2Faws4_request&X-Amz-Date=20231114T221320Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature=1914a2d2ee64815c0517efccf5380bca8d05a074fd67d3b026383c8b7f5a0ffd"
	if got := p2.presignURL("store/packs/ab/cd.pack", http.MethodGet, 3600, ts); got != wantVHost {
		t.Fatalf("vhost-style mismatch:\ngot:  %s\nwant: %s", got, wantVHost)
	}
}
