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

type fakeS3 struct {
	mu      sync.Mutex
	objects map[string][]byte
	gets    atomic.Int64
	stall   func(attempt int64) time.Duration
	srv     *httptest.Server
}

func newFakeS3() *fakeS3 {
	f := &fakeS3{objects: map[string][]byte{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	return f
}

func (f *fakeS3) put(key string, data []byte) { f.mu.Lock(); f.objects[key] = data; f.mu.Unlock() }

func (f *fakeS3) serve(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/test-bucket"), "/")
	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		prefix := r.URL.Query().Get("prefix")
		f.mu.Lock()
		var b strings.Builder
		b.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
		for k, v := range f.objects {
			if strings.HasPrefix(k, prefix) {
				fmt.Fprintf(&b, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", k, len(v))
			}
		}
		b.WriteString(`</ListBucketResult>`)
		f.mu.Unlock()
		_, _ = io.WriteString(w, b.String())
		return
	}
	if r.Method == http.MethodPut {
		b, _ := io.ReadAll(r.Body)
		f.put(key, b)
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
		return
	}
	if f.stall != nil {
		if d := f.stall(f.gets.Add(1)); d > 0 {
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
		_, _ = w.Write(data)
		return
	}
	pr, ok := parseRange(rng)
	first, last, ok2 := pr.resolve(int64(len(data)))
	if !ok || !ok2 {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(data)))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	part := data[first : last+1]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(part)))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(part)
}

func makePack(chunks ...[]byte) ([]byte, string, [][32]byte) {
	var buf bytes.Buffer
	hdr := make([]byte, packHeaderSize)
	copy(hdr, "UCPK")
	binary.LittleEndian.PutUint16(hdr[4:], 1)
	buf.Write(hdr)
	entries := make([]packEntry, len(chunks))
	ids := make([][32]byte, len(chunks))
	for i, ch := range chunks {
		ids[i] = sha256.Sum256(ch)
		entries[i] = packEntry{ID: ids[i], Offset: uint32(buf.Len()), Clen: uint32(len(ch)), Ulen: uint32(len(ch)), Flags: flagRaw}
		buf.Write(ch)
	}
	for i := 0; i < len(entries); i++ {
		for j := i + 1; j < len(entries); j++ {
			if bytes.Compare(entries[j].ID[:], entries[i].ID[:]) < 0 {
				entries[i], entries[j] = entries[j], entries[i]
			}
		}
	}
	var footer bytes.Buffer
	_ = binary.Write(&footer, binary.LittleEndian, entries)
	buf.Write(footer.Bytes())
	_ = binary.Write(&buf, binary.LittleEndian, packTrailer{uint64(footer.Len()), uint32(len(entries)), sha256.Sum256(footer.Bytes()), trailerMagic})
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:]), ids
}

func makeBootstrapAndMap(blobID string, ids [][32]byte) (bootZst []byte, bootDig string, cmRaw []byte, cmDig string) {
	boot := make([]byte, 2*blockBytes)
	binary.LittleEndian.PutUint32(boot[1024:], erofsSuperMagic)
	boot[1024+12] = 12
	binary.LittleEndian.PutUint16(boot[1024+86:], 1)
	binary.LittleEndian.PutUint16(boot[1024+88:], 16)
	copy(boot[16*128:], blobID)
	binary.LittleEndian.PutUint32(boot[16*128+64:], uint32(len(ids)))
	binary.LittleEndian.PutUint32(boot[16*128+68:], 2)
	binary.LittleEndian.PutUint64(boot[1024+128:], 0x8|0x80)
	binary.LittleEndian.PutUint32(boot[1024+128+20:], chunkBytes)
	bsum := sha256.Sum256(boot)
	bootDig = "sha256:" + hex.EncodeToString(bsum[:])
	enc, _ := zstd.NewWriter(nil)
	bootZst = enc.EncodeAll(boot, nil)
	enc.Close()

	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, struct {
		M    [8]byte
		B, D uint64
		R, E uint32
	}{mapMagic, uint64(len(boot)), uint64(2+len(ids)) * blockBytes, 1, uint32(len(ids))})
	blobB, _ := hex.DecodeString(blobID)
	_ = binary.Write(&buf, binary.LittleEndian, struct {
		B    [32]byte
		M, K uint32
	}{[32]byte(blobB), 2, uint32(len(ids))})
	for i, id := range ids {
		_ = binary.Write(&buf, binary.LittleEndian, struct {
			O uint64
			S uint32
			I [32]byte
		}{uint64(2+i) * blockBytes, blockBytes, id})
	}
	cmRaw = buf.Bytes()
	csum := sha256.Sum256(cmRaw)
	cmDig = "sha256:" + hex.EncodeToString(csum[:])
	return
}

func doHTTP(t *testing.T, method, url, tok string, body []byte) (int, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, url, bytes.NewReader(body))
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func TestStoreIndexVirtualBlobs(t *testing.T) {
	s3 := newFakeS3()
	defer s3.srv.Close()
	s3c := newS3Store(s3.srv.URL, "test-bucket", "us-east-1", "AK", "SK", true, "store", 8, 3600)
	tmp := t.TempDir()
	cache, _ := openExtentCache(filepath.Join(tmp, "cache"), 64<<20, 1<<20, false)
	node := newChunkStoreNode(cache, s3c, 1<<20, 8)
	auth, _ := newTokenAuth([]byte(testReadTok), []byte(testWriteTok))
	db, _ := openChunkIndexDB(filepath.Join(tmp, "index.sqlite"))
	defer db.Close()

	idxSvc := newChunkIndexService(db, s3c, "store", "", 3600)
	storeSrv := httptest.NewServer(newStoreHandler(node, newVirtualBlobs(node, idxSvc), auth))
	defer storeSrv.Close()
	idxSvc.storeURL = storeSrv.URL
	idxSrv := httptest.NewServer(newIndexHandler(idxSvc, auth))
	defer idxSrv.Close()

	c1, c2 := bytes.Repeat([]byte("A"), blockBytes), bytes.Repeat([]byte("B"), blockBytes)
	packBytes, packDig, ids := makePack(c1, c2)
	blobID := strings.Repeat("b", 64)
	bootZst, bootDig, cmRaw, cmDig := makeBootstrapAndMap(blobID, ids)
	var tail bytes.Buffer
	_ = binary.Write(&tail, binary.LittleEndian, struct {
		M [8]byte
		C uint32
	}{tailMagic, 2})
	_ = binary.Write(&tail, binary.LittleEndian, []tailEntry{{0, blockBytes, ids[0], 0}, {blockBytes, blockBytes, ids[1], 0}})
	tail.WriteString("TAIL-META")

	s3.put(prefixedKey("store", objectKey(packDig, "pack")), packBytes)
	s3.put(prefixedKey("store", objectKey(bootDig[7:], "boot")), bootZst)
	s3.put(prefixedKey("store", objectKey(cmDig[7:], "map")), cmRaw)
	s3.put(prefixedKey("store", objectKey(blobID, "tail")), tail.Bytes())

	idBody := append(append([]byte(nil), ids[0][:]...), ids[1][:]...)
	if st, b := doHTTP(t, "POST", idxSrv.URL+"/v1/chunks/reserve?owner=b1", testWriteTok, idBody); st != 200 || !bytes.Equal(b, []byte{0, 0}) {
		t.Fatalf("reserve b1: %d %v", st, b)
	}
	if st, b := doHTTP(t, "POST", idxSrv.URL+"/v1/chunks/reserve?owner=b2", testWriteTok, idBody); st != 200 || !bytes.Equal(b, []byte{2, 2}) {
		t.Fatalf("reserve b2: %d %v", st, b)
	}
	commitBody, _ := json.Marshal(map[string]any{"packs": []map[string]any{{"digest": packDig, "size": len(packBytes)}}})
	if st, _ := doHTTP(t, "POST", idxSrv.URL+"/v1/chunks/commit", testWriteTok, commitBody); st != 200 {
		t.Fatalf("commit: %d", st)
	}
	comp := "sha256:" + strings.Repeat("c", 64)
	regBody, _ := json.Marshal(map[string]any{"component": comp, "bootstrap": bootDig, "chunk_map": map[string]any{"digest": cmDig, "size": len(cmRaw)}})
	if st, _ := doHTTP(t, "POST", idxSrv.URL+"/v1/roots/register", testWriteTok, regBody); st != 200 {
		t.Fatalf("register: %d", st)
	}
	if st, loc := doHTTP(t, "GET", idxSrv.URL+"/v1/roots/"+comp+"/locator", testReadTok, nil); st != 200 || len(loc) == 0 {
		t.Fatalf("locator: %d", st)
	}
	if st, got := doHTTP(t, "GET", storeSrv.URL+"/v2/virtual/"+comp[7:]+"/blobs/sha256:"+blobID, testReadTok, nil); st != 200 || !bytes.Equal(got, append(append(c1, c2...), []byte("TAIL-META")...)) {
		t.Fatalf("virtual blob: %d len=%d", st, len(got))
	}
}

func TestHedgedFillAndCorruptExtentRefetch(t *testing.T) {
	s3 := newFakeS3()
	defer s3.srv.Close()
	s3.stall = func(n int64) time.Duration {
		if n == 1 {
			return 2 * time.Second
		}
		return 0
	}
	payload := bytes.Repeat([]byte("Z"), 64*1024)
	sum := sha256.Sum256(payload)
	dig := hex.EncodeToString(sum[:])
	s3.put(prefixedKey("store", objectKey(dig, "pack")), payload)

	s3c := newS3Store(s3.srv.URL, "test-bucket", "us-east-1", "AK", "SK", true, "store", 8, 3600)
	cacheDir := filepath.Join(t.TempDir(), "cache")
	cache, _ := openExtentCache(cacheDir, 16<<20, 1<<20, false)
	node := newChunkStoreNode(cache, s3c, 1<<20, 8)
	auth, _ := newTokenAuth([]byte(testReadTok), []byte(testWriteTok))
	srv := httptest.NewServer(newStoreHandler(node, nil, auth))
	defer srv.Close()

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if st, b := doHTTP(t, "GET", srv.URL+"/v1/objects/"+objectKey(dig, "pack"), testReadTok, nil); st != 200 || !bytes.Equal(b, payload) {
				t.Errorf("GET = %d len=%d", st, len(b))
			}
		}()
	}
	wg.Wait()
	if node.metrics()["s3"].(map[string]any)["hedge_wins"].(int64) < 1 {
		t.Fatalf("expected hedge win: %v", node.metrics()["s3"])
	}

	// Corrupt disk extent and reopen: verify drop + clean refetch.
	s3.stall = nil
	entries, _ := os.ReadDir(filepath.Join(cacheDir, dig[:2]))
	_ = os.WriteFile(filepath.Join(cacheDir, dig[:2], entries[0].Name()), bytes.Repeat([]byte("X"), len(payload)), 0o600)
	cache2, _ := openExtentCache(cacheDir, 16<<20, 1<<20, false)
	srv2 := httptest.NewServer(newStoreHandler(newChunkStoreNode(cache2, s3c, 1<<20, 8), nil, auth))
	defer srv2.Close()
	if st, b := doHTTP(t, "GET", srv2.URL+"/v1/objects/"+objectKey(dig, "pack"), testReadTok, nil); st != 200 || !bytes.Equal(b, payload) {
		t.Fatalf("corrupt refetch = %d", st)
	}
	if cache2.stats()["verify_failures"].(int64) != 1 {
		t.Fatalf("expected 1 verify failure, got %v", cache2.stats())
	}
}

func TestPackageCacheAndGitHubProxy(t *testing.T) {
	var hits atomic.Int64
	var fail atomic.Bool
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if fail.Load() {
			w.WriteHeader(500)
			return
		}
		_, _ = fmt.Fprintf(w, "ok:%s", r.URL.Path)
	}))
	defer up.Close()
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Basic ") {
			w.WriteHeader(401)
			return
		}
		_, _ = fmt.Fprintf(w, "gh:%s", r.URL.Path)
	}))
	defer gh.Close()

	tmp := t.TempDir()
	tok := filepath.Join(tmp, "gh.tok")
	_ = os.WriteFile(tok, []byte("ghp_12345\n"), 0o600)
	ttl := 10
	pc, _ := newPackageCache(&packageCacheConfig{
		Listen: "127.0.0.1:0", URL: "http://127.0.0.1:0", CacheDir: filepath.Join(tmp, "pkg"),
		MaxBytes: 1 << 20, Upstreams: map[string]string{"archive.ubuntu.com": up.URL}, IndexSeconds: &ttl, GitHubTokenFile: tok,
	})
	pc.github.upstream = gh.URL
	now := time.Now()
	pc.nowFn = func() time.Time { return now }
	srv := httptest.NewServer(pc)
	defer srv.Close()

	req, _ := http.NewRequest("GET", srv.URL+"/ubuntu/pool/a.deb", nil)
	req.Host = "archive.ubuntu.com"
	for i := 0; i < 2; i++ {
		resp, _ := http.DefaultClient.Do(req)
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || string(b) != "ok:/ubuntu/pool/a.deb" {
			t.Fatalf("pkg = %d %q", resp.StatusCode, b)
		}
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit, got %d", hits.Load())
	}

	reqIdx, _ := http.NewRequest("GET", srv.URL+"/ubuntu/dists/noble/InRelease", nil)
	reqIdx.Host = "archive.ubuntu.com"
	r1, _ := http.DefaultClient.Do(reqIdx)
	r1.Body.Close()
	now = now.Add(30 * time.Second)
	fail.Store(true)
	r2, _ := http.DefaultClient.Do(reqIdx)
	sb, _ := io.ReadAll(r2.Body)
	r2.Body.Close()
	if r2.StatusCode != 200 || string(sb) != "ok:/ubuntu/dists/noble/InRelease" {
		t.Fatalf("expected stale 200, got %d %q", r2.StatusCode, sb)
	}

	if st, b := doHTTP(t, "GET", srv.URL+"/github/octocat/hello/info/refs?service=git-upload-pack", "", nil); st != 200 || string(b) != "gh:/octocat/hello/info/refs" {
		t.Fatalf("github fetch: %d %q", st, b)
	}
	if st, _ := doHTTP(t, "GET", srv.URL+"/github/octocat/hello/info/refs?service=git-receive-pack", "", nil); st != 403 {
		t.Fatalf("expected 403 for push, got %d", st)
	}
}
