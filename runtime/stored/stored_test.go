package main

import (
	"bytes"
	"context"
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
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		prefix := r.URL.Query().Get("prefix")
		f.mu.Lock()
		var keys []string
		for k := range f.objects {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		tok := r.URL.Query().Get("continuation-token")
		var b strings.Builder
		b.WriteString(`<ListBucketResult>`)
		if tok == "" && len(keys) > 1 {
			fmt.Fprintf(&b, "<IsTruncated>true</IsTruncated><NextContinuationToken>p2</NextContinuationToken><Contents><Key>%s</Key><Size>%d</Size></Contents>", keys[0], len(f.objects[keys[0]]))
		} else {
			start := 0
			if tok == "p2" {
				start = 1
			}
			b.WriteString(`<IsTruncated>false</IsTruncated>`)
			for _, k := range keys[start:] {
				fmt.Fprintf(&b, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", k, len(f.objects[k]))
			}
		}
		b.WriteString(`</ListBucketResult>`)
		f.mu.Unlock()
		_, _ = io.WriteString(w, b.String())
		return
	}
	f.mu.Lock()
	data, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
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

func encodeTestLocator(packDig string, entries []locatedChunk) []byte {
	doc, _ := json.Marshal(struct {
		Meta  map[string]string `json:"meta"`
		Packs [][2]string       `json:"packs"`
	}{map[string]string{}, [][2]string{{packDig, ""}}})
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, struct {
		Magic   [8]byte
		Epoch   uint64
		Entries uint32
		JSONLen uint32
	}{locatorMagic, 1, uint32(len(entries)), uint32(len(doc))})
	buf.Write(doc)
	_ = binary.Write(&buf, binary.LittleEndian, entries)
	return buf.Bytes()
}

func TestVirtualBlobsAndListPagination(t *testing.T) {
	s3 := newFakeS3()
	defer s3.srv.Close()
	s3c, err := newS3Store(s3.srv.URL, "test-bucket", "us-east-1", "AK", "SK", true, "store", 8, 3600)
	if err != nil {
		t.Fatal(err)
	}

	c1, c2 := bytes.Repeat([]byte("A"), 4096), bytes.Repeat([]byte("B"), 4096)
	packBytes := append(make([]byte, packHeaderSize), append(append([]byte(nil), c1...), c2...)...)
	packSum := sha256.Sum256(packBytes)
	packDig := hex.EncodeToString(packSum[:])
	id1, id2 := sha256.Sum256(c1), sha256.Sum256(c2)
	blobID := strings.Repeat("b", 64)

	var tail bytes.Buffer
	_ = binary.Write(&tail, binary.LittleEndian, struct {
		M [8]byte
		C uint32
	}{tailMagic, 2})
	_ = binary.Write(&tail, binary.LittleEndian, []tailEntry{{0, 4096, id1, 0}, {4096, 4096, id2, 0}})
	tail.WriteString("TAIL-META")

	s3.put(prefixedKey("store", objectKey(packDig, "pack")), packBytes)
	s3.put(prefixedKey("store", objectKey(blobID, "tail")), tail.Bytes())

	// ListObjectsV2 pagination with SigV4 header auth.
	objs, err := s3c.listObjects(context.Background(), "store/")
	if err != nil || len(objs) != 2 {
		t.Fatalf("listObjects = %d, %v", len(objs), err)
	}

	// Mock remote chunk-index /v1/chunks/locate.
	locBytes := encodeTestLocator(packDig, []locatedChunk{
		{Pack: 0, Offset: packHeaderSize, Clen: 4096, Flags: 0},
		{Pack: 0, Offset: packHeaderSize + 4096, Clen: 4096, Flags: 0},
	})
	idxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chunks/locate" || r.Header.Get("Authorization") != "Bearer "+testWriteTok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write(locBytes)
	}))
	defer idxSrv.Close()

	cache, _ := openExtentCache(filepath.Join(t.TempDir(), "cache"), 64<<20, 1<<20, false)
	node := newChunkStoreNode(cache, s3c, 1<<20, 8)
	auth, _ := newTokenAuth([]byte(testReadTok), []byte(testWriteTok))
	blobs := newVirtualBlobs(node, &remoteIndexLocator{baseURL: idxSrv.URL, token: testWriteTok, client: http.DefaultClient})
	storeSrv := httptest.NewServer(newStoreHandler(node, blobs, auth))
	defer storeSrv.Close()

	comp := strings.Repeat("c", 64)
	if st, got := doHTTP(t, "GET", storeSrv.URL+"/v2/virtual/"+comp+"/blobs/sha256:"+blobID, testReadTok, nil); st != 200 || !bytes.Equal(got, append(append(c1, c2...), []byte("TAIL-META")...)) {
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

	s3c, _ := newS3Store(s3.srv.URL, "test-bucket", "us-east-1", "AK", "SK", true, "store", 8, 3600)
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

func TestExtentCacheStartupEvictsLeastRecentlyAccessed(t *testing.T) {
	dir := t.TempDir()
	cache, err := openExtentCache(dir, 1<<20, 4<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	installOne := func(seed byte) (extentID, string) {
		data := bytes.Repeat([]byte{seed}, 4096)
		sum := sha256.Sum256(data)
		dig := hex.EncodeToString(sum[:])
		id := extentID{digest: dig, kind: "pack", index: 0}
		f, p, err := cache.temporary()
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.Write(data)
		_ = f.Close()
		if err := cache.reserve(int64(len(data))); err != nil {
			t.Fatal(err)
		}
		e, err := cache.install(id, p, int64(len(data)), int64(len(data)), dig)
		if err != nil {
			t.Fatal(err)
		}
		return id, e.path
	}

	hotOldID, hotOldPath := installOne('H')
	coldNewerID, coldNewerPath := installOne('C')

	now := time.Now()
	// hotOld has an older mtime (60d ago) but was read 1h ago; coldNewer has a
	// newer mtime (30d ago) and was never read since.
	if err := os.Chtimes(hotOldPath, now.Add(-1*time.Hour), now.Add(-60*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(coldNewerPath, now.Add(-30*24*time.Hour), now.Add(-30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	reopened, err := openExtentCache(dir, 4096, 4<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	if !reopened.contains(hotOldID) {
		t.Fatalf("expected recently accessed extent to survive startup eviction")
	}
	if reopened.contains(coldNewerID) {
		t.Fatalf("expected cold extent to be evicted before recently accessed extent")
	}
}
