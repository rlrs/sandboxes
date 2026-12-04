// Command ucloud-stored is the Store node hot-path daemon: chunk store (ranged
// reads + hedged S3 extent fills + virtual nydusd blobs + replica mirror) and
// HTTP package cache + read-only GitHub git proxy, using only the Go stdlib.
package main

import (
	"container/list"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const exitNotConfigured = 78

var hex64Re = regexp.MustCompile(`^[0-9a-f]{64}$`)

// flightGroup coalesces concurrent work by key (stdlib singleflight).
type flightCall[V any] struct {
	done chan struct{}
	val  V
	err  error
}

type flightGroup[V any] struct {
	mu    sync.Mutex
	calls map[string]*flightCall[V]
}

func (g *flightGroup[V]) Do(key string, fn func() (V, error)) (V, error, bool) {
	g.mu.Lock()
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		<-c.done
		return c.val, c.err, true
	}
	if g.calls == nil {
		g.calls = map[string]*flightCall[V]{}
	}
	c := &flightCall[V]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		close(c.done)
	}()
	c.val, c.err = fn()
	return c.val, c.err, false
}

// lruCache is a bounded thread-safe LRU cache.
type lruEntry[K comparable, V any] struct {
	key K
	val V
}

type lruCache[K comparable, V any] struct {
	mu    sync.Mutex
	cap   int
	order *list.List
	items map[K]*list.Element
}

func newLRUCache[K comparable, V any](cap int) *lruCache[K, V] {
	return &lruCache[K, V]{cap: cap, order: list.New(), items: map[K]*list.Element{}}
}

func (c *lruCache[K, V]) Get(k K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		c.order.MoveToBack(el)
		return el.Value.(*lruEntry[K, V]).val, true
	}
	var zero V
	return zero, false
}

func (c *lruCache[K, V]) Add(k K, v V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		el.Value.(*lruEntry[K, V]).val = v
		c.order.MoveToBack(el)
		return
	}
	c.items[k] = c.order.PushBack(&lruEntry[K, V]{key: k, val: v})
	if c.order.Len() > c.cap {
		old := c.order.Remove(c.order.Front()).(*lruEntry[K, V])
		delete(c.items, old.key)
	}
}

type chunkStoreConfig struct {
	Endpoint           string           `json:"endpoint"`
	Bucket             string           `json:"bucket"`
	Region             string           `json:"region"`
	Prefix             string           `json:"prefix"`
	AccessKeyIDEnv     string           `json:"access_key_id_env"`
	SecretAccessKeyEnv string           `json:"secret_access_key_env"`
	ForcePathStyle     bool             `json:"force_path_style"`
	IndexURL           string           `json:"index_url"`
	ReadTokenFile      string           `json:"read_token_file"`
	WriteTokenFile     string           `json:"write_token_file"`
	URLTTLSeconds      int              `json:"url_ttl_seconds"`
	StoreNode          *storeNodeConfig `json:"store_node"`
	Nydusd             json.RawMessage  `json:"nydusd"`
}

type storeNodeConfig struct {
	URL           string              `json:"url"`
	Listen        string              `json:"listen"`
	CacheDir      string              `json:"cache_dir"`
	CacheBytes    int64               `json:"cache_bytes"`
	ExtentBytes   int64               `json:"extent_bytes"`
	S3Concurrency int                 `json:"s3_concurrency"`
	Replica       bool                `json:"replica"`
	MirrorSeconds int                 `json:"mirror_seconds"`
	PackageCache  *packageCacheConfig `json:"package_cache"`
}

type packageCacheConfig struct {
	Listen          string            `json:"listen"`
	URL             string            `json:"url"`
	CacheDir        string            `json:"cache_dir"`
	MaxBytes        int64             `json:"max_bytes"`
	Upstreams       map[string]string `json:"upstreams"`
	IndexSeconds    *int              `json:"index_seconds"`
	GitHubTokenFile string            `json:"github_token_file"`
}

func (p *packageCacheConfig) indexTTL() time.Duration {
	if p.IndexSeconds == nil {
		return 600 * time.Second
	}
	return time.Duration(*p.IndexSeconds) * time.Second
}

func loadConfig(path string) (*chunkStoreConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg chunkStoreConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("chunk store config: %w", err)
	}
	cfg.Prefix = strings.Trim(cfg.Prefix, "/")
	if cfg.URLTTLSeconds == 0 {
		cfg.URLTTLSeconds = 86400
	}
	if n := cfg.StoreNode; n != nil {
		n.URL = strings.TrimRight(n.URL, "/")
		if n.S3Concurrency == 0 {
			n.S3Concurrency = 64
		}
		if n.MirrorSeconds == 0 {
			n.MirrorSeconds = 600
		}
		if n.ExtentBytes < 1<<20 || n.ExtentBytes > 64<<20 || n.ExtentBytes&(n.ExtentBytes-1) != 0 {
			return nil, errors.New("store_node.extent_bytes must be a power of two in [1, 64] MiB")
		}
		if n.CacheBytes < 1<<20 || !filepath.IsAbs(n.CacheDir) {
			return nil, errors.New("store_node cache_dir must be absolute and cache_bytes >= 1 MiB")
		}
	}
	return &cfg, nil
}

func readToken(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	uid := info.Sys().(*syscall.Stat_t).Uid
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || (uid != 0 && int(uid) != os.Geteuid()) {
		return nil, errors.New("chunk index token files must be owner-only regular files")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return nil, err
	}
	tok := strings.TrimSpace(string(raw))
	if len(tok) < 32 || len(tok) > 4096 {
		return nil, errors.New("chunk index token has an invalid length")
	}
	return []byte(tok), nil
}

type tokenAuth struct{ read, write []byte }

func newTokenAuth(r, w []byte) (tokenAuth, error) {
	if len(r) == 0 || len(w) == 0 || subtle.ConstantTimeCompare(r, w) == 1 {
		return tokenAuth{}, errors.New("the chunk store needs distinct read and write tokens")
	}
	return tokenAuth{read: r, write: w}, nil
}

func (a tokenAuth) isWrite(r *http.Request) bool {
	got := []byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	return subtle.ConstantTimeCompare(got, a.write) == 1
}

func (a tokenAuth) isRead(r *http.Request) bool {
	got := []byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	return subtle.ConstantTimeCompare(got, a.read) == 1 || subtle.ConstantTimeCompare(got, a.write) == 1
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	raw, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	if status >= 400 {
		w.Header().Set("Connection", "close")
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func startServer(addr string, handler http.Handler, label string) (*http.Server, net.Listener) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen %s (%s): %v", label, addr, err)
	}
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       5 * time.Minute,
		MaxHeaderBytes:    64 << 10,
	}
	log.Printf("ucloud-stored: %s listening on %s", label, ln.Addr())
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Fatalf("%s server: %v", label, err)
		}
	}()
	return srv, ln
}

func main() {
	configPath := flag.String("config", "", "path to chunk-store.json")
	flag.Parse()
	if *configPath == "" {
		log.Fatal("--config is required")
	}
	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	if cfg.StoreNode == nil {
		fmt.Println("immutable_environments.chunk_store.store_node is not configured")
		os.Exit(exitNotConfigured)
	}
	readTok, err := readToken(cfg.ReadTokenFile)
	if err != nil {
		log.Fatal(err)
	}
	writeTok, err := readToken(cfg.WriteTokenFile)
	if err != nil {
		log.Fatal(err)
	}
	auth, err := newTokenAuth(readTok, writeTok)
	if err != nil {
		log.Fatal(err)
	}
	ak, sk := os.Getenv(cfg.AccessKeyIDEnv), os.Getenv(cfg.SecretAccessKeyEnv)
	if ak == "" || sk == "" {
		log.Fatalf("chunk store credentials are missing: %s / %s", cfg.AccessKeyIDEnv, cfg.SecretAccessKeyEnv)
	}

	s3c, err := newS3Store(cfg.Endpoint, cfg.Bucket, cfg.Region, ak, sk, cfg.ForcePathStyle, cfg.Prefix, cfg.StoreNode.S3Concurrency, cfg.URLTTLSeconds)
	if err != nil {
		log.Fatal(err)
	}
	cache, err := openExtentCache(cfg.StoreNode.CacheDir, cfg.StoreNode.CacheBytes, cfg.StoreNode.ExtentBytes, cfg.StoreNode.Replica)
	if err != nil {
		log.Fatal(err)
	}
	node := newChunkStoreNode(cache, s3c, cfg.StoreNode.ExtentBytes, cfg.StoreNode.S3Concurrency)

	var servers []*http.Server
	var closers []func()

	var blobs *virtualBlobs
	if s := strings.TrimSpace(string(cfg.Nydusd)); len(s) > 0 && s != "null" {
		var loc *remoteIndexLocator
		if cfg.IndexURL != "" {
			loc = &remoteIndexLocator{baseURL: cfg.IndexURL, token: string(writeTok), client: &http.Client{Timeout: 60 * time.Second}}
		}
		blobs = newVirtualBlobs(node, loc)
	}
	if cfg.StoreNode.Replica {
		mirror := newReplicaMirror(node, cfg.Prefix, time.Duration(cfg.StoreNode.MirrorSeconds)*time.Second, 16)
		node.mirror = mirror
		mirror.start()
		closers = append(closers, mirror.stop)
	}
	srv, _ := startServer(cfg.StoreNode.Listen, newStoreHandler(node, blobs, auth), "chunk-store")
	servers = append(servers, srv)

	if pcCfg := cfg.StoreNode.PackageCache; pcCfg != nil {
		pc, err := newPackageCache(pcCfg)
		if err != nil {
			log.Fatal(err)
		}
		srv, _ := startServer(pcCfg.Listen, pc, "package-cache")
		servers = append(servers, srv)
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	log.Printf("ucloud-stored: received %v, shutting down", <-sigCh)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, s := range servers {
		wg.Add(1)
		go func(srv *http.Server) { defer wg.Done(); _ = srv.Shutdown(ctx) }(s)
	}
	wg.Wait()
	for _, fn := range closers {
		fn()
	}
}
