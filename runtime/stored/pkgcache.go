package main

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	maxPkgObjectBytes = 4 << 30
	maxGitReqBytes    = 64 << 20
	gitUpstreamHost   = "github.com"
)

var (
	pkgImmutableRe = regexp.MustCompile(`/(?:pool|by-hash)/`)
	githubPathRe   = regexp.MustCompile(`^/github/([A-Za-z0-9-]{1,39})/([A-Za-z0-9._-]{1,100})/(info/refs|git-upload-pack)$`)
)

// gitHubProxy streams read-only git smart-HTTP fetches from github.com using httputil.ReverseProxy.
type gitHubProxy struct {
	tokenFile string
	upstream  string
	mu        sync.Mutex
	token     string
	mtime     time.Time
	metrics   map[string]int64
}

func newGitHubProxy(tokenFile string) *gitHubProxy {
	return &gitHubProxy{
		tokenFile: tokenFile,
		upstream:  "https://" + gitUpstreamHost,
		metrics:   map[string]int64{"requests": 0, "refused": 0, "errors": 0, "bytes": 0},
	}
}

func (g *gitHubProxy) inc(k string, n int64) { g.mu.Lock(); g.metrics[k] += n; g.mu.Unlock() }

func (g *gitHubProxy) authHeader() (string, error) {
	info, err := os.Stat(g.tokenFile)
	if err != nil {
		return "", err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !info.ModTime().Equal(g.mtime) || g.token == "" {
		raw, err := os.ReadFile(g.tokenFile)
		if err != nil {
			return "", err
		}
		tok := strings.TrimSpace(string(raw))
		if tok == "" || len(tok) > 1024 {
			return "", errors.New("invalid GitHub token")
		}
		g.token, g.mtime = tok, info.ModTime()
	}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:"+g.token)), nil
}

func (g *gitHubProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.inc("requests", 1)
	m := githubPathRe.FindStringSubmatch(r.URL.Path)
	valid := m != nil && !strings.Contains(m[2], "..") &&
		((m[3] == "info/refs" && r.Method == http.MethodGet && r.URL.RawQuery == "service=git-upload-pack") ||
			(m[3] == "git-upload-pack" && r.Method == http.MethodPost && r.URL.RawQuery == ""))
	if !valid {
		g.inc("refused", 1)
		http.Error(w, "only git fetches from github.com", http.StatusForbidden)
		return
	}
	if r.Method == http.MethodPost {
		if r.ContentLength > maxGitReqBytes {
			g.inc("refused", 1)
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxGitReqBytes)
	}
	auth, err := g.authHeader()
	if err != nil {
		g.inc("errors", 1)
		http.Error(w, "github token unavailable", http.StatusInternalServerError)
		return
	}
	target, _ := url.Parse(g.upstream)
	reqHost := r.Host
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.URL.Path = fmt.Sprintf("/%s/%s/%s", m[1], m[2], m[3])
			pr.Out.URL.RawQuery = r.URL.RawQuery
			pr.Out.Host = target.Host
			pr.Out.Header.Set("Authorization", auth)
		},
		ModifyResponse: func(resp *http.Response) error {
			if loc := resp.Header.Get("Location"); strings.HasPrefix(loc, "https://"+gitUpstreamHost+"/") {
				resp.Header.Set("Location", "http://"+reqHost+"/github/"+strings.TrimPrefix(loc, "https://"+gitUpstreamHost+"/"))
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			g.inc("errors", 1)
			http.Error(w, "upstream error", http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(w, r)
}

type packageCache struct {
	cfg            *packageCacheConfig
	objDir, tmpDir string
	client         *http.Client
	github         *gitHubProxy
	nowFn          func() time.Time
	inflight       singleflight.Group

	mu      sync.Mutex
	total   int64
	metrics map[string]int64
}

func newPackageCache(cfg *packageCacheConfig) (*packageCache, error) {
	objDir, tmpDir := filepath.Join(cfg.CacheDir, "objects"), filepath.Join(cfg.CacheDir, "tmp")
	if err := os.MkdirAll(objDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return nil, err
	}
	var total int64
	_ = filepath.WalkDir(objDir, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil
	})
	pc := &packageCache{
		cfg: cfg, objDir: objDir, tmpDir: tmpDir, client: &http.Client{Timeout: 60 * time.Second},
		nowFn: time.Now, total: total,
		metrics: map[string]int64{"hits": 0, "misses": 0, "stale": 0, "errors": 0, "bytes_served": 0, "bytes_fetched": 0, "evicted_bytes": 0},
	}
	if cfg.GitHubTokenFile != "" {
		pc.github = newGitHubProxy(cfg.GitHubTokenFile)
	}
	return pc, nil
}

func (p *packageCache) inc(k string, n int64) { p.mu.Lock(); p.metrics[k] += n; p.mu.Unlock() }

func (p *packageCache) upstreamURL(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "http" || u.User != nil {
		return "", false
	}
	origin, ok := p.cfg.Upstreams[strings.ToLower(u.Hostname())]
	if !ok || strings.Contains("/"+u.Path+"/", "/../") {
		return "", false
	}
	path := u.Path
	if path == "" {
		path = "/"
	}
	return strings.TrimRight(origin, "/") + path, true
}

func (p *packageCache) get(rawURL string) (int, string) {
	upstream, ok := p.upstreamURL(rawURL)
	if !ok {
		return http.StatusForbidden, ""
	}
	u, _ := url.Parse(rawURL)
	immutable := pkgImmutableRe.MatchString(u.Path)
	sum := sha256.Sum256([]byte(rawURL))
	d := hex.EncodeToString(sum[:])
	target := filepath.Join(p.objDir, d[:2], d)

	fresh := func() bool {
		info, err := os.Stat(target)
		return err == nil && (immutable || p.nowFn().Sub(info.ModTime()) < p.cfg.indexTTL())
	}
	if fresh() {
		p.inc("hits", 1)
		return http.StatusOK, target
	}
	v, _, _ := p.inflight.Do(rawURL, func() (any, error) {
		if fresh() {
			p.inc("hits", 1)
			return http.StatusOK, nil
		}
		p.inc("misses", 1)
		status, err := p.fetch(upstream, target)
		if err != nil {
			p.inc("errors", 1)
			if _, serr := os.Stat(target); serr == nil {
				p.inc("stale", 1)
				return http.StatusOK, nil
			}
			return http.StatusBadGateway, nil
		}
		if status >= 500 {
			if _, serr := os.Stat(target); serr == nil {
				p.inc("stale", 1)
				return http.StatusOK, nil
			}
		}
		return status, nil
	})
	status := v.(int)
	if status != http.StatusOK {
		return status, ""
	}
	p.mu.Lock()
	over := p.total > p.cfg.MaxBytes
	p.mu.Unlock()
	if over {
		p.sweep()
	}
	return http.StatusOK, target
}

func (p *packageCache) fetch(upstream, target string) (int, error) {
	req, err := http.NewRequest(http.MethodGet, upstream, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", "ucloud-package-cache")
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		if resp.StatusCode == 403 || resp.StatusCode == 404 || resp.StatusCode == 410 {
			return resp.StatusCode, nil
		}
		return http.StatusBadGateway, nil
	}
	tmp, err := os.CreateTemp(p.tmpDir, "pkg-*")
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(tmp, io.LimitReader(resp.Body, maxPkgObjectBytes+1))
	cerr := tmp.Close()
	if err != nil || cerr != nil || n > maxPkgObjectBytes {
		_ = os.Remove(tmp.Name())
		return 0, errors.New("package fetch failed")
	}
	_ = os.MkdirAll(filepath.Dir(target), 0o700)
	var old int64
	if info, err := os.Stat(target); err == nil {
		old = info.Size()
	}
	if err := os.Rename(tmp.Name(), target); err != nil {
		_ = os.Remove(tmp.Name())
		return 0, err
	}
	now := p.nowFn()
	_ = os.Chtimes(target, now, now)
	p.inc("bytes_fetched", n)
	p.mu.Lock()
	p.total += n - old
	p.mu.Unlock()
	return http.StatusOK, nil
}

func (p *packageCache) sweep() {
	type f struct {
		atime, size int64
		path        string
	}
	var files []f
	var total int64
	_ = filepath.WalkDir(p.objDir, func(fp string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				at := info.ModTime().UnixNano()
				if st, ok := info.Sys().(*syscall.Stat_t); ok {
					at = st.Atim.Nano()
				}
				files = append(files, f{at, info.Size(), fp})
				total += info.Size()
			}
		}
		return nil
	})
	sort.Slice(files, func(i, j int) bool { return files[i].atime < files[j].atime })
	for _, x := range files {
		if total <= int64(float64(p.cfg.MaxBytes)*0.9) {
			break
		}
		if os.Remove(x.path) == nil {
			total -= x.size
			p.inc("evicted_bytes", x.size)
		}
	}
	p.mu.Lock()
	p.total = total
	p.mu.Unlock()
}

func (p *packageCache) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/github/") {
		if p.github == nil {
			http.Error(w, "no GitHub token configured", http.StatusNotFound)
			return
		}
		p.github.ServeHTTP(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "no CONNECT: HTTPS goes direct", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Scheme == "" && r.URL.Path == "/healthz" {
		p.mu.Lock()
		doc := map[string]any{"ok": true}
		for k, v := range p.metrics {
			doc[k] = v
		}
		p.mu.Unlock()
		if p.github != nil {
			p.github.mu.Lock()
			doc["github"] = p.github.metrics
			p.github.mu.Unlock()
		}
		writeJSON(w, http.StatusOK, doc)
		return
	}
	fullURL := r.URL.String()
	if r.URL.Scheme != "http" {
		fullURL = "http://" + strings.Split(r.Host, ":")[0] + r.URL.RequestURI()
	}
	status, target := p.get(fullURL)
	if target == "" {
		http.Error(w, strconv.Itoa(status), status)
		return
	}
	f, err := os.Open(target)
	if err != nil {
		http.Error(w, "500", http.StatusInternalServerError)
		return
	}
	defer f.Close()
	info, _ := f.Stat()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	sent, _ := io.Copy(w, f)
	_ = os.Chtimes(target, p.nowFn(), info.ModTime())
	p.inc("bytes_served", sent)
}
