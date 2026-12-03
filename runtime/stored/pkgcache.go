package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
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
)

const (
	maxPkgObjectBytes = 4 << 30
	maxGitReqBytes    = 64 << 20
	gitUpstreamHost   = "github.com"
)

var (
	pkgImmutableRe = regexp.MustCompile(`/(?:pool|by-hash)/`)
	githubPathRe   = regexp.MustCompile(`^/github/([A-Za-z0-9-]{1,39})/([A-Za-z0-9._-]{1,100})/(info/refs|git-upload-pack)$`)
	gitFwdReq      = []string{"Accept", "Content-Type", "Content-Encoding", "Git-Protocol", "User-Agent"}
	gitFwdResp     = []string{"Content-Type", "Cache-Control", "Expires", "Pragma", "Content-Encoding"}
)

type gitHubProxy struct {
	tokenFile string
	upstream  string // default "https://github.com"
	client    *http.Client

	mu       sync.Mutex
	token    string
	mtime    time.Time
	requests int64
	refused  int64
	errors   int64
	bytes    int64
}

func newGitHubProxy(tokenFile string) *gitHubProxy {
	return &gitHubProxy{
		tokenFile: tokenFile,
		upstream:  "https://" + gitUpstreamHost,
		client: &http.Client{
			Timeout: 300 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (g *gitHubProxy) authorization() (string, error) {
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
		if !isPrintableNonEmpty(tok, 1024) {
			return "", errors.New("the GitHub token file holds no usable token")
		}
		g.token = tok
		g.mtime = info.ModTime()
	}
	creds := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + g.token))
	return "Basic " + creds, nil
}

func (g *gitHubProxy) metrics() map[string]int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return map[string]int64{
		"requests": g.requests,
		"refused":  g.refused,
		"errors":   g.errors,
		"bytes":    g.bytes,
	}
}

func (g *gitHubProxy) handle(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	g.requests++
	g.mu.Unlock()

	m := githubPathRe.FindStringSubmatch(r.URL.Path)
	query := r.URL.RawQuery
	valid := m != nil && !strings.Contains(m[2], "..")
	if valid {
		endpoint := m[3]
		if endpoint == "info/refs" {
			valid = query == "service=git-upload-pack" && r.Method == http.MethodGet
		} else {
			valid = query == "" && r.Method == http.MethodPost
		}
	}
	if !valid {
		g.mu.Lock()
		g.refused++
		g.mu.Unlock()
		writePlain(w, http.StatusForbidden, "only git fetches from github.com\n")
		return
	}

	var body []byte
	if r.Method == http.MethodPost {
		if r.ContentLength > maxGitReqBytes {
			g.mu.Lock()
			g.refused++
			g.mu.Unlock()
			writePlain(w, http.StatusRequestEntityTooLarge, "request too large\n")
			return
		}
		var err error
		body, err = io.ReadAll(io.LimitReader(r.Body, maxGitReqBytes+1))
		if err != nil || int64(len(body)) > maxGitReqBytes {
			g.mu.Lock()
			g.refused++
			g.mu.Unlock()
			writePlain(w, http.StatusRequestEntityTooLarge, "request too large\n")
			return
		}
	}

	auth, err := g.authorization()
	if err != nil {
		g.mu.Lock()
		g.errors++
		g.mu.Unlock()
		writePlain(w, http.StatusInternalServerError, "github token unavailable\n")
		return
	}

	target := fmt.Sprintf("%s/%s/%s/%s", strings.TrimRight(g.upstream, "/"), m[1], m[2], m[3])
	if query != "" {
		target += "?" + query
	}
	var reqBody io.Reader
	if body != nil {
		reqBody = bytes.NewReader(body)
	}
	upReq, err := http.NewRequestWithContext(r.Context(), r.Method, target, reqBody)
	if err != nil {
		g.mu.Lock()
		g.errors++
		g.mu.Unlock()
		writePlain(w, http.StatusBadGateway, "upstream error\n")
		return
	}
	for _, name := range gitFwdReq {
		if val := r.Header.Get(name); val != "" {
			upReq.Header.Set(name, val)
		}
	}
	upReq.Header.Set("Authorization", auth)

	resp, err := g.client.Do(upReq)
	if err != nil {
		g.mu.Lock()
		g.errors++
		g.mu.Unlock()
		writePlain(w, http.StatusBadGateway, "upstream error\n")
		return
	}
	defer resp.Body.Close()

	for _, name := range gitFwdResp {
		if val := resp.Header.Get(name); val != "" {
			w.Header().Set(name, val)
		}
	}
	if loc := resp.Header.Get("Location"); strings.HasPrefix(loc, "https://"+gitUpstreamHost+"/") {
		w.Header().Set("Location", fmt.Sprintf("http://%s/github/%s", r.Host, strings.TrimPrefix(loc, "https://"+gitUpstreamHost+"/")))
	}
	w.WriteHeader(resp.StatusCode)
	n, _ := io.Copy(w, resp.Body)
	g.mu.Lock()
	g.bytes += n
	g.mu.Unlock()
}

// --- PackageCache HTTP proxy ---

type packageCache struct {
	cfg    *packageCacheConfig
	root   string
	objDir string
	tmpDir string
	client *http.Client
	github *gitHubProxy
	nowFn  func() time.Time

	mu      sync.Mutex
	locks   map[string]*sync.Mutex
	total   int64
	metrics map[string]int64
}

func newPackageCache(cfg *packageCacheConfig) (*packageCache, error) {
	objDir := filepath.Join(cfg.CacheDir, "objects")
	tmpDir := filepath.Join(cfg.CacheDir, "tmp")
	if err := os.MkdirAll(objDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return nil, err
	}
	var total int64
	_ = filepath.WalkDir(objDir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, serr := d.Info(); serr == nil {
				total += info.Size()
			}
		}
		return nil
	})
	pc := &packageCache{
		cfg:    cfg,
		root:   cfg.CacheDir,
		objDir: objDir,
		tmpDir: tmpDir,
		client: &http.Client{Timeout: 60 * time.Second},
		nowFn:  time.Now,
		locks:  map[string]*sync.Mutex{},
		total:  total,
		metrics: map[string]int64{
			"hits": 0, "misses": 0, "stale": 0, "errors": 0,
			"bytes_served": 0, "bytes_fetched": 0, "evicted_bytes": 0,
		},
	}
	if cfg.GitHubTokenFile != "" {
		pc.github = newGitHubProxy(cfg.GitHubTokenFile)
	}
	return pc, nil
}

func (p *packageCache) inc(name string, delta int64) {
	p.mu.Lock()
	p.metrics[name] += delta
	p.mu.Unlock()
}

func (p *packageCache) lockFor(key string) *sync.Mutex {
	p.mu.Lock()
	defer p.mu.Unlock()
	m := p.locks[key]
	if m == nil {
		m = &sync.Mutex{}
		p.locks[key] = m
	}
	return m
}

func (p *packageCache) upstreamURL(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "http" || u.User != nil {
		return "", false
	}
	host := strings.ToLower(u.Hostname())
	origin, ok := p.cfg.Upstreams[host]
	if !ok {
		return "", false
	}
	for _, seg := range strings.Split(u.Path, "/") {
		if seg == ".." {
			return "", false
		}
	}
	path := u.Path
	if path == "" {
		path = "/"
	}
	return strings.TrimRight(origin, "/") + path, true
}

func (p *packageCache) cachePath(rawURL string) string {
	sum := sha256.Sum256([]byte(rawURL))
	d := hex.EncodeToString(sum[:])
	return filepath.Join(p.objDir, d[:2], d)
}

func (p *packageCache) isFresh(target string, immutable bool) bool {
	info, err := os.Stat(target)
	if err != nil {
		return false
	}
	if immutable {
		return true
	}
	ttl := time.Duration(p.cfg.indexTTLSeconds()) * time.Second
	return p.nowFn().Sub(info.ModTime()) < ttl
}

func (p *packageCache) get(rawURL string) (int, string) {
	upstream, ok := p.upstreamURL(rawURL)
	if !ok {
		return http.StatusForbidden, ""
	}
	u, _ := url.Parse(rawURL)
	immutable := pkgImmutableRe.MatchString(u.Path)
	target := p.cachePath(rawURL)

	if p.isFresh(target, immutable) {
		p.inc("hits", 1)
		return http.StatusOK, target
	}
	mu := p.lockFor(rawURL)
	mu.Lock()
	if p.isFresh(target, immutable) {
		mu.Unlock()
		p.inc("hits", 1)
		return http.StatusOK, target
	}
	p.inc("misses", 1)
	status, err := p.fetch(upstream, target)
	mu.Unlock()

	if err != nil {
		p.inc("errors", 1)
		if _, serr := os.Stat(target); serr == nil {
			p.inc("stale", 1)
			return http.StatusOK, target
		}
		return http.StatusBadGateway, ""
	}
	if status != http.StatusOK {
		if status >= 500 {
			if _, serr := os.Stat(target); serr == nil {
				p.inc("stale", 1)
				return http.StatusOK, target
			}
		}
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
		if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
			return resp.StatusCode, nil
		}
		return http.StatusBadGateway, nil
	}
	tmp, err := os.CreateTemp(p.tmpDir, "pkg-*")
	if err != nil {
		return 0, err
	}
	tmpName := tmp.Name()
	n, err := io.Copy(tmp, io.LimitReader(resp.Body, maxPkgObjectBytes+1))
	closeErr := tmp.Close()
	if err != nil || closeErr != nil || n > maxPkgObjectBytes {
		_ = os.Remove(tmpName)
		if err != nil {
			return 0, err
		}
		if closeErr != nil {
			return 0, closeErr
		}
		return 0, errors.New("object exceeds the package cache's object limit")
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		_ = os.Remove(tmpName)
		return 0, err
	}
	var replaced int64
	if info, serr := os.Stat(target); serr == nil {
		replaced = info.Size()
	}
	if err := os.Rename(tmpName, target); err != nil {
		_ = os.Remove(tmpName)
		return 0, err
	}
	now := p.nowFn()
	_ = os.Chtimes(target, now, now)
	p.inc("bytes_fetched", n)
	p.mu.Lock()
	p.total += n - replaced
	p.mu.Unlock()
	return http.StatusOK, nil
}

func (p *packageCache) sweep() {
	type item struct {
		atime int64
		size  int64
		path  string
	}
	var files []item
	var total int64
	_ = filepath.WalkDir(p.objDir, func(fp string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		info, serr := d.Info()
		if serr != nil {
			return nil
		}
		atime := info.ModTime().UnixNano()
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			atime = st.Atim.Nano()
		}
		files = append(files, item{atime: atime, size: info.Size(), path: fp})
		total += info.Size()
		return nil
	})
	sort.Slice(files, func(i, j int) bool { return files[i].atime < files[j].atime })
	targetMax := int64(float64(p.cfg.MaxBytes) * 0.9)
	for _, f := range files {
		if total <= targetMax {
			break
		}
		if err := os.Remove(f.path); err == nil {
			total -= f.size
			p.inc("evicted_bytes", f.size)
		}
	}
	p.mu.Lock()
	p.total = total
	p.mu.Unlock()
}

func (p *packageCache) touchAtime(target string) {
	info, err := os.Stat(target)
	if err != nil {
		return
	}
	_ = os.Chtimes(target, p.nowFn(), info.ModTime())
}

func writePlain(w http.ResponseWriter, status int, text string) {
	w.Header().Set("Content-Type", "text/plain")
	w.Header().Set("Content-Length", strconv.Itoa(len(text)))
	w.WriteHeader(status)
	_, _ = io.WriteString(w, text)
}

func (p *packageCache) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect || r.Method == http.MethodPut || r.Method == http.MethodDelete {
		writePlain(w, http.StatusMethodNotAllowed, "no CONNECT: HTTPS goes direct\n")
		return
	}
	if strings.HasPrefix(r.URL.Path, "/github/") {
		if p.github == nil {
			writePlain(w, http.StatusNotFound, "no GitHub token configured\n")
			return
		}
		p.github.handle(w, r)
		return
	}
	if r.Method == http.MethodPost {
		writePlain(w, http.StatusMethodNotAllowed, "no CONNECT: HTTPS goes direct\n")
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writePlain(w, http.StatusMethodNotAllowed, "method not allowed\n")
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
			doc["github"] = p.github.metrics()
		}
		raw, _ := json.Marshal(doc)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(raw)
		}
		return
	}

	var fullURL string
	if r.URL.Scheme == "http" {
		fullURL = r.URL.String()
	} else {
		host := strings.Split(r.Host, ":")[0]
		fullURL = "http://" + host + r.URL.RequestURI()
	}

	status, target := p.get(fullURL)
	if target == "" {
		body := fmt.Sprintf("%d\n", status)
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(status)
		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, body)
		}
		return
	}
	f, err := os.Open(target)
	if err != nil {
		writePlain(w, http.StatusInternalServerError, "500\n")
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		writePlain(w, http.StatusInternalServerError, "500\n")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	sent, _ := io.Copy(w, f)
	p.touchAtime(target)
	p.inc("bytes_served", sent)
}
