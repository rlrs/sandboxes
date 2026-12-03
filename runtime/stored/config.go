package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
)

const exitNotConfigured = 78

var (
	hostRe   = regexp.MustCompile(`^[a-z0-9.-]+$`)
	hex64Re  = regexp.MustCompile(`^[0-9a-f]{64}$`)
	digestRe = regexp.MustCompile(`^sha256:([0-9a-f]{64})$`)
)

type chunkStoreConfig struct {
	Endpoint           string           `json:"endpoint"`
	Bucket             string           `json:"bucket"`
	Region             string           `json:"region"`
	Prefix             string           `json:"prefix"`
	AccessKeyIDEnv     string           `json:"access_key_id_env"`
	SecretAccessKeyEnv string           `json:"secret_access_key_env"`
	ForcePathStyle     bool             `json:"force_path_style"`
	IndexURL           string           `json:"index_url"`
	IndexListen        string           `json:"index_listen"`
	IndexDatabase      string           `json:"index_database"`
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
	ServeIndex    bool                `json:"serve_index"`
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

func (p *packageCacheConfig) indexTTLSeconds() int {
	if p.IndexSeconds == nil {
		return 600
	}
	return *p.IndexSeconds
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
	if cfg.StoreNode != nil {
		cfg.StoreNode.URL = strings.TrimRight(cfg.StoreNode.URL, "/")
		if cfg.StoreNode.S3Concurrency == 0 {
			cfg.StoreNode.S3Concurrency = 64
		}
		if cfg.StoreNode.MirrorSeconds == 0 {
			cfg.StoreNode.MirrorSeconds = 600
		}
	}
	return &cfg, nil
}

func (c *chunkStoreConfig) validate() error {
	if c.StoreNode == nil {
		return nil
	}
	node := c.StoreNode
	if node.ExtentBytes < 1<<20 || node.ExtentBytes > 64<<20 || node.ExtentBytes&(node.ExtentBytes-1) != 0 {
		return errors.New("store_node.extent_bytes must be a power of two in [1, 64] MiB")
	}
	if node.CacheBytes < 1<<20 {
		return errors.New("store_node.cache_bytes must be at least 1 MiB")
	}
	if !filepath.IsAbs(node.CacheDir) {
		return errors.New("store_node.cache_dir must be absolute")
	}
	if node.S3Concurrency < 1 || node.S3Concurrency > 512 {
		return errors.New("store_node.s3_concurrency must be in [1, 512]")
	}
	if c.Endpoint == "" || c.Bucket == "" || c.Region == "" {
		return errors.New("chunk_store endpoint, bucket, and region are required")
	}
	if _, err := url.Parse(c.Endpoint); err != nil {
		return fmt.Errorf("chunk_store.endpoint: %w", err)
	}
	if node.ServeIndex && (c.IndexListen == "" || !filepath.IsAbs(c.IndexDatabase)) {
		return errors.New("chunk_store index_listen and absolute index_database are required when serve_index is true")
	}
	if pc := node.PackageCache; pc != nil {
		if !filepath.IsAbs(pc.CacheDir) {
			return errors.New("package_cache.cache_dir must be absolute")
		}
		if pc.MaxBytes < 1<<20 {
			return errors.New("package_cache.max_bytes must be at least 1 MiB")
		}
		if len(pc.Upstreams) == 0 {
			return errors.New("package_cache.upstreams must allowlist at least one host")
		}
		for host, origin := range pc.Upstreams {
			u, err := url.Parse(origin)
			if !hostRe.MatchString(host) || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return fmt.Errorf("package_cache.upstreams[%q] must map a host to an http(s) origin", host)
			}
		}
	}
	return nil
}

func (c *chunkStoreConfig) virtualBlobsEnabled() bool {
	trimmed := strings.TrimSpace(string(c.Nydusd))
	return len(trimmed) > 0 && trimmed != "null"
}

func (c *chunkStoreConfig) credentials() (string, string, error) {
	ak := os.Getenv(c.AccessKeyIDEnv)
	sk := os.Getenv(c.SecretAccessKeyEnv)
	if ak == "" || sk == "" {
		return "", "", fmt.Errorf("chunk store credentials are missing: %s / %s", c.AccessKeyIDEnv, c.SecretAccessKeyEnv)
	}
	return ak, sk, nil
}

// readToken reads an owner-only regular file of the service user (or root),
// stripped, 32..4096 bytes, matching environment_config.read_token.
func readToken(path string) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	owner := info.Sys().(*syscall.Stat_t).Uid
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || (owner != 0 && int(owner) != os.Geteuid()) {
		return nil, errors.New("chunk index token files must be owner-only regular files")
	}
	raw, err := io.ReadAll(io.LimitReader(file, 4097))
	if err != nil {
		return nil, err
	}
	token := strings.TrimSpace(string(raw))
	if len(token) < 32 || len(token) > 4096 {
		return nil, errors.New("chunk index token has an invalid length")
	}
	return []byte(token), nil
}

type tokenAuth struct {
	readToken  []byte
	writeToken []byte
}

func newTokenAuth(readToken, writeToken []byte) (tokenAuth, error) {
	if len(readToken) == 0 || len(writeToken) == 0 || subtle.ConstantTimeCompare(readToken, writeToken) == 1 {
		return tokenAuth{}, errors.New("the chunk store needs distinct read and write tokens")
	}
	return tokenAuth{readToken: readToken, writeToken: writeToken}, nil
}

func (a tokenAuth) isWrite(r *http.Request) bool {
	supplied := []byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	return len(a.writeToken) > 0 && subtle.ConstantTimeCompare(supplied, a.writeToken) == 1
}

func (a tokenAuth) isRead(r *http.Request) bool {
	supplied := []byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	return (len(a.readToken) > 0 && subtle.ConstantTimeCompare(supplied, a.readToken) == 1) ||
		(len(a.writeToken) > 0 && subtle.ConstantTimeCompare(supplied, a.writeToken) == 1)
}
