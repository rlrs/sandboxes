package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/proxy"
)

// ForwardSiteConfig configures one gateway-initiated forward proxy site
// (for example, a single multiplexed `ssh -N -D 127.0.0.1:1080` SOCKS5
// tunnel through an HPC login node to air-gapped compute nodes).
type ForwardSiteConfig struct {
	Name          string
	Scheme        string // "socks5" or "direct"
	ProxyAddr     string // host:port for socks5
	AllowPatterns []string
}

type forwardSite struct {
	cfg       ForwardSiteConfig
	cidrs     []*net.IPNet
	hostGlobs []string
	transport *http.Transport
}

// ForwardHub routes internal loopback requests of the form
// `/forward/<site>/<host>:<port>/<rest>` through a configured per-site
// SOCKS5 (or direct) dialer to offline HPC compute nodes.
type ForwardHub struct {
	mu    sync.RWMutex
	sites map[string]*forwardSite
}

func NewForwardHub() *ForwardHub {
	return &ForwardHub{
		sites: make(map[string]*forwardSite),
	}
}

// ParseForwardProxySpec parses "<site>=<proxyURL>[|<allow1>,<allow2>,...]".
// Examples:
//   - jupiter=socks5://127.0.0.1:1080
//   - jupiter=socks5://127.0.0.1:1080|*.jupiter.fz-juelich.de,jpb*,10.0.0.0/8
//   - local=direct://|127.0.0.1
func ParseForwardProxySpec(raw string) (ForwardSiteConfig, error) {
	raw = strings.TrimSpace(raw)
	eq := strings.IndexByte(raw, '=')
	if eq <= 0 {
		return ForwardSiteConfig{}, fmt.Errorf("invalid --forward-proxy %q (expected <site>=<url>[|<allowlist>])", raw)
	}
	name := strings.TrimSpace(raw[:eq])
	if !validTunnelNodeID(name) {
		return ForwardSiteConfig{}, fmt.Errorf("invalid forward proxy site name %q", name)
	}
	rhs := strings.TrimSpace(raw[eq+1:])
	var rawURL string
	var patterns []string
	if bar := strings.IndexByte(rhs, '|'); bar >= 0 {
		rawURL = strings.TrimSpace(rhs[:bar])
		for _, item := range strings.Split(rhs[bar+1:], ",") {
			if p := strings.TrimSpace(item); p != "" {
				patterns = append(patterns, p)
			}
		}
	} else {
		rawURL = rhs
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ForwardSiteConfig{}, fmt.Errorf("invalid forward proxy URL %q: %w", rawURL, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "socks5", "socks5h":
		if parsed.Host == "" {
			return ForwardSiteConfig{}, fmt.Errorf("socks5 forward proxy %q requires host:port", rawURL)
		}
		if _, _, err := net.SplitHostPort(parsed.Host); err != nil {
			return ForwardSiteConfig{}, fmt.Errorf("socks5 forward proxy %q requires explicit port: %w", rawURL, err)
		}
		return ForwardSiteConfig{
			Name:          name,
			Scheme:        "socks5",
			ProxyAddr:     parsed.Host,
			AllowPatterns: patterns,
		}, nil
	case "direct":
		return ForwardSiteConfig{
			Name:          name,
			Scheme:        "direct",
			AllowPatterns: patterns,
		}, nil
	default:
		return ForwardSiteConfig{}, fmt.Errorf("unsupported forward proxy scheme %q (expected socks5 or direct)", parsed.Scheme)
	}
}

func (h *ForwardHub) AddSite(cfg ForwardSiteConfig) error {
	if !validTunnelNodeID(cfg.Name) {
		return fmt.Errorf("invalid forward site name %q", cfg.Name)
	}
	site := &forwardSite{cfg: cfg}
	for _, pat := range cfg.AllowPatterns {
		if strings.Contains(pat, "/") {
			_, ipNet, err := net.ParseCIDR(pat)
			if err != nil {
				return fmt.Errorf("invalid allowlist CIDR %q: %w", pat, err)
			}
			site.cidrs = append(site.cidrs, ipNet)
		} else {
			site.hostGlobs = append(site.hostGlobs, strings.ToLower(pat))
		}
	}
	baseDialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	dialFn := baseDialer.DialContext
	if cfg.Scheme == "socks5" {
		socksDialer, err := proxy.SOCKS5("tcp", cfg.ProxyAddr, nil, baseDialer)
		if err != nil {
			return fmt.Errorf("configure socks5 dialer for site %q: %w", cfg.Name, err)
		}
		if ctxDialer, ok := socksDialer.(proxy.ContextDialer); ok {
			dialFn = ctxDialer.DialContext
		} else {
			dialFn = func(_ context.Context, network, addr string) (net.Conn, error) {
				return socksDialer.Dial(network, addr)
			}
		}
	}
	site.transport = &http.Transport{
		Proxy:                 nil,
		DialContext:           dialFn,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 360 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		DisableCompression:    true,
	}
	h.mu.Lock()
	if prev, ok := h.sites[cfg.Name]; ok {
		prev.transport.CloseIdleConnections()
	}
	h.sites[cfg.Name] = site
	h.mu.Unlock()
	return nil
}

func (h *ForwardHub) SiteCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.sites)
}

func (h *ForwardHub) Close() {
	h.mu.Lock()
	sites := make([]*forwardSite, 0, len(h.sites))
	for id, s := range h.sites {
		sites = append(sites, s)
		delete(h.sites, id)
	}
	h.mu.Unlock()
	for _, s := range sites {
		s.transport.CloseIdleConnections()
	}
}

func (s *forwardSite) targetAllowed(host string) bool {
	if len(s.cidrs) == 0 && len(s.hostGlobs) == 0 {
		return true
	}
	lowerHost := strings.ToLower(host)
	if ip := net.ParseIP(host); ip != nil {
		for _, ipNet := range s.cidrs {
			if ipNet.Contains(ip) {
				return true
			}
		}
	}
	for _, glob := range s.hostGlobs {
		if matched, err := path.Match(glob, lowerHost); err == nil && matched {
			return true
		}
	}
	return false
}

func parseForwardProxyPath(escapedPath string) (site, targetHostPort, restPath, restRawPath string, ok bool) {
	if !strings.HasPrefix(escapedPath, "/forward/") {
		return "", "", "", "", false
	}
	after := escapedPath[len("/forward/"):]
	parts := strings.SplitN(after, "/", 3)
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		return "", "", "", "", false
	}
	decodedSite, err := url.PathUnescape(parts[0])
	if err != nil || !validTunnelNodeID(decodedSite) {
		return "", "", "", "", false
	}
	decodedTarget, err := url.PathUnescape(parts[1])
	if err != nil {
		return "", "", "", "", false
	}
	host, portStr, err := net.SplitHostPort(decodedTarget)
	if err != nil || host == "" || strings.ContainsAny(host, " \t\r\n/@\\") {
		return "", "", "", "", false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return "", "", "", "", false
	}
	rawRest := "/"
	if len(parts) == 3 {
		rawRest = "/" + parts[2]
	}
	decodedRest, err := url.PathUnescape(rawRest)
	if err != nil {
		return "", "", "", "", false
	}
	return decodedSite, net.JoinHostPort(host, portStr), decodedRest, rawRest, true
}

func (h *ForwardHub) ProxyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		siteName, targetHostPort, restPath, restRawPath, ok := parseForwardProxyPath(r.URL.EscapedPath())
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error": "invalid forward proxy path",
			})
			return
		}
		h.mu.RLock()
		site, exists := h.sites[siteName]
		h.mu.RUnlock()
		if !exists {
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error":      "forward proxy site not configured",
				"error_code": "forward_proxy_site_not_found",
			})
			return
		}
		host, _, _ := net.SplitHostPort(targetHostPort)
		if !site.targetAllowed(host) {
			writeJSON(w, http.StatusForbidden, map[string]any{
				"error":      "forward proxy target host not allowed",
				"error_code": "forward_proxy_target_forbidden",
			})
			return
		}
		proxy := &httputil.ReverseProxy{
			Director: func(out *http.Request) {
				out.URL.Scheme = "http"
				out.URL.Host = targetHostPort
				out.URL.Path = restPath
				out.URL.RawPath = restRawPath
				out.Host = targetHostPort
			},
			Transport:     site.transport,
			FlushInterval: -1,
			ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, err error) {
				writeJSON(rw, http.StatusServiceUnavailable, map[string]any{
					"error":      "sandbox worker forward proxy transport failed",
					"error_code": "sandbox_worker_unreachable",
					"retryable":  true,
				})
			},
		}
		proxy.ServeHTTP(w, r)
	})
}

// NewInternalProxyHandler combines both worker-initiated reverse tunnels
// (/tunnel/<node_id>/...) and gateway-initiated forward tunnels
// (/forward/<site>/<host>:<port>/...) on the loopback proxy listener.
func NewInternalProxyHandler(tunnels *TunnelHub, forwards *ForwardHub) http.Handler {
	tunnelHandler := tunnels.ProxyHandler()
	forwardHandler := forwards.ProxyHandler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.EscapedPath()
		switch {
		case strings.HasPrefix(p, "/tunnel/"):
			tunnelHandler.ServeHTTP(w, r)
		case strings.HasPrefix(p, "/forward/"):
			forwardHandler.ServeHTTP(w, r)
		default:
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error": "unknown internal proxy route",
			})
		}
	})
}
