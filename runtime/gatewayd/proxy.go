package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	maxExecStartBodyBytes = 1 * 1024 * 1024 // 1 MiB (matches DEFAULT_MAX_JSON_BODY_BYTES)
	maxHeartbeatBodyBytes = 16 * 1024 * 1024
)

var hopByHopHeaders = map[string]struct{}{
	"Connection":          {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Te":                  {},
	"Trailers":            {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
}

type Stats struct {
	FastExecSession   atomic.Int64
	FastExecStart     atomic.Int64
	FastJobRead       atomic.Int64
	FastFileGet       atomic.Int64
	FastUpload        atomic.Int64
	UpstreamFallbacks atomic.Int64
	UpstreamDirect    atomic.Int64
	ActiveRequests    atomic.Int64
}

type GatewayFrontDoor struct {
	upstreamURL   *url.URL
	upstreamProxy *httputil.ReverseProxy
	workerClient  *http.Client
	seedClient    *http.Client
	creds         Credentials
	execSigner    *ExecSessionRoutes
	state         *RouteState
	tunnels       *TunnelHub
	forwards      *ForwardHub
	stats         Stats
	now           func() time.Time
}

func NewGatewayFrontDoor(
	upstreamRaw string,
	creds Credentials,
	heartbeatTTL time.Duration,
	routeTTL time.Duration,
) (*GatewayFrontDoor, error) {
	upstreamURL, err := url.Parse(upstreamRaw)
	if err != nil {
		return nil, err
	}
	signer, err := NewExecSessionRoutes(creds.GatewayToken)
	if err != nil {
		return nil, err
	}
	workerDialer := &net.Dialer{
		Timeout:   1500 * time.Millisecond,
		KeepAlive: 30 * time.Second,
	}
	retryDialContext := func(ctx context.Context, network, addr string) (net.Conn, error) {
		var lastErr error
		for attempt := 0; attempt < 3; attempt++ {
			conn, err := workerDialer.DialContext(ctx, network, addr)
			if err == nil {
				return conn, nil
			}
			lastErr = err
			if ctx.Err() != nil {
				return nil, err
			}
			var netErr net.Error
			if !errors.Is(err, context.DeadlineExceeded) && !(errors.As(err, &netErr) && netErr.Timeout()) {
				return nil, err
			}
		}
		return nil, lastErr
	}
	workerTransport := &http.Transport{
		Proxy:                 nil,
		DialContext:           retryDialContext,
		MaxIdleConns:          4096,
		MaxIdleConnsPerHost:   512,
		MaxConnsPerHost:       0,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 95 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		DisableCompression:    true,
	}
	upstreamTransport := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 660 * time.Second,
		DisableCompression:    true,
	}
	state := NewRouteState(heartbeatTTL, routeTTL)
	fd := &GatewayFrontDoor{
		upstreamURL: upstreamURL,
		workerClient: &http.Client{
			Transport: workerTransport,
		},
		seedClient: &http.Client{
			Transport: upstreamTransport,
			Timeout:   10 * time.Second,
		},
		creds:      creds,
		execSigner: signer,
		state:      state,
		tunnels:    NewTunnelHub(),
		forwards:   NewForwardHub(),
		now:        time.Now,
	}
	proxy := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = upstreamURL.Scheme
			req.URL.Host = upstreamURL.Host
			req.Host = upstreamURL.Host
			req.Header.Del(routeHintHeader)
			req.Header.Set(frontDoorHeader, "1")
		},
		Transport: upstreamTransport,
		ModifyResponse: func(resp *http.Response) error {
			if hint := resp.Header.Get(routeHintHeader); hint != "" {
				resp.Header.Del(routeHintHeader)
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					if entry, ok := ParseRouteHint(hint); ok {
						fd.state.SetSandboxRoute(entry, fd.now())
					}
				}
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"error":      "gateway upstream unavailable",
				"error_code": "gateway_upstream_unavailable",
				"retryable":  true,
			})
		},
	}
	fd.upstreamProxy = proxy
	return fd, nil
}

// SeedWorkers fetches /v1/nodes from upstream Python to warm the worker table.
func (g *GatewayFrontDoor) SeedWorkers(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(g.upstreamURL.String(), "/")+"/v1/nodes", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+g.creds.GatewayToken)
	resp, err := g.seedClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
	if err != nil {
		return err
	}
	now := g.now()
	for _, w := range parseNodesList(body, now, g.state.heartbeatTTL) {
		g.state.UpsertWorker(w, now)
	}
	return nil
}

func (g *GatewayFrontDoor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.stats.ActiveRequests.Add(1)
	defer g.stats.ActiveRequests.Add(-1)

	// Never trust internal headers from external callers.
	r.Header.Del(routeHintHeader)
	r.Header.Del(frontDoorHeader)

	parsed := classifyRequest(r.Method, r.URL.Path)
	switch parsed.Kind {
	case RouteStats:
		g.handleStats(w, r)
		return
	case RouteWorkerTunnel:
		g.tunnels.HandleRegister(w, r, g.creds)
		return
	case RouteHeartbeat:
		g.handleHeartbeat(w, r)
		return
	case RouteSandboxEvict:
		g.state.EvictSandbox(parsed.SandboxID)
		g.stats.UpstreamDirect.Add(1)
		g.upstreamProxy.ServeHTTP(w, r)
		return
	case RouteBatchEvict:
		if parsed.SandboxID != "" {
			g.state.EvictSandboxPrefix(parsed.SandboxID + "-")
		} else {
			g.state.EvictAllSandboxes()
		}
		g.stats.UpstreamDirect.Add(1)
		g.upstreamProxy.ServeHTTP(w, r)
		return
	case RouteExecSession:
		if g.tryExecSessionFastPath(w, r, parsed) {
			return
		}
	case RouteSandboxExecStart:
		if g.tryExecStartFastPath(w, r, parsed) {
			return
		}
	case RouteSandboxJobRead:
		if g.tryDirectGetFastPath(w, r, parsed, &g.stats.FastJobRead) {
			return
		}
	case RouteSandboxFileGet:
		if g.tryDirectGetFastPath(w, r, parsed, &g.stats.FastFileGet) {
			return
		}
	case RouteSandboxUpload:
		if g.tryUploadFastPath(w, r, parsed) {
			return
		}
	}

	g.stats.UpstreamDirect.Add(1)
	g.upstreamProxy.ServeHTTP(w, r)
}

func (g *GatewayFrontDoor) handleStats(w http.ResponseWriter, r *http.Request) {
	if !g.creds.AuthorizeGatewayToken(r.Header) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
		return
	}
	freshWorkers, cachedRoutes := g.state.Counts(g.now())
	tunnelNodes, tunnelIdleConns := g.tunnels.Stats()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                 true,
		"fresh_workers":      freshWorkers,
		"cached_routes":      cachedRoutes,
		"tunnel_nodes":       tunnelNodes,
		"tunnel_idle_conns":  tunnelIdleConns,
		"forward_sites":      g.forwards.SiteCount(),
		"active_requests":    g.stats.ActiveRequests.Load(),
		"fast_exec_session":  g.stats.FastExecSession.Load(),
		"fast_exec_start":    g.stats.FastExecStart.Load(),
		"fast_job_read":      g.stats.FastJobRead.Load(),
		"fast_file_get":      g.stats.FastFileGet.Load(),
		"fast_upload":        g.stats.FastUpload.Load(),
		"upstream_fallbacks": g.stats.UpstreamFallbacks.Load(),
		"upstream_direct":    g.stats.UpstreamDirect.Load(),
	})
}

func (g *GatewayFrontDoor) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	// Tee the heartbeat body so we update our in-memory worker table only after
	// upstream Python verifies the heartbeat token and accepts it (HTTP 200).
	body, err := io.ReadAll(io.LimitReader(r.Body, maxHeartbeatBodyBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "failed to read heartbeat body"})
		return
	}
	if int64(len(body)) > maxHeartbeatBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "heartbeat body too large"})
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))

	rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	g.stats.UpstreamDirect.Add(1)
	g.upstreamProxy.ServeHTTP(rec, r)
	if rec.status >= 200 && rec.status < 300 {
		now := g.now()
		if worker, ok := parseHeartbeatBody(body, now, g.state.heartbeatTTL); ok {
			g.state.UpsertWorker(worker, now)
		}
	}
}

func (g *GatewayFrontDoor) tryExecSessionFastPath(w http.ResponseWriter, r *http.Request, parsed ParsedRoute) bool {
	if !g.creds.AuthorizeSDKRoute(r.Header) {
		return false // Let upstream emit exact auth error format.
	}
	signed, ok := g.execSigner.Decode(parsed.SessionID)
	if !ok {
		return false // Let upstream emit 404 exec_session_not_found.
	}
	worker, ok := g.state.FreshWorker(signed.JobID, g.now())
	if !ok {
		g.stats.UpstreamFallbacks.Add(1)
		return false
	}
	// Reject event polls with non-empty body (matches control_plane.py).
	if parsed.Action == "events" {
		if len(r.TransferEncoding) > 0 || (r.ContentLength > 0) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "event polls must not contain a request body"})
			return true
		}
	}
	resp, err := g.doWorkerRequest(r.Context(), r.Method, worker.NodeURL, r.URL.RequestURI(), r.Header, r.Body, r.ContentLength, nil)
	if err != nil {
		// For safe GETs, fall back to Python so HeartbeatIngest.refresh runs.
		if r.Method == http.MethodGet {
			g.stats.UpstreamFallbacks.Add(1)
			return false
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error":      "sandbox worker transport failed",
			"error_code": "sandbox_worker_unreachable",
			"retryable":  true,
		})
		return true
	}
	defer resp.Body.Close()
	g.stats.FastExecSession.Add(1)
	copyResponse(w, resp)
	return true
}

func (g *GatewayFrontDoor) tryExecStartFastPath(w http.ResponseWriter, r *http.Request, parsed ParsedRoute) bool {
	if !g.creds.AuthorizeSDKRoute(r.Header) {
		return false
	}
	route, worker, ok := g.state.LookupSandbox(parsed.SandboxID, g.now())
	if !ok {
		return false
	}
	if r.ContentLength > maxExecStartBodyBytes {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxExecStartBodyBytes+1))
	if err != nil || len(body) > maxExecStartBodyBytes {
		r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(body), r.Body))
		return false
	}
	prefix, err := g.execSigner.Prefix(SignedExecRoute{
		SandboxID:         route.SandboxID,
		SandboxGeneration: route.Generation,
		NodeID:            route.NodeID,
		JobID:             route.JobID,
		IssuedAt:          g.now().Unix(),
	})
	if err != nil {
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		return false
	}
	extra := map[string]string{execSessionPrefixHeader: prefix}
	resp, err := g.doWorkerRequest(r.Context(), r.Method, worker.NodeURL, r.URL.RequestURI(), r.Header, bytes.NewReader(body), int64(len(body)), extra)
	if err != nil || shouldFallbackStatus(resp.StatusCode) {
		if resp != nil {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
			resp.Body.Close()
		}
		g.state.EvictSandbox(parsed.SandboxID)
		g.stats.UpstreamFallbacks.Add(1)
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		return false
	}
	defer resp.Body.Close()
	g.stats.FastExecStart.Add(1)
	copyResponse(w, resp)
	return true
}

func (g *GatewayFrontDoor) tryDirectGetFastPath(w http.ResponseWriter, r *http.Request, parsed ParsedRoute, counter *atomic.Int64) bool {
	if !g.creds.AuthorizeSDKRoute(r.Header) {
		return false
	}
	_, worker, ok := g.state.LookupSandbox(parsed.SandboxID, g.now())
	if !ok {
		return false
	}
	resp, err := g.doWorkerRequest(r.Context(), r.Method, worker.NodeURL, r.URL.RequestURI(), r.Header, nil, 0, nil)
	if err != nil || shouldFallbackStatus(resp.StatusCode) {
		if resp != nil {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
			resp.Body.Close()
		}
		g.state.EvictSandbox(parsed.SandboxID)
		g.stats.UpstreamFallbacks.Add(1)
		return false
	}
	defer resp.Body.Close()
	counter.Add(1)
	copyResponse(w, resp)
	return true
}

func (g *GatewayFrontDoor) tryUploadFastPath(w http.ResponseWriter, r *http.Request, parsed ParsedRoute) bool {
	if !g.creds.AuthorizeSDKRoute(r.Header) {
		return false
	}
	route, worker, ok := g.state.LookupSandbox(parsed.SandboxID, g.now())
	if !ok {
		return false
	}
	// Require known Content-Length for zero-copy framed upload streaming.
	if r.ContentLength < 0 {
		return false
	}
	extra := map[string]string{
		sandboxGenerationHeader: strconv.FormatInt(route.Generation, 10),
	}
	resp, err := g.doWorkerRequest(r.Context(), r.Method, worker.NodeURL, r.URL.RequestURI(), r.Header, r.Body, r.ContentLength, extra)
	if err != nil {
		g.state.EvictSandbox(parsed.SandboxID)
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error":      "sandbox worker transport failed during upload",
			"error_code": "sandbox_worker_unreachable",
			"retryable":  true,
		})
		return true
	}
	defer resp.Body.Close()
	if shouldFallbackStatus(resp.StatusCode) {
		g.state.EvictSandbox(parsed.SandboxID)
	}
	g.stats.FastUpload.Add(1)
	copyResponse(w, resp)
	return true
}

func shouldFallbackStatus(code int) bool {
	return code == http.StatusNotFound || code == http.StatusConflict || code == http.StatusServiceUnavailable
}

func (g *GatewayFrontDoor) doWorkerRequest(
	ctx context.Context,
	method string,
	workerBase string,
	requestURI string,
	incomingHeaders http.Header,
	body io.Reader,
	contentLength int64,
	extra map[string]string,
) (*http.Response, error) {
	targetURL := strings.TrimRight(workerBase, "/") + requestURI
	req, err := http.NewRequestWithContext(ctx, method, targetURL, body)
	if err != nil {
		return nil, err
	}
	if contentLength > 0 {
		req.ContentLength = contentLength
	}
	for k, vals := range incomingHeaders {
		ck := http.CanonicalHeaderKey(k)
		if _, skip := hopByHopHeaders[ck]; skip {
			continue
		}
		// Strip client credentials and internal headers before forwarding.
		if ck == "Authorization" || ck == "X-Ucloud-Sandbox-Token" || ck == "Host" || ck == "Content-Length" {
			continue
		}
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Authorization", "Bearer "+g.creds.NodeControlToken)
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	return g.workerClient.Do(req)
}

func copyResponse(w http.ResponseWriter, resp *http.Response) {
	for k, vals := range resp.Header {
		ck := http.CanonicalHeaderKey(k)
		if _, skip := hopByHopHeaders[ck]; skip {
			continue
		}
		if ck == http.CanonicalHeaderKey(routeHintHeader) {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func writeJSON(w http.ResponseWriter, status int, payload map[string]any) {
	encoded, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	w.WriteHeader(status)
	_, _ = w.Write(encoded)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
