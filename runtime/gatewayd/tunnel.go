package main

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	workerTunnelPath          = "/v1/worker-tunnel"
	workerTunnelProtocol      = "ucloud-worker-tunnel-v1"
	expectedNodeEpochHeader   = "X-UCloud-Expected-Node-Epoch"
	defaultTunnelIdleTTL      = 5 * time.Minute
	defaultTunnelWaitTimeout  = 2 * time.Second
	maxIdleTunnelConnsPerNode = 32
)

var (
	errTunnelUnavailable  = errors.New("worker tunnel unavailable")
	errTunnelEpochChanged = errors.New("worker tunnel epoch changed")
)

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

type idleTunnelConn struct {
	conn    net.Conn
	addedAt time.Time
}

type tunnelNode struct {
	nodeID    string
	nodeEpoch string
	idle      []idleTunnelConn
	notify    chan struct{}
	transport *http.Transport
	closed    bool
}

// TunnelHub accepts outbound HTTP/1.1 Upgrade connections from workers behind
// NAT or container firewalls and exposes them to local gateway processes over
// a loopback HTTP reverse proxy (/tunnel/<node_id>/<path>).
type TunnelHub struct {
	mu          sync.Mutex
	nodes       map[string]*tunnelNode
	idleTTL     time.Duration
	waitTimeout time.Duration
	now         func() time.Time
}

func NewTunnelHub() *TunnelHub {
	return &TunnelHub{
		nodes:       make(map[string]*tunnelNode),
		idleTTL:     defaultTunnelIdleTTL,
		waitTimeout: defaultTunnelWaitTimeout,
		now:         time.Now,
	}
}

func (h *TunnelHub) newTransport(nodeID, nodeEpoch string) *http.Transport {
	return &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, _network, _addr string) (net.Conn, error) {
			return h.acquireConn(ctx, nodeID, nodeEpoch)
		},
		MaxIdleConns:          maxIdleTunnelConnsPerNode,
		MaxIdleConnsPerHost:   maxIdleTunnelConnsPerNode,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 360 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		DisableCompression:    true,
	}
}

func (h *TunnelHub) RegisterConn(nodeID, nodeEpoch string, conn net.Conn) {
	now := h.now()
	var toClose []net.Conn
	var oldTransport *http.Transport

	h.mu.Lock()
	node, exists := h.nodes[nodeID]
	if exists && node.nodeEpoch != nodeEpoch {
		node.closed = true
		close(node.notify)
		for _, item := range node.idle {
			toClose = append(toClose, item.conn)
		}
		node.idle = nil
		oldTransport = node.transport
		exists = false
	}
	if !exists {
		node = &tunnelNode{
			nodeID:    nodeID,
			nodeEpoch: nodeEpoch,
			notify:    make(chan struct{}),
			transport: h.newTransport(nodeID, nodeEpoch),
		}
		h.nodes[nodeID] = node
	}
	node.idle = append(node.idle, idleTunnelConn{conn: conn, addedAt: now})
	for len(node.idle) > maxIdleTunnelConnsPerNode {
		toClose = append(toClose, node.idle[0].conn)
		node.idle = node.idle[1:]
	}
	close(node.notify)
	node.notify = make(chan struct{})
	h.mu.Unlock()

	if oldTransport != nil {
		oldTransport.CloseIdleConnections()
	}
	for _, c := range toClose {
		_ = c.Close()
	}
}

func (h *TunnelHub) LookupNode(nodeID string) (*http.Transport, string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	node, ok := h.nodes[nodeID]
	if !ok || node.closed {
		return nil, "", false
	}
	return node.transport, node.nodeEpoch, true
}

func (h *TunnelHub) acquireConn(ctx context.Context, nodeID, pinnedEpoch string) (net.Conn, error) {
	timer := time.NewTimer(h.waitTimeout)
	defer timer.Stop()

	for {
		var expired []net.Conn
		h.mu.Lock()
		node, ok := h.nodes[nodeID]
		if !ok || node.closed {
			h.mu.Unlock()
			return nil, errTunnelUnavailable
		}
		if node.nodeEpoch != pinnedEpoch {
			h.mu.Unlock()
			return nil, errTunnelEpochChanged
		}
		now := h.now()
		kept := node.idle[:0]
		for _, item := range node.idle {
			if h.idleTTL > 0 && now.Sub(item.addedAt) > h.idleTTL {
				expired = append(expired, item.conn)
			} else {
				kept = append(kept, item)
			}
		}
		node.idle = kept
		if len(node.idle) > 0 {
			last := len(node.idle) - 1
			chosen := node.idle[last].conn
			node.idle = node.idle[:last]
			h.mu.Unlock()
			for _, c := range expired {
				_ = c.Close()
			}
			return chosen, nil
		}
		waitCh := node.notify
		h.mu.Unlock()

		for _, c := range expired {
			_ = c.Close()
		}

		select {
		case <-waitCh:
			continue
		case <-timer.C:
			return nil, errTunnelUnavailable
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (h *TunnelHub) Stats() (nodes int, idleConns int) {
	now := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, node := range h.nodes {
		if node.closed {
			continue
		}
		nodes++
		for _, item := range node.idle {
			if h.idleTTL <= 0 || now.Sub(item.addedAt) <= h.idleTTL {
				idleConns++
			}
		}
	}
	return nodes, idleConns
}

func (h *TunnelHub) Close() {
	var toClose []net.Conn
	var transports []*http.Transport

	h.mu.Lock()
	for id, node := range h.nodes {
		node.closed = true
		close(node.notify)
		for _, item := range node.idle {
			toClose = append(toClose, item.conn)
		}
		node.idle = nil
		transports = append(transports, node.transport)
		delete(h.nodes, id)
	}
	h.mu.Unlock()

	for _, tr := range transports {
		tr.CloseIdleConnections()
	}
	for _, c := range toClose {
		_ = c.Close()
	}
}

func headerContainsToken(headers http.Header, key, token string) bool {
	for _, val := range headers.Values(key) {
		for _, part := range strings.Split(val, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func validTunnelNodeID(nodeID string) bool {
	if nodeID == "" || len(nodeID) > 128 {
		return false
	}
	if strings.ContainsAny(nodeID, "/\\ \t\r\n") || nodeID == "." || nodeID == ".." {
		return false
	}
	return true
}

func (h *TunnelHub) HandleRegister(w http.ResponseWriter, r *http.Request, creds Credentials) {
	if !creds.AuthorizeGatewayToken(r.Header) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
		return
	}
	q := r.URL.Query()
	nodeID := strings.TrimSpace(q.Get("node_id"))
	nodeEpoch := strings.TrimSpace(q.Get("node_epoch"))
	if !validTunnelNodeID(nodeID) || nodeEpoch == "" || len(nodeEpoch) > 128 {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "worker tunnel requires valid node_id and node_epoch query parameters",
		})
		return
	}
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), workerTunnelProtocol) ||
		!headerContainsToken(r.Header, "Connection", "upgrade") {
		w.Header().Set("Upgrade", workerTunnelProtocol)
		w.Header().Set("Connection", "Upgrade")
		writeJSON(w, http.StatusUpgradeRequired, map[string]any{
			"error": "Upgrade: " + workerTunnelProtocol + " is required",
		})
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error": "server does not support connection hijacking",
		})
		return
	}
	conn, brw, err := hj.Hijack()
	if err != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(30 * time.Second)
	}
	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: " + workerTunnelProtocol + "\r\n" +
		"Connection: Upgrade\r\n\r\n"
	if _, err := io.WriteString(conn, resp); err != nil {
		_ = conn.Close()
		return
	}
	wrapped := net.Conn(&bufferedConn{Conn: conn, r: brw.Reader})
	h.RegisterConn(nodeID, nodeEpoch, wrapped)
}

func parseTunnelProxyPath(escapedPath string) (nodeID string, restPath string, restRawPath string, ok bool) {
	if !strings.HasPrefix(escapedPath, "/tunnel/") {
		return "", "", "", false
	}
	after := escapedPath[len("/tunnel/"):]
	if after == "" {
		return "", "", "", false
	}
	var rawNodeID, rawRest string
	if idx := strings.IndexByte(after, '/'); idx >= 0 {
		rawNodeID = after[:idx]
		rawRest = after[idx:]
	} else {
		rawNodeID = after
		rawRest = "/"
	}
	decodedNodeID, err := url.PathUnescape(rawNodeID)
	if err != nil || !validTunnelNodeID(decodedNodeID) {
		return "", "", "", false
	}
	decodedRest, err := url.PathUnescape(rawRest)
	if err != nil {
		return "", "", "", false
	}
	return decodedNodeID, decodedRest, rawRest, true
}

// ProxyHandler serves internal loopback requests to /tunnel/<node_id>/<rest>.
func (h *TunnelHub) ProxyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nodeID, restPath, restRawPath, ok := parseTunnelProxyPath(r.URL.EscapedPath())
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error": "invalid tunnel path",
			})
			return
		}
		transport, currentEpoch, found := h.LookupNode(nodeID)
		if !found {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"error":      "worker tunnel unavailable",
				"error_code": "sandbox_worker_unreachable",
				"retryable":  true,
			})
			return
		}
		if expected := strings.TrimSpace(r.Header.Get(expectedNodeEpochHeader)); expected != "" && expected != currentEpoch {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error":      "node epoch mismatch",
				"error_code": "node_epoch_mismatch",
				"retryable":  true,
			})
			return
		}

		proxy := &httputil.ReverseProxy{
			Director: func(out *http.Request) {
				out.URL.Scheme = "http"
				out.URL.Host = "tunnel.internal"
				out.URL.Path = restPath
				out.URL.RawPath = restRawPath
				out.Host = "tunnel.internal"
			},
			Transport:     transport,
			FlushInterval: -1,
			ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, err error) {
				if errors.Is(err, errTunnelEpochChanged) {
					writeJSON(rw, http.StatusConflict, map[string]any{
						"error":      "node epoch mismatch",
						"error_code": "node_epoch_mismatch",
						"retryable":  true,
					})
					return
				}
				writeJSON(rw, http.StatusServiceUnavailable, map[string]any{
					"error":      "sandbox worker tunnel transport failed",
					"error_code": "sandbox_worker_unreachable",
					"retryable":  true,
				})
			},
		}
		proxy.ServeHTTP(w, r)
	})
}
