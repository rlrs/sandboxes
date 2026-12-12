package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

type chanListener struct {
	ch     chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newChanListener() *chanListener {
	return &chanListener{
		ch:     make(chan net.Conn, 16),
		closed: make(chan struct{}),
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *chanListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}
}

func dialWorkerTunnel(t *testing.T, gatewayBaseURL, gatewayToken, nodeID, nodeEpoch string) net.Conn {
	t.Helper()
	parsed, err := url.Parse(gatewayBaseURL)
	if err != nil {
		t.Fatalf("parse gateway url: %v", err)
	}
	conn, err := net.DialTimeout("tcp", parsed.Host, 5*time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	reqLine := fmt.Sprintf(
		"GET %s?node_id=%s&node_epoch=%s HTTP/1.1\r\n"+
			"Host: %s\r\n"+
			"Authorization: Bearer %s\r\n"+
			"Connection: Upgrade\r\n"+
			"Upgrade: %s\r\n\r\n",
		workerTunnelPath,
		url.QueryEscape(nodeID),
		url.QueryEscape(nodeEpoch),
		parsed.Host,
		gatewayToken,
		workerTunnelProtocol,
	)
	if _, err := io.WriteString(conn, reqLine); err != nil {
		_ = conn.Close()
		t.Fatalf("write upgrade request: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		t.Fatalf("read upgrade response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		_ = conn.Close()
		t.Fatalf("expected 101 Switching Protocols, got %d (%s)", resp.StatusCode, string(body))
	}
	return &bufferedConn{Conn: conn, r: br}
}

func TestWorkerTunnelAuthAndUpgradeValidation(t *testing.T) {
	creds := Credentials{
		GatewayToken:     "gw-secret",
		SandboxAPIToken:  "sb-secret",
		NodeControlToken: "nc-secret",
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	}))
	defer upstream.Close()

	fd, err := NewGatewayFrontDoor(upstream.URL, creds, 30*time.Second, 30*time.Second)
	if err != nil {
		t.Fatalf("NewGatewayFrontDoor: %v", err)
	}
	defer fd.tunnels.Close()
	gw := httptest.NewServer(fd)
	defer gw.Close()

	// Missing auth -> 401
	resp, err := http.Get(gw.URL + workerTunnelPath + "?node_id=gpu-1&node_epoch=ep-1")
	if err != nil {
		t.Fatalf("unauth request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}

	// Missing upgrade header -> 426
	req, _ := http.NewRequest(http.MethodGet, gw.URL+workerTunnelPath+"?node_id=gpu-1&node_epoch=ep-1", nil)
	req.Header.Set("Authorization", "Bearer gw-secret")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("missing upgrade request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUpgradeRequired {
		t.Fatalf("expected 426, got %d", resp.StatusCode)
	}

	// Bad node_id -> 400
	req, _ = http.NewRequest(http.MethodGet, gw.URL+workerTunnelPath+"?node_id=../bad&node_epoch=ep-1", nil)
	req.Header.Set("Authorization", "Bearer gw-secret")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", workerTunnelProtocol)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("bad node_id request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", resp.StatusCode)
	}
}

func TestWorkerTunnelEndToEndStreamingBinaryAndEpochRotation(t *testing.T) {
	creds := Credentials{
		GatewayToken:     "gw-secret",
		SandboxAPIToken:  "sb-secret",
		NodeControlToken: "nc-secret",
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	}))
	defer upstream.Close()

	fd, err := NewGatewayFrontDoor(upstream.URL, creds, 30*time.Second, 30*time.Second)
	if err != nil {
		t.Fatalf("NewGatewayFrontDoor: %v", err)
	}
	defer fd.tunnels.Close()
	gw := httptest.NewServer(fd)
	defer gw.Close()
	tunnelProxy := httptest.NewServer(fd.tunnels.ProxyHandler())
	defer tunnelProxy.Close()

	// Start a mock worker HTTP server whose listener is fed outbound tunnel conns.
	workerLn := newChanListener()
	defer workerLn.Close()
	workerMux := http.NewServeMux()
	workerMux.HandleFunc("/v1/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer nc-secret" {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "bad worker auth"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":    true,
			"query": r.URL.RawQuery,
		})
	})
	workerMux.HandleFunc("/v1/sandboxes/sbx-1/archive", func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"bytes":  len(raw),
			"prefix": string(raw[:min(len(raw), 8)]),
		})
	})
	workerMux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for i := 0; i < 3; i++ {
			_, _ = fmt.Fprintf(w, "data: chunk-%d\n\n", i)
			if flusher != nil {
				flusher.Flush()
			}
		}
	})
	workerSrv := &http.Server{Handler: workerMux}
	go func() { _ = workerSrv.Serve(workerLn) }()
	defer workerSrv.Shutdown(context.Background())

	// Worker dials two reverse tunnel connections for epoch-1.
	workerLn.ch <- dialWorkerTunnel(t, gw.URL, "gw-secret", "gpu-node-1", "epoch-1")
	workerLn.ch <- dialWorkerTunnel(t, gw.URL, "gw-secret", "gpu-node-1", "epoch-1")

	// Verify /_gatewayd/stats reflects tunnel registration.
	statsReq, _ := http.NewRequest(http.MethodGet, gw.URL+"/_gatewayd/stats", nil)
	statsReq.Header.Set("Authorization", "Bearer gw-secret")
	statsResp, err := http.DefaultClient.Do(statsReq)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	var statsBody map[string]any
	_ = json.NewDecoder(statsResp.Body).Decode(&statsBody)
	_ = statsResp.Body.Close()
	if statsBody["tunnel_nodes"] != float64(1) || statsBody["tunnel_idle_conns"] != float64(2) {
		t.Fatalf("unexpected tunnel stats: %#v", statsBody)
	}

	// 1. Standard GET with query params + matching epoch header.
	req, _ := http.NewRequest(http.MethodGet, tunnelProxy.URL+"/tunnel/gpu-node-1/v1/healthz?foo=bar%20baz", nil)
	req.Header.Set("Authorization", "Bearer nc-secret")
	req.Header.Set(expectedNodeEpochHeader, "epoch-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("tunnel healthz: %v", err)
	}
	var health map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&health)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || health["query"] != "foo=bar%20baz" {
		t.Fatalf("unexpected healthz response: %d %#v", resp.StatusCode, health)
	}

	// 2. Binary upload over the reverse tunnel.
	payload := bytes.Repeat([]byte{0x00, 0x01, 0xff, 'A', 'B', 'C', 'D', 'E'}, 4096)
	putReq, _ := http.NewRequest(http.MethodPut, tunnelProxy.URL+"/tunnel/gpu-node-1/v1/sandboxes/sbx-1/archive", bytes.NewReader(payload))
	putReq.Header.Set("Authorization", "Bearer nc-secret")
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("tunnel binary upload: %v", err)
	}
	var putBody map[string]any
	_ = json.NewDecoder(putResp.Body).Decode(&putBody)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK || putBody["bytes"] != float64(len(payload)) {
		t.Fatalf("unexpected upload response: %d %#v", putResp.StatusCode, putBody)
	}

	// 3. Streaming response over the reverse tunnel.
	streamResp, err := http.Get(tunnelProxy.URL + "/tunnel/gpu-node-1/v1/stream")
	if err != nil {
		t.Fatalf("tunnel stream: %v", err)
	}
	streamBytes, _ := io.ReadAll(streamResp.Body)
	_ = streamResp.Body.Close()
	if streamResp.StatusCode != http.StatusOK || !strings.Contains(string(streamBytes), "data: chunk-2") {
		t.Fatalf("unexpected stream response: %d %q", streamResp.StatusCode, string(streamBytes))
	}

	// 4. Epoch mismatch -> 409 node_epoch_mismatch.
	badEpochReq, _ := http.NewRequest(http.MethodGet, tunnelProxy.URL+"/tunnel/gpu-node-1/v1/healthz", nil)
	badEpochReq.Header.Set(expectedNodeEpochHeader, "epoch-stale")
	badEpochResp, err := http.DefaultClient.Do(badEpochReq)
	if err != nil {
		t.Fatalf("bad epoch request: %v", err)
	}
	var badEpochBody map[string]any
	_ = json.NewDecoder(badEpochResp.Body).Decode(&badEpochBody)
	_ = badEpochResp.Body.Close()
	if badEpochResp.StatusCode != http.StatusConflict || badEpochBody["error_code"] != "node_epoch_mismatch" {
		t.Fatalf("expected 409 node_epoch_mismatch, got %d %#v", badEpochResp.StatusCode, badEpochBody)
	}

	// 5. Worker restarts with epoch-2; old epoch-1 requests now get 409, epoch-2 succeeds.
	workerLn.ch <- dialWorkerTunnel(t, gw.URL, "gw-secret", "gpu-node-1", "epoch-2")
	oldEpochReq, _ := http.NewRequest(http.MethodGet, tunnelProxy.URL+"/tunnel/gpu-node-1/v1/healthz", nil)
	oldEpochReq.Header.Set(expectedNodeEpochHeader, "epoch-1")
	oldEpochResp, err := http.DefaultClient.Do(oldEpochReq)
	if err != nil {
		t.Fatalf("old epoch request: %v", err)
	}
	_ = oldEpochResp.Body.Close()
	if oldEpochResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 after epoch rotation, got %d", oldEpochResp.StatusCode)
	}

	newEpochReq, _ := http.NewRequest(http.MethodGet, tunnelProxy.URL+"/tunnel/gpu-node-1/v1/healthz", nil)
	newEpochReq.Header.Set("Authorization", "Bearer nc-secret")
	newEpochReq.Header.Set(expectedNodeEpochHeader, "epoch-2")
	newEpochResp, err := http.DefaultClient.Do(newEpochReq)
	if err != nil {
		t.Fatalf("new epoch request: %v", err)
	}
	_ = newEpochResp.Body.Close()
	if newEpochResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for epoch-2, got %d", newEpochResp.StatusCode)
	}
}

func TestFrontDoorFastPathThroughWorkerTunnel(t *testing.T) {
	creds := Credentials{
		GatewayToken:     "gw-secret",
		SandboxAPIToken:  "sb-secret",
		NodeControlToken: "nc-secret",
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"source": "upstream"})
	}))
	defer upstream.Close()

	fd, err := NewGatewayFrontDoor(upstream.URL, creds, 30*time.Second, 30*time.Second)
	if err != nil {
		t.Fatalf("NewGatewayFrontDoor: %v", err)
	}
	defer fd.tunnels.Close()
	gw := httptest.NewServer(fd)
	defer gw.Close()
	tunnelProxy := httptest.NewServer(fd.tunnels.ProxyHandler())
	defer tunnelProxy.Close()

	workerLn := newChanListener()
	defer workerLn.Close()
	workerMux := http.NewServeMux()
	workerMux.HandleFunc("/v1/sandboxes/sbx-gpu/files", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer nc-secret" {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
			return
		}
		_, _ = io.WriteString(w, "hello-from-gpu-pod")
	})
	workerSrv := &http.Server{Handler: workerMux}
	go func() { _ = workerSrv.Serve(workerLn) }()
	defer workerSrv.Shutdown(context.Background())

	workerLn.ch <- dialWorkerTunnel(t, gw.URL, "gw-secret", "gpu-pod-1", "ep-1")

	now := time.Now()
	tunneledURL := tunnelProxy.URL + "/tunnel/gpu-pod-1"
	fd.state.UpsertWorker(WorkerEntry{
		JobID:      "job-gpu-1",
		NodeID:     "gpu-pod-1",
		NodeURL:    tunneledURL,
		NodeEpoch:  "ep-1",
		FreshUntil: now.Add(30 * time.Second),
	}, now)
	fd.state.SetSandboxRoute(SandboxRouteEntry{
		SandboxID:  "sbx-gpu",
		NodeID:     "gpu-pod-1",
		JobID:      "job-gpu-1",
		Generation: 1,
		NodeURL:    tunneledURL,
	}, now)

	req, _ := http.NewRequest(http.MethodGet, gw.URL+"/v1/sandboxes/sbx-gpu/files?path=/tmp/out.txt", nil)
	req.Header.Set("Authorization", "Bearer sb-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("fast path file get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "hello-from-gpu-pod" {
		t.Fatalf("expected fast-path tunneled file content, got %d %q", resp.StatusCode, string(body))
	}
	if fd.stats.FastFileGet.Load() != 1 {
		t.Fatalf("expected FastFileGet=1, got %d", fd.stats.FastFileGet.Load())
	}
}
