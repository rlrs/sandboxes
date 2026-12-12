package main

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// startFakeSOCKS5Server implements enough of RFC 1928 (no-auth + CONNECT with
// IPv4/DOMAINNAME) to verify remote DNS resolution for offline HPC compute nodes.
func startFakeSOCKS5Server(t *testing.T, hostMap map[string]string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake socks5: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go handleFakeSOCKS5Conn(c, hostMap)
		}
	}()
	return ln.Addr().String()
}

func handleFakeSOCKS5Conn(client net.Conn, hostMap map[string]string) {
	defer client.Close()
	var verN [2]byte
	if _, err := io.ReadFull(client, verN[:]); err != nil || verN[0] != 5 {
		return
	}
	methods := make([]byte, verN[1])
	if _, err := io.ReadFull(client, methods); err != nil {
		return
	}
	_, _ = client.Write([]byte{5, 0})

	var hdr [4]byte
	if _, err := io.ReadFull(client, hdr[:]); err != nil || hdr[0] != 5 || hdr[1] != 1 {
		return
	}
	var host string
	switch hdr[3] {
	case 1:
		var ip [4]byte
		if _, err := io.ReadFull(client, ip[:]); err != nil {
			return
		}
		host = net.IP(ip[:]).String()
	case 3:
		var l [1]byte
		if _, err := io.ReadFull(client, l[:]); err != nil {
			return
		}
		domain := make([]byte, l[0])
		if _, err := io.ReadFull(client, domain); err != nil {
			return
		}
		host = string(domain)
	default:
		_, _ = client.Write([]byte{5, 8, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	var portBuf [2]byte
	if _, err := io.ReadFull(client, portBuf[:]); err != nil {
		return
	}
	port := binary.BigEndian.Uint16(portBuf[:])

	dialAddr := net.JoinHostPort(host, strconv.Itoa(int(port)))
	if mapped, ok := hostMap[host]; ok {
		dialAddr = mapped
	}
	upstream, err := net.DialTimeout("tcp", dialAddr, 5*time.Second)
	if err != nil {
		_, _ = client.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	defer upstream.Close()
	_, _ = client.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0})

	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(upstream, client); done <- struct{}{} }()
	go func() { _, _ = io.Copy(client, upstream); done <- struct{}{} }()
	<-done
}

func TestParseForwardProxySpec(t *testing.T) {
	cfg, err := ParseForwardProxySpec("jupiter=socks5://127.0.0.1:1080|jpb*,*.jupiter.internal,10.0.0.0/8")
	if err != nil {
		t.Fatalf("ParseForwardProxySpec: %v", err)
	}
	if cfg.Name != "jupiter" || cfg.Scheme != "socks5" || cfg.ProxyAddr != "127.0.0.1:1080" || len(cfg.AllowPatterns) != 3 {
		t.Fatalf("unexpected parsed config: %#v", cfg)
	}
	if _, err := ParseForwardProxySpec("badspec"); err == nil {
		t.Fatal("expected error for missing =")
	}
	if _, err := ParseForwardProxySpec("j=http://127.0.0.1:8080"); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
}

func TestForwardProxySOCKS5RemoteDNSAllowlistAndFastPath(t *testing.T) {
	// Mock offline HPC compute node running podworker --listen (no outbound internet).
	offlineWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer nc-secret" {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
			return
		}
		if expected := r.Header.Get(expectedNodeEpochHeader); expected != "" && expected != "hpc-ep-1" {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error":      "node epoch mismatch",
				"error_code": "node_epoch_mismatch",
			})
			return
		}
		switch r.URL.Path {
		case "/v1/heartbeat":
			writeJSON(w, http.StatusOK, map[string]any{
				"node_id":    "jpb0042",
				"node_epoch": "hpc-ep-1",
			})
		case "/v1/sandboxes/sbx-hpc/files":
			_, _ = io.WriteString(w, "from-offline-jupiter-node")
		default:
			http.NotFound(w, r)
		}
	}))
	defer offlineWorker.Close()

	// Map an unresolvable HPC hostname strictly inside the SOCKS5 proxy.
	socksAddr := startFakeSOCKS5Server(t, map[string]string{
		"jpb0042.jupiter.internal": offlineWorker.Listener.Addr().String(),
	})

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
	defer fd.forwards.Close()

	siteCfg, err := ParseForwardProxySpec("jupiter=socks5://" + socksAddr + "|*.jupiter.internal,10.0.0.0/8")
	if err != nil {
		t.Fatalf("ParseForwardProxySpec: %v", err)
	}
	if err := fd.forwards.AddSite(siteCfg); err != nil {
		t.Fatalf("AddSite: %v", err)
	}

	gw := httptest.NewServer(fd)
	defer gw.Close()
	internalProxy := httptest.NewServer(NewInternalProxyHandler(fd.tunnels, fd.forwards))
	defer internalProxy.Close()

	// 1. Pull-heartbeat over SOCKS5 using remote DNS hostname.
	hbURL := internalProxy.URL + "/forward/jupiter/jpb0042.jupiter.internal:8090/v1/heartbeat"
	req, _ := http.NewRequest(http.MethodGet, hbURL, nil)
	req.Header.Set("Authorization", "Bearer nc-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("forward heartbeat: %v", err)
	}
	var hb map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&hb)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || hb["node_id"] != "jpb0042" {
		t.Fatalf("unexpected forward heartbeat: %d %#v", resp.StatusCode, hb)
	}

	// 2. Host allowlist blocks non-matching targets with 403.
	blockedReq, _ := http.NewRequest(http.MethodGet, internalProxy.URL+"/forward/jupiter/evil.example.com:80/v1/heartbeat", nil)
	blockedResp, err := http.DefaultClient.Do(blockedReq)
	if err != nil {
		t.Fatalf("blocked request: %v", err)
	}
	_ = blockedResp.Body.Close()
	if blockedResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed host, got %d", blockedResp.StatusCode)
	}

	// 3. Epoch mismatch passes through to podworker and returns 409.
	staleReq, _ := http.NewRequest(http.MethodGet, hbURL, nil)
	staleReq.Header.Set("Authorization", "Bearer nc-secret")
	staleReq.Header.Set(expectedNodeEpochHeader, "wrong-epoch")
	staleResp, err := http.DefaultClient.Do(staleReq)
	if err != nil {
		t.Fatalf("stale epoch request: %v", err)
	}
	_ = staleResp.Body.Close()
	if staleResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on epoch mismatch, got %d", staleResp.StatusCode)
	}

	// 4. Full GatewayFrontDoor fast-path file GET routes cleanly through /forward/jupiter/...
	now := time.Now()
	forwardNodeURL := internalProxy.URL + "/forward/jupiter/jpb0042.jupiter.internal:8090"
	fd.state.UpsertWorker(WorkerEntry{
		JobID:      "slurm-12345",
		NodeID:     "jpb0042",
		NodeURL:    forwardNodeURL,
		NodeEpoch:  "hpc-ep-1",
		FreshUntil: now.Add(30 * time.Second),
	}, now)
	fd.state.SetSandboxRoute(SandboxRouteEntry{
		SandboxID:  "sbx-hpc",
		NodeID:     "jpb0042",
		JobID:      "slurm-12345",
		Generation: 1,
		NodeURL:    forwardNodeURL,
	}, now)

	fastReq, _ := http.NewRequest(http.MethodGet, gw.URL+"/v1/sandboxes/sbx-hpc/files?path=/workspace/a.txt", nil)
	fastReq.Header.Set("Authorization", "Bearer sb-secret")
	fastResp, err := http.DefaultClient.Do(fastReq)
	if err != nil {
		t.Fatalf("fast-path file get: %v", err)
	}
	body, _ := io.ReadAll(fastResp.Body)
	_ = fastResp.Body.Close()
	if fastResp.StatusCode != http.StatusOK || string(body) != "from-offline-jupiter-node" {
		t.Fatalf("unexpected fast-path body: %d %q", fastResp.StatusCode, string(body))
	}
	if fd.stats.FastFileGet.Load() != 1 {
		t.Fatalf("expected FastFileGet=1, got %d", fd.stats.FastFileGet.Load())
	}

	// 5. /_gatewayd/stats reports forward_sites=1.
	stReq, _ := http.NewRequest(http.MethodGet, gw.URL+"/_gatewayd/stats", nil)
	stReq.Header.Set("Authorization", "Bearer gw-secret")
	stResp, err := http.DefaultClient.Do(stReq)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	var stBody map[string]any
	_ = json.NewDecoder(stResp.Body).Decode(&stBody)
	_ = stResp.Body.Close()
	if stBody["forward_sites"] != float64(1) {
		t.Fatalf("expected forward_sites=1, got %#v", stBody)
	}
	_ = strings.TrimSpace("")
}
