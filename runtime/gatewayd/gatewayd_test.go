package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testCreds() Credentials {
	return Credentials{
		GatewayToken:     "gw-secret-test",
		SandboxAPIToken:  "sdk-secret-test",
		NodeControlToken: "node-secret-test",
	}
}

func TestExecSessionRoutesPythonParity(t *testing.T) {
	signer, err := NewExecSessionRoutes("gw-secret-test")
	if err != nil {
		t.Fatal(err)
	}
	route := SignedExecRoute{
		SandboxID:         "sb-alpha",
		SandboxGeneration: 3,
		NodeID:            "node-1",
		JobID:             "job-42",
		IssuedAt:          1700000000,
	}
	got, err := signer.Prefix(route)
	if err != nil {
		t.Fatal(err)
	}
	// Exact output pinned from sandboxes.exec_session_routes.ExecSessionRoutes.
	want := "xr1.WyJzYi1hbHBoYSIsMywibm9kZS0xIiwiam9iLTQyIiwxNzAwMDAwMDAwXQ.DMfyeJb1JfplwiF_Ck6GAg"
	if got != want {
		t.Fatalf("prefix mismatch:\n got: %s\nwant: %s", got, want)
	}

	sessionID := got + ".0123456789abcdef0123456789abcdef"
	decoded, ok := signer.Decode(sessionID)
	if !ok {
		t.Fatalf("expected valid session decode for %s", sessionID)
	}
	if decoded != route {
		t.Fatalf("decoded mismatch: got %+v want %+v", decoded, route)
	}

	// Tampered MAC must fail.
	tampered := got[:len(got)-1] + "Z.0123456789abcdef0123456789abcdef"
	if _, ok := signer.Decode(tampered); ok {
		t.Fatalf("expected tampered session to fail decode")
	}
}

func TestFastPathExecSessionAndCredentialStripping(t *testing.T) {
	var upstreamHits atomic.Int64
	var workerHits atomic.Int64
	var seenAuth string

	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerHits.Add(1)
		seenAuth = r.Header.Get("Authorization")
		if r.Header.Get("X-UCloud-Sandbox-Token") != "" {
			t.Errorf("client sandbox token leaked to worker")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"events":[{"sequence":1,"kind":"exit","exit_code":0}]}`))
	}))
	defer worker.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		if r.URL.Path == "/v1/nodes" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nodes": []map[string]any{{
					"job_id":      "job-1",
					"node_id":     "node-1",
					"node_url":    worker.URL,
					"node_epoch":  "epoch-a",
					"received_at": time.Now().UTC().Format(time.RFC3339Nano),
				}},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"from-upstream"}`))
	}))
	defer upstream.Close()

	fd, err := NewGatewayFrontDoor(upstream.URL, testCreds(), 45*time.Second, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := fd.SeedWorkers(context.Background()); err != nil {
		t.Fatal(err)
	}
	upstreamHits.Store(0)

	gw := httptest.NewServer(fd)
	defer gw.Close()

	prefix, err := fd.execSigner.Prefix(SignedExecRoute{
		SandboxID: "sb-1", SandboxGeneration: 1, NodeID: "node-1", JobID: "job-1", IssuedAt: time.Now().Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := prefix + ".aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	req, _ := http.NewRequest(http.MethodGet, gw.URL+"/v1/exec/"+sessionID+"/events?after=0&wait_seconds=1", nil)
	req.Header.Set("Authorization", "Bearer sdk-secret-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if workerHits.Load() != 1 || upstreamHits.Load() != 0 {
		t.Fatalf("expected direct worker hit (worker=%d upstream=%d)", workerHits.Load(), upstreamHits.Load())
	}
	if seenAuth != "Bearer node-secret-test" {
		t.Fatalf("expected node-control auth, got %q", seenAuth)
	}

	// Unknown job_id falls back cleanly to upstream Python.
	unknownPrefix, _ := fd.execSigner.Prefix(SignedExecRoute{
		SandboxID: "sb-1", SandboxGeneration: 1, NodeID: "node-9", JobID: "job-missing", IssuedAt: time.Now().Unix(),
	})
	req2, _ := http.NewRequest(http.MethodGet, gw.URL+"/v1/exec/"+unknownPrefix+".bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/events", nil)
	req2.Header.Set("Authorization", "Bearer sdk-secret-test")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound || upstreamHits.Load() != 1 {
		t.Fatalf("expected fallback to upstream (status=%d upstream=%d)", resp2.StatusCode, upstreamHits.Load())
	}
}

func TestRouteCacheLifecycleEvictionAndFallback(t *testing.T) {
	var upstreamHits atomic.Int64
	var workerExecHits atomic.Int64
	var workerUploadBytes atomic.Int64
	var workerGenHeader string
	var workerReturnsParked atomic.Bool

	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if workerReturnsParked.Load() {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"direct sandbox is in state parked"}`))
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/exec"):
			workerExecHits.Add(1)
			if r.Header.Get(execSessionPrefixHeader) == "" {
				t.Errorf("missing %s on fast exec start", execSessionPrefixHeader)
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"session":{"id":"ok"}}`))
		case strings.HasSuffix(r.URL.Path, "/files") && r.Method == http.MethodPut:
			workerGenHeader = r.Header.Get(sandboxGenerationHeader)
			n, _ := io.Copy(io.Discard, r.Body)
			workerUploadBytes.Add(n)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case strings.Contains(r.URL.Path, "/jobs/"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"job":{"state":"running"}}`))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer worker.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/nodes/heartbeat":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			if r.Header.Get(frontDoorHeader) != "1" {
				t.Errorf("expected %s header on upstream request", frontDoorHeader)
			}
			w.Header().Set(routeHintHeader, fmt.Sprintf("sb-1|node-1|job-1|2|%s", worker.URL))
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"sandbox":{"id":"sb-1","state":"running"}}`))
		case strings.HasSuffix(r.URL.Path, "/park"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"sandbox":{"id":"sb-1","state":"parked"}}`))
		case strings.Contains(r.URL.Path, "/jobs/"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"job":{"state":"exited","from":"python-cache"}}`))
		case strings.HasSuffix(r.URL.Path, "/exec"):
			// Python woke the sandbox and returned 201!
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"session":{"id":"woken-by-python"}}`))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer upstream.Close()

	fd, err := NewGatewayFrontDoor(upstream.URL, testCreds(), 45*time.Second, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	gw := httptest.NewServer(fd)
	defer gw.Close()

	// 1. Worker posts heartbeat through gatewayd -> populates fresh worker table.
	hbBody := fmt.Sprintf(`{"job_id":"job-1","node_id":"node-1","node_url":%q,"node_epoch":"ep1"}`, worker.URL)
	hbReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/nodes/heartbeat", strings.NewReader(hbBody))
	hbResp, err := http.DefaultClient.Do(hbReq)
	if err != nil || hbResp.StatusCode != 200 {
		t.Fatalf("heartbeat failed: %v", err)
	}
	hbResp.Body.Close()

	// 2. Create sandbox via upstream -> caches route, strips internal route hint header!
	createReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/sandboxes", strings.NewReader(`{"id":"sb-1"}`))
	createReq.Header.Set("Authorization", "Bearer sdk-secret-test")
	createResp, err := http.DefaultClient.Do(createReq)
	if err != nil || createResp.StatusCode != 201 {
		t.Fatalf("create failed: %v", err)
	}
	if createResp.Header.Get(routeHintHeader) != "" {
		t.Fatalf("internal %s header leaked to client!", routeHintHeader)
	}
	createResp.Body.Close()

	upstreamBefore := upstreamHits.Load()

	// 3. Exec start hits worker directly (0 upstream hits)!
	execReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/sandboxes/sb-1/exec", strings.NewReader(`{"command":["true"]}`))
	execReq.Header.Set("Authorization", "Bearer sdk-secret-test")
	execResp, err := http.DefaultClient.Do(execReq)
	if err != nil || execResp.StatusCode != 201 {
		t.Fatalf("fast exec start failed: %v status=%d", err, execResp.StatusCode)
	}
	execResp.Body.Close()
	if workerExecHits.Load() != 1 || upstreamHits.Load() != upstreamBefore {
		t.Fatalf("exec start did not use fast path (worker=%d upstreamDelta=%d)", workerExecHits.Load(), upstreamHits.Load()-upstreamBefore)
	}

	// 4. Streaming file PUT hits worker directly with X-UCloud-Sandbox-Generation: 2!
	payload := bytes.Repeat([]byte("A"), 256*1024)
	putReq, _ := http.NewRequest(http.MethodPut, gw.URL+"/v1/sandboxes/sb-1/files?path=/tmp/big", bytes.NewReader(payload))
	putReq.Header.Set("Authorization", "Bearer sdk-secret-test")
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil || putResp.StatusCode != 200 {
		t.Fatalf("fast upload failed: %v", err)
	}
	putResp.Body.Close()
	if workerUploadBytes.Load() != int64(len(payload)) || workerGenHeader != "2" || upstreamHits.Load() != upstreamBefore {
		t.Fatalf("upload mismatch bytes=%d gen=%q upstreamDelta=%d", workerUploadBytes.Load(), workerGenHeader, upstreamHits.Load()-upstreamBefore)
	}

	// 5. If worker rejects with 409 (sandbox parked externally), exec start seamlessly replays via upstream Python!
	workerReturnsParked.Store(true)
	execReq2, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/sandboxes/sb-1/exec", strings.NewReader(`{"command":["echo","hi"]}`))
	execReq2.Header.Set("Authorization", "Bearer sdk-secret-test")
	execResp2, err := http.DefaultClient.Do(execReq2)
	if err != nil || execResp2.StatusCode != 201 {
		t.Fatalf("fallback exec start failed: %v", err)
	}
	body2, _ := io.ReadAll(execResp2.Body)
	execResp2.Body.Close()
	if !strings.Contains(string(body2), "woken-by-python") {
		t.Fatalf("expected python wake fallback, got %s", body2)
	}

	// 6. Explicit park evicts route BEFORE forwarding so subsequent job read goes straight to Python cache!
	fd.state.SetSandboxRoute(SandboxRouteEntry{
		SandboxID: "sb-1", NodeID: "node-1", JobID: "job-1", Generation: 2, NodeURL: worker.URL,
	}, time.Now())
	workerReturnsParked.Store(false)
	parkReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/sandboxes/sb-1/park", strings.NewReader(`{"operation_id":"p1"}`))
	parkReq.Header.Set("Authorization", "Bearer gw-secret-test")
	parkResp, err := http.DefaultClient.Do(parkReq)
	if err != nil || parkResp.StatusCode != 200 {
		t.Fatalf("park failed: %v", err)
	}
	parkResp.Body.Close()

	jobReq, _ := http.NewRequest(http.MethodGet, gw.URL+"/v1/sandboxes/sb-1/jobs/j1", nil)
	jobReq.Header.Set("Authorization", "Bearer sdk-secret-test")
	jobResp, err := http.DefaultClient.Do(jobReq)
	if err != nil || jobResp.StatusCode != 200 {
		t.Fatalf("parked job read failed: %v", err)
	}
	jobBody, _ := io.ReadAll(jobResp.Body)
	jobResp.Body.Close()
	if !strings.Contains(string(jobBody), "python-cache") {
		t.Fatalf("expected parked job read to bypass evicted route and hit python cache, got %s", jobBody)
	}

	// 7. Worker reboot (new node_epoch) evicts all cached routes for that job_id!
	fd.state.SetSandboxRoute(SandboxRouteEntry{
		SandboxID: "sb-1", NodeID: "node-1", JobID: "job-1", Generation: 2, NodeURL: worker.URL,
	}, time.Now())
	fd.state.UpsertWorker(WorkerEntry{
		JobID: "job-1", NodeID: "node-1", NodeURL: worker.URL, NodeEpoch: "ep2",
	}, time.Now())
	if _, _, ok := fd.state.LookupSandbox("sb-1", time.Now()); ok {
		t.Fatalf("expected worker reboot to evict cached sandbox routes")
	}
}

func TestHighConcurrency1500FastPathPolls(t *testing.T) {
	var upstreamHits atomic.Int64
	var workerHits atomic.Int64

	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"events":[]}`))
	}))
	defer worker.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer upstream.Close()

	fd, err := NewGatewayFrontDoor(upstream.URL, testCreds(), 45*time.Second, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	fd.state.UpsertWorker(WorkerEntry{
		JobID: "job-1", NodeID: "node-1", NodeURL: worker.URL, NodeEpoch: "ep1",
	}, now)
	for i := 0; i < 1500; i++ {
		fd.state.SetSandboxRoute(SandboxRouteEntry{
			SandboxID: fmt.Sprintf("sb-%d", i), NodeID: "node-1", JobID: "job-1", Generation: 1, NodeURL: worker.URL,
		}, now)
	}

	gw := httptest.NewServer(fd)
	defer gw.Close()

	prefix, _ := fd.execSigner.Prefix(SignedExecRoute{
		SandboxID: "sb-0", SandboxGeneration: 1, NodeID: "node-1", JobID: "job-1", IssuedAt: now.Unix(),
	})
	sessionID := prefix + ".0123456789abcdef0123456789abcdef"

	client := &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 256},
		Timeout:   15 * time.Second,
	}

	const total = 1500
	var wg sync.WaitGroup
	var failed atomic.Int64
	sem := make(chan struct{}, 200)
	for i := 0; i < total; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			var target string
			if idx%2 == 0 {
				target = gw.URL + "/v1/exec/" + sessionID + "/events?after=0"
			} else {
				target = fmt.Sprintf("%s/v1/sandboxes/sb-%d/jobs/j1", gw.URL, idx)
			}
			req, _ := http.NewRequest(http.MethodGet, target, nil)
			req.Header.Set("Authorization", "Bearer sdk-secret-test")
			resp, err := client.Do(req)
			if err != nil {
				failed.Add(1)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				failed.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if failed.Load() != 0 {
		t.Fatalf("%d of %d concurrent requests failed", failed.Load(), total)
	}
	if workerHits.Load() != total || upstreamHits.Load() != 0 {
		t.Fatalf("expected all %d requests on fast path (worker=%d upstream=%d)", total, workerHits.Load(), upstreamHits.Load())
	}
}

func TestBatchDeleteEvictsOnlyGroupPrefix(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	fd, err := NewGatewayFrontDoor(upstream.URL, testCreds(), 45*time.Second, 300*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	fd.state.UpsertWorker(WorkerEntry{
		JobID: "job-1", NodeID: "node-1", NodeURL: "http://10.0.0.1:8090", NodeEpoch: "ep1",
	}, now)
	for _, id := range []string{"vf-abc-0000", "vf-abc-0001", "vf-other-0000", "single-1"} {
		fd.state.SetSandboxRoute(SandboxRouteEntry{
			SandboxID: id, NodeID: "node-1", JobID: "job-1", Generation: 1, NodeURL: "http://10.0.0.1:8090",
		}, now)
	}

	gw := httptest.NewServer(fd)
	defer gw.Close()

	req, _ := http.NewRequest(http.MethodDelete, gw.URL+"/v1/sandboxes:batch/vf-abc", nil)
	req.Header.Set("Authorization", "Bearer sdk-secret-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("batch delete failed: %v", err)
	}
	resp.Body.Close()

	if _, _, ok := fd.state.LookupSandbox("vf-abc-0000", time.Now()); ok {
		t.Fatalf("expected vf-abc-0000 to be evicted")
	}
	if _, _, ok := fd.state.LookupSandbox("vf-abc-0001", time.Now()); ok {
		t.Fatalf("expected vf-abc-0001 to be evicted")
	}
	if _, _, ok := fd.state.LookupSandbox("vf-other-0000", time.Now()); !ok {
		t.Fatalf("expected unrelated group member vf-other-0000 to stay cached")
	}
	if _, _, ok := fd.state.LookupSandbox("single-1", time.Now()); !ok {
		t.Fatalf("expected unrelated sandbox single-1 to stay cached")
	}
}
