package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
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

func newTestWorkerServer(t *testing.T, terminateAfterSandbox bool) (*WorkerServer, *httptest.Server) {
	t.Helper()
	exec := NewLocalDirExecutor(t.TempDir(), GpuInfo{
		Model:  "nvidia-b200-mig-1g",
		Count:  1,
		VramMB: 20992,
	})
	if err := exec.Prepare(context.Background()); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	srv := NewWorkerServer(WorkerConfig{
		NodeID:                "ucloud-gpu-1",
		JobID:                 "job-gpu-1",
		PoolName:              "ucloud-b200-mig",
		NodeURL:               "http://127.0.0.1:18091/tunnel/ucloud-gpu-1",
		NodeControlToken:      "nc-secret",
		NodeEpoch:             "ep-test-1",
		GPU:                   GpuInfo{Model: "nvidia-b200-mig-1g", Count: 1, VramMB: 20992},
		TotalVCPU:             6,
		TotalMemoryMB:         36864,
		TotalDiskMB:           262144,
		MaxSandboxes:          1,
		TerminateAfterSandbox: terminateAfterSandbox,
	}, exec)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return srv, ts
}

func doAuthed(t *testing.T, method, url string, body io.Reader, contentType string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer nc-secret")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, url, err)
	}
	return resp
}

func TestParseNvidiaSMIL(t *testing.T) {
	migOut := "GPU 0: NVIDIA B200 (UUID: GPU-1111)\n  MIG 1g.23gb     Device  0: (UUID: MIG-2222)\n"
	info, ok := parseNvidiaSMIL(migOut)
	if !ok || info.Model != "nvidia-b200-mig-1g" || info.Count != 1 || info.VramMB != 23552 {
		t.Fatalf("unexpected MIG parse: ok=%v info=%#v", ok, info)
	}
	fullOut := "GPU 0: NVIDIA B200 (UUID: GPU-1)\nGPU 1: NVIDIA B200 (UUID: GPU-2)\n"
	fullInfo, ok := parseNvidiaSMIL(fullOut)
	if !ok || fullInfo.Model != "nvidia-b200" || fullInfo.Count != 2 {
		t.Fatalf("unexpected full GPU parse: ok=%v info=%#v", ok, fullInfo)
	}
	if err := checkNvidiaSMILOutput(migOut); err != nil {
		t.Fatalf("expected MIG health check to pass, got %v", err)
	}
	if err := checkNvidiaSMILOutput(fullOut); err != nil {
		t.Fatalf("expected full GPU health check to pass, got %v", err)
	}
	if err := checkNvidiaSMILOutput("No devices were found\n"); err == nil {
		t.Fatal("expected empty nvidia-smi -L output to fail health check")
	}
}

func TestSpecAllowsEgress(t *testing.T) {
	cases := []struct {
		name string
		spec map[string]any
		want bool
	}{
		{"default", map[string]any{}, true},
		{"network_policy_direct", map[string]any{"network_policy": map[string]any{"egress": "direct"}}, true},
		{"network_policy_relay", map[string]any{"network_policy": map[string]any{"egress": "relay"}}, false},
		{"legacy_network_mode_direct", map[string]any{"network_mode": "direct"}, true},
		{"legacy_network_mode_none", map[string]any{"network_mode": "none"}, false},
		{"policy_overrides_mode", map[string]any{"network_policy": map[string]any{"egress": "direct"}, "network_mode": "none"}, true},
	}
	for _, tc := range cases {
		if got := specAllowsEgress(tc.spec); got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestWorkerHeartbeatCapabilitiesAndLabels(t *testing.T) {
	_, ts := newTestWorkerServer(t, true)
	resp := doAuthed(t, http.MethodGet, ts.URL+"/v1/heartbeat", nil, "")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	var hb map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&hb); err != nil {
		t.Fatalf("decode heartbeat: %v", err)
	}
	if hb["node_id"] != "ucloud-gpu-1" || hb["node_epoch"] != "ep-test-1" {
		t.Fatalf("unexpected identity: %#v", hb)
	}
	labels, _ := hb["labels"].(map[string]any)
	if labels["ucloud-sandboxes/gpu-model"] != "nvidia-b200-mig-1g" ||
		labels["ucloud-sandboxes/gpu-count"] != "1" ||
		labels["ucloud-sandboxes/gpu-vram-mb"] != "20992" ||
		labels["ucloud-sandboxes/pool"] != "ucloud-b200-mig" {
		t.Fatalf("unexpected labels: %#v", labels)
	}
	caps := make(map[string]bool)
	for _, c := range hb["capabilities"].([]any) {
		caps[c.(string)] = true
	}
	for _, want := range []string{
		"sandbox",
		"gpu-v1",
		"gpu-only-v1",
		"gpu-model:nvidia-b200-mig-1g",
		"container-pod-v1",
		"dedicated-resources-v1",
		"single-use-node-v1",
	} {
		if !caps[want] {
			t.Fatalf("missing capability %q in %#v", want, caps)
		}
	}
}

func TestWorkerSandboxLifecycleExecFilesArchiveAndSingleUseExit(t *testing.T) {
	worker, ts := newTestWorkerServer(t, true)

	// 1. Create sandbox with _ucloud_operation metadata.
	createPayload := map[string]any{
		"id":        "sbx-gpu-1",
		"image":     "pytorch:latest",
		"cpus":      4,
		"memory_mb": 16384,
		"disk_mb":   20480,
		"gpu":       map[string]any{"model": "nvidia-b200-mig-1g", "count": 1},
		"_ucloud_operation": map[string]any{
			"operation_id": "op-1",
			"generation":   1,
			"kind":         "create",
			"spec_hash":    strings.Repeat("a", 64),
		},
	}
	rawCreate, _ := json.Marshal(createPayload)
	resp := doAuthed(t, http.MethodPost, ts.URL+"/v1/sandboxes", bytes.NewReader(rawCreate), "application/json")
	var createRes map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&createRes)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 create, got %d %#v", resp.StatusCode, createRes)
	}
	sbxRec := createRes["sandbox"].(map[string]any)
	if sbxRec["id"] != "sbx-gpu-1" || sbxRec["node_epoch"] != "ep-test-1" || sbxRec["state"] != "running" {
		t.Fatalf("unexpected sandbox record: %#v", sbxRec)
	}

	// Idempotent replay with same operation succeeds; second distinct sandbox gets 503 (max_sandboxes=1).
	replayResp := doAuthed(t, http.MethodPost, ts.URL+"/v1/sandboxes", bytes.NewReader(rawCreate), "application/json")
	_ = replayResp.Body.Close()
	if replayResp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 on idempotent replay, got %d", replayResp.StatusCode)
	}
	secondPayload, _ := json.Marshal(map[string]any{"id": "sbx-gpu-2", "image": "pytorch:latest"})
	secondResp := doAuthed(t, http.MethodPost, ts.URL+"/v1/sandboxes", bytes.NewReader(secondPayload), "application/json")
	_ = secondResp.Body.Close()
	if secondResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when full, got %d", secondResp.StatusCode)
	}

	// 2. Write & read file, and verify path traversal rejection.
	putResp := doAuthed(t, http.MethodPut, ts.URL+"/v1/sandboxes/sbx-gpu-1/files?path=/workspace/hello.txt", strings.NewReader("gpu-data"), "application/octet-stream")
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 file put, got %d", putResp.StatusCode)
	}
	getResp := doAuthed(t, http.MethodGet, ts.URL+"/v1/sandboxes/sbx-gpu-1/files?path=/workspace/hello.txt", nil, "")
	gotBytes, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || string(gotBytes) != "gpu-data" {
		t.Fatalf("unexpected file get: %d %q", getResp.StatusCode, string(gotBytes))
	}

	// 3. Archive PUT (tar.gz) + zip-slip rejection.
	var goodTar bytes.Buffer
	gz := gzip.NewWriter(&goodTar)
	tw := tar.NewWriter(gz)
	content := []byte("from-archive")
	_ = tw.WriteHeader(&tar.Header{Name: "sub/train.py", Mode: 0o644, Size: int64(len(content))})
	_, _ = tw.Write(content)
	_ = tw.Close()
	_ = gz.Close()

	archResp := doAuthed(t, http.MethodPut, ts.URL+"/v1/sandboxes/sbx-gpu-1/archive?path=/workspace", bytes.NewReader(goodTar.Bytes()), "application/gzip")
	_ = archResp.Body.Close()
	if archResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 archive put, got %d", archResp.StatusCode)
	}
	archFileResp := doAuthed(t, http.MethodGet, ts.URL+"/v1/sandboxes/sbx-gpu-1/files?path=/workspace/sub/train.py", nil, "")
	archFileBytes, _ := io.ReadAll(archFileResp.Body)
	_ = archFileResp.Body.Close()
	if string(archFileBytes) != "from-archive" {
		t.Fatalf("unexpected extracted archive file: %q", string(archFileBytes))
	}

	var evilTar bytes.Buffer
	etw := tar.NewWriter(&evilTar)
	_ = etw.WriteHeader(&tar.Header{Name: "../../escape.txt", Mode: 0o644, Size: 3})
	_, _ = etw.Write([]byte("bad"))
	_ = etw.Close()
	evilResp := doAuthed(t, http.MethodPut, ts.URL+"/v1/sandboxes/sbx-gpu-1/archive", bytes.NewReader(evilTar.Bytes()), "application/x-tar")
	_ = evilResp.Body.Close()
	if evilResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on zip-slip archive, got %d", evilResp.StatusCode)
	}

	// 4. Interactive exec with raw binary octet-stream stdin + session prefix header.
	execBody, _ := json.Marshal(map[string]any{
		"command": []string{"/bin/cat"},
		"wait_ms": 50,
	})
	execReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/sandboxes/sbx-gpu-1/exec", bytes.NewReader(execBody))
	execReq.Header.Set("Authorization", "Bearer nc-secret")
	execReq.Header.Set("Content-Type", "application/json")
	execReq.Header.Set(execSessionPrefixHeader, "xr1.testprefix.mac123")
	execResp, err := http.DefaultClient.Do(execReq)
	if err != nil {
		t.Fatalf("start exec: %v", err)
	}
	var execStart map[string]any
	_ = json.NewDecoder(execResp.Body).Decode(&execStart)
	_ = execResp.Body.Close()
	if execResp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 exec start, got %d %#v", execResp.StatusCode, execStart)
	}
	sid := execStart["session_id"].(string)
	if !strings.HasPrefix(sid, "xr1.testprefix.mac123.") {
		t.Fatalf("expected prefixed session id, got %q", sid)
	}

	// Send raw non-UTF-8 binary stdin via application/octet-stream + eof=true.
	rawBin := []byte{0xff, 0x00, 'G', 'P', 'U'}
	stdinResp := doAuthed(t, http.MethodPost, ts.URL+"/v1/exec/"+sid+"/stdin?eof=true", bytes.NewReader(rawBin), "application/octet-stream")
	_ = stdinResp.Body.Close()
	if stdinResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 raw stdin, got %d", stdinResp.StatusCode)
	}

	foundBin := false
	afterSeq := int64(0)
	status := "running"
	pollDeadline := time.Now().Add(3 * time.Second)
	for status == "running" && time.Now().Before(pollDeadline) {
		evResp := doAuthed(t, http.MethodGet, ts.URL+"/v1/exec/"+sid+"/events?after="+strconv.FormatInt(afterSeq, 10)+"&wait_ms=2000", nil, "")
		var evBody map[string]any
		_ = json.NewDecoder(evResp.Body).Decode(&evBody)
		_ = evResp.Body.Close()
		status, _ = evBody["status"].(string)
		for _, rawEv := range evBody["events"].([]any) {
			ev := rawEv.(map[string]any)
			if seq, ok := ev["sequence"].(float64); ok && int64(seq) > afterSeq {
				afterSeq = int64(seq)
			}
			if ev["stream"] == "stdout" {
				b64, _ := ev["data_base64"].(string)
				decoded, _ := base64.StdEncoding.DecodeString(b64)
				if bytes.Equal(decoded, rawBin) {
					foundBin = true
				}
			}
		}
	}
	if status != "exited" {
		t.Fatalf("expected exited status, got %q", status)
	}
	if !foundBin {
		t.Fatalf("expected raw binary data_base64 echo in events")
	}

	// 5. Async job start + logs.
	jobBody, _ := json.Marshal(map[string]any{
		"command": []string{"/bin/sh", "-c", "echo job-stdout && echo job-stderr >&2"},
	})
	jobResp := doAuthed(t, http.MethodPost, ts.URL+"/v1/sandboxes/sbx-gpu-1/jobs", bytes.NewReader(jobBody), "application/json")
	var jobCreate map[string]any
	_ = json.NewDecoder(jobResp.Body).Decode(&jobCreate)
	_ = jobResp.Body.Close()
	jid := jobCreate["job"].(map[string]any)["job_id"].(string)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		stResp := doAuthed(t, http.MethodGet, ts.URL+"/v1/sandboxes/sbx-gpu-1/jobs/"+jid, nil, "")
		var st map[string]any
		_ = json.NewDecoder(stResp.Body).Decode(&st)
		_ = stResp.Body.Close()
		if st["job"].(map[string]any)["status"] == "succeeded" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	logResp := doAuthed(t, http.MethodGet, ts.URL+"/v1/sandboxes/sbx-gpu-1/jobs/"+jid+"/logs/stdout", nil, "")
	logBytes, _ := io.ReadAll(logResp.Body)
	_ = logResp.Body.Close()
	if strings.TrimSpace(string(logBytes)) != "job-stdout" {
		t.Fatalf("unexpected job stdout: %q", string(logBytes))
	}

	// 6. Delete sandbox triggers single-use pod clean exit signal.
	delResp := doAuthed(t, http.MethodDelete, ts.URL+"/v1/sandboxes/sbx-gpu-1", nil, "")
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 delete, got %d", delResp.StatusCode)
	}
	select {
	case <-worker.SingleUseDone():
	case <-time.After(2 * time.Second):
		t.Fatal("expected SingleUseDone channel to close after single-use sandbox delete")
	}
}

func TestTunnelDialerConnectsAndServesRequests(t *testing.T) {
	connCh := make(chan net.Conn, 4)
	mockGW := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != workerTunnelPath || r.Header.Get("Authorization") != "Bearer gw-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		hj := w.(http.Hijacker)
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: ucloud-worker-tunnel-v1\r\nConnection: Upgrade\r\n\r\n")
		connCh <- &bufferedConn{Conn: conn, r: brw.Reader}
	}))
	defer mockGW.Close()

	exec := NewLocalDirExecutor(t.TempDir(), GpuInfo{Model: "nvidia-b200", Count: 1, VramMB: 192000})
	_ = exec.Prepare(context.Background())
	worker := NewWorkerServer(WorkerConfig{
		NodeID:           "gpu-tun-1",
		JobID:            "job-tun-1",
		NodeControlToken: "nc-tok",
		NodeEpoch:        "ep-tun-1",
		GPU:              GpuInfo{Model: "nvidia-b200", Count: 1, VramMB: 192000},
	}, exec)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialer := NewTunnelDialer(mockGW.URL, "gw-tok", "gpu-tun-1", "ep-tun-1", 1)
	go dialer.Run(ctx)
	srv := &http.Server{Handler: worker}
	go func() { _ = srv.Serve(dialer.Listener()) }()
	defer srv.Shutdown(context.Background())

	var accepted net.Conn
	select {
	case accepted = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for worker tunnel dial")
	}
	defer accepted.Close()

	// Send an HTTP/1.1 request straight down the hijacked reverse tunnel conn!
	_, _ = io.WriteString(accepted, "GET /healthz HTTP/1.1\r\nHost: tunnel.internal\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(accepted), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read tunneled response: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 over reverse tunnel, got %d", resp.StatusCode)
	}
}

func TestGpuJobsWorkerEndToEnd(t *testing.T) {
	// Prepare an input tar.gz containing train.sh.
	var inputArchive bytes.Buffer
	gz := gzip.NewWriter(&inputArchive)
	tw := tar.NewWriter(gz)
	script := []byte("echo running-on-gpu && echo result-42 > out.txt\n")
	_ = tw.WriteHeader(&tar.Header{Name: "train.sh", Mode: 0o644, Size: int64(len(script))})
	_, _ = tw.Write(script)
	_ = tw.Close()
	_ = gz.Close()

	var (
		uploadedOutput []byte
		committedBody  map[string]any
		streamedStdout strings.Builder
	)

	var gw *httptest.Server
	gw = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/artifacts/input.tar.gz":
			w.Header().Set("Content-Type", "application/gzip")
			_, _ = w.Write(inputArchive.Bytes())
		case r.Method == http.MethodPut && r.URL.Path == "/artifacts/output.tar.gz":
			uploadedOutput, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/gpu-jobs/gj-1/events":
			var ev map[string]any
			_ = json.NewDecoder(r.Body).Decode(&ev)
			if ev["stream"] == "stdout" {
				streamedStdout.WriteString(ev["data"].(string))
			}
			writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/gpu-jobs/gj-1/heartbeat":
			writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/gpu-jobs/gj-1/commit":
			_ = json.NewDecoder(r.Body).Decode(&committedBody)
			writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer gw.Close()

	stateDir := t.TempDir()
	exec := NewLocalDirExecutor(stateDir, GpuInfo{Model: "nvidia-b200-mig-1g", Count: 1, VramMB: 20992})
	if err := exec.Prepare(context.Background()); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	cfg := gpuJobsWorkerConfig{
		NodeID:       "gpu-worker-1",
		PoolName:     "ucloud-b200-serverless",
		GatewayURL:   gw.URL,
		GatewayToken: "gw-tok",
		StateDir:     stateDir,
		GPU:          GpuInfo{Model: "nvidia-b200-mig-1g", Count: 1, VramMB: 20992},
		Executor:     exec,
	}
	job := &claimedGpuJob{
		JobID:            "gj-1",
		Attempt:          1,
		LeaseToken:       "lease-1",
		Command:          []string{"/bin/sh", "train.sh"},
		Workdir:          "/workspace",
		TimeoutSeconds:   30,
		InputDownloadURL: gw.URL + "/artifacts/input.tar.gz",
		OutputUploadURL:  gw.URL + "/artifacts/output.tar.gz",
		OutputPaths:      []string{"out.txt"},
		GpuCount:         1,
	}

	executeClaimedGpuJob(context.Background(), &http.Client{Timeout: 10 * time.Second}, cfg, job)

	if committedBody == nil || committedBody["status"] != "succeeded" || committedBody["exit_code"] != float64(0) || committedBody["output_uploaded"] != true {
		t.Fatalf("unexpected commit payload: %#v", committedBody)
	}
	if !strings.Contains(streamedStdout.String(), "running-on-gpu") {
		t.Fatalf("expected streamed stdout to include running-on-gpu, got %q", streamedStdout.String())
	}
	// Verify uploaded output archive contains out.txt with "result-42".
	gr, err := gzip.NewReader(bytes.NewReader(uploadedOutput))
	if err != nil {
		t.Fatalf("invalid output gzip: %v", err)
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	hdr, err := tr.Next()
	if err != nil || hdr.Name != "out.txt" {
		t.Fatalf("expected out.txt in uploaded output archive, got hdr=%v err=%v", hdr, err)
	}
	outBytes, _ := io.ReadAll(tr)
	if strings.TrimSpace(string(outBytes)) != "result-42" {
		t.Fatalf("unexpected out.txt content: %q", string(outBytes))
	}
}
