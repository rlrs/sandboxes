package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	execSessionPrefixHeader = "X-UCloud-Exec-Session-Prefix"
	expectedNodeEpochHeader = "X-UCloud-Expected-Node-Epoch"
	maxJSONBodyBytes        = 4 * 1024 * 1024
	maxFileBodyBytes        = 256 * 1024 * 1024
)

type WorkerConfig struct {
	NodeID                string
	JobID                 string
	PoolName              string
	NodeURL               string
	GatewayURL            string
	GatewayToken          string
	NodeControlToken      string
	NodeEpoch             string
	GPU                   GpuInfo
	TotalVCPU             float64
	TotalMemoryMB         int
	TotalDiskMB           int
	MaxSandboxes          int
	TerminateAfterSandbox bool
	HeartbeatInterval     time.Duration
}

type ResourceQuantity struct {
	VCPU     float64 `json:"vcpu"`
	MemoryMB int     `json:"memory_mb"`
	DiskMB   int     `json:"disk_mb"`
}

type managedSandbox struct {
	ID          string
	Spec        map[string]any
	Generation  int64
	OperationID string
	SpecHash    string
	State       string
	Resources   ResourceQuantity
	GpuDevices  []int
	CreatedAt   time.Time
}

func (s *managedSandbox) toRecord(nodeEpoch string, activityEpoch int64) map[string]any {
	return map[string]any{
		"id":             s.ID,
		"spec":           s.Spec,
		"generation":     s.Generation,
		"operation_id":   s.OperationID,
		"spec_hash":      s.SpecHash,
		"state":          s.State,
		"node_epoch":     nodeEpoch,
		"activity_epoch": activityEpoch,
	}
}

func (s *managedSandbox) toInventoryEntry() map[string]any {
	return map[string]any{
		"sandbox_id":   s.ID,
		"generation":   s.Generation,
		"operation_id": s.OperationID,
		"spec_hash":    s.SpecHash,
		"state":        s.State,
		"resources":    s.Resources,
	}
}

type execEvent struct {
	Sequence   int64  `json:"sequence"`
	Stream     string `json:"stream"`
	Data       string `json:"data"`
	DataBase64 string `json:"data_base64,omitempty"`
	ExitCode   *int   `json:"exit_code"`
	CreatedAt  string `json:"created_at"`
}

type execSession struct {
	id        string
	sandboxID string
	proc      *RunningProcess

	mu           sync.Mutex
	status       string
	exitCode     *int
	events       []execEvent
	nextSequence int64
	notify       chan struct{}
	stdinClosed  bool
	createdAt    time.Time
}

func newExecSession(id, sandboxID string, proc *RunningProcess) *execSession {
	return &execSession{
		id:           id,
		sandboxID:    sandboxID,
		proc:         proc,
		status:       "running",
		nextSequence: 1,
		notify:       make(chan struct{}),
		createdAt:    time.Now().UTC(),
	}
}

func (s *execSession) broadcastLocked() {
	close(s.notify)
	s.notify = make(chan struct{})
}

func (s *execSession) appendOutput(stream string, raw []byte) {
	if len(raw) == 0 {
		return
	}
	s.mu.Lock()
	ev := execEvent{
		Sequence:  s.nextSequence,
		Stream:    stream,
		Data:      toValidUTF8(raw),
		CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if !utf8.Valid(raw) {
		ev.DataBase64 = base64.StdEncoding.EncodeToString(raw)
	}
	s.nextSequence++
	s.events = append(s.events, ev)
	s.broadcastLocked()
	s.mu.Unlock()
}

func (s *execSession) finish(exitCode int, status string) {
	s.mu.Lock()
	if s.status == "running" {
		s.status = status
		ec := exitCode
		s.exitCode = &ec
		s.events = append(s.events, execEvent{
			Sequence:  s.nextSequence,
			Stream:    "exit",
			Data:      "",
			ExitCode:  &ec,
			CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
		})
		s.nextSequence++
		s.broadcastLocked()
	}
	s.mu.Unlock()
}

func (s *execSession) snapshot(after int64) (status string, exitCode *int, events []execEvent, nextSeq int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	status = s.status
	exitCode = s.exitCode
	nextSeq = s.nextSequence
	for _, ev := range s.events {
		if ev.Sequence > after {
			events = append(events, ev)
		}
	}
	if events == nil {
		events = []execEvent{}
	}
	return status, exitCode, events, nextSeq
}

func (s *execSession) waitForEvents(ctx context.Context, after int64, wait time.Duration) (string, *int, []execEvent, int64) {
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	for {
		s.mu.Lock()
		var out []execEvent
		for _, ev := range s.events {
			if ev.Sequence > after {
				out = append(out, ev)
			}
		}
		done := s.status != "running"
		if len(out) > 0 || done || wait <= 0 {
			status, exitCode, nextSeq := s.status, s.exitCode, s.nextSequence
			s.mu.Unlock()
			if out == nil {
				out = []execEvent{}
			}
			return status, exitCode, out, nextSeq
		}
		ch := s.notify
		s.mu.Unlock()

		select {
		case <-ch:
		case <-deadline.C:
			return s.snapshot(after)
		case <-ctx.Done():
			return s.snapshot(after)
		}
	}
}

type asyncJob struct {
	id        string
	sandboxID string
	command   []string
	proc      *RunningProcess

	mu        sync.Mutex
	status    string
	exitCode  *int
	stdout    bytes.Buffer
	stderr    bytes.Buffer
	createdAt time.Time
	updatedAt time.Time
}

func (j *asyncJob) toJSON() map[string]any {
	j.mu.Lock()
	defer j.mu.Unlock()
	return map[string]any{
		"job_id":     j.id,
		"sandbox_id": j.sandboxID,
		"command":    j.command,
		"status":     j.status,
		"exit_code":  j.exitCode,
		"created_at": j.createdAt.Format(time.RFC3339Nano),
		"updated_at": j.updatedAt.Format(time.RFC3339Nano),
	}
}

type WorkerServer struct {
	cfg           WorkerConfig
	executor      Executor
	httpClient    *http.Client
	activityEpoch atomic.Int64

	mu             sync.RWMutex
	sandboxes      map[string]*managedSandbox
	usedGpuDevices map[int]string
	execSessions   map[string]*execSession
	jobs           map[string]*asyncJob
	draining       bool
	servedAny      bool
	unhealthyErr   string

	singleUseDone chan struct{}
	singleUseOnce sync.Once
}

func NewWorkerServer(cfg WorkerConfig, exec Executor) *WorkerServer {
	if cfg.NodeEpoch == "" {
		cfg.NodeEpoch = randomHex(12)
	}
	if cfg.MaxSandboxes <= 0 {
		cfg.MaxSandboxes = 1
	}
	if cfg.TotalVCPU <= 0 {
		cfg.TotalVCPU = 6
	}
	if cfg.TotalMemoryMB <= 0 {
		cfg.TotalMemoryMB = 36864
	}
	if cfg.TotalDiskMB <= 0 {
		cfg.TotalDiskMB = 262144
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 10 * time.Second
	}
	return &WorkerServer{
		cfg:            cfg,
		executor:       exec,
		httpClient:     &http.Client{Timeout: 15 * time.Second},
		sandboxes:      make(map[string]*managedSandbox),
		usedGpuDevices: make(map[int]string),
		execSessions:   make(map[string]*execSession),
		jobs:           make(map[string]*asyncJob),
		singleUseDone:  make(chan struct{}),
	}
}

// SingleUseDone closes once a single-use worker finishes serving its sandbox
// and has cleaned it up so the pod can exit and stop billing.
func (s *WorkerServer) SingleUseDone() <-chan struct{} {
	return s.singleUseDone
}

func (s *WorkerServer) triggerSingleUseExit() {
	s.singleUseOnce.Do(func() { close(s.singleUseDone) })
}

func (s *WorkerServer) authorize(r *http.Request) bool {
	if s.cfg.NodeControlToken == "" {
		return true
	}
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "Bearer ") {
		return false
	}
	got := auth[len("Bearer "):]
	return hmac.Equal([]byte(got), []byte(s.cfg.NodeControlToken))
}

func (s *WorkerServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       true,
			"executor": s.executor.Name(),
			"node_id":  s.cfg.NodeID,
		})
		return
	}
	if !s.authorize(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
		return
	}
	if expected := strings.TrimSpace(r.Header.Get(expectedNodeEpochHeader)); expected != "" && expected != s.cfg.NodeEpoch {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error":      "node epoch mismatch",
			"error_code": "node_epoch_mismatch",
			"retryable":  true,
		})
		return
	}

	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/v1/heartbeat":
		writeJSON(w, http.StatusOK, s.HeartbeatPayload())
		return
	case r.Method == http.MethodPost && path == "/v1/drain":
		s.mu.Lock()
		s.draining = true
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "draining": true})
		return
	case r.Method == http.MethodDelete && path == "/v1/drain":
		s.mu.Lock()
		s.draining = false
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "draining": false})
		return
	case r.Method == http.MethodPost && path == "/v1/sandboxes":
		s.handleCreateSandbox(w, r)
		return
	case strings.HasPrefix(path, "/v1/exec/"):
		s.handleExecRoute(w, r)
		return
	case strings.HasPrefix(path, "/v1/sandboxes/"):
		s.handleSandboxRoute(w, r)
		return
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not found"})
	}
}

func (s *WorkerServer) HeartbeatPayload() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()

	usedVCPU := 0.0
	usedMem := 0
	usedDisk := 0
	inventory := make([]map[string]any, 0, len(s.sandboxes))
	for _, sbx := range s.sandboxes {
		usedVCPU += sbx.Resources.VCPU
		usedMem += sbx.Resources.MemoryMB
		usedDisk += sbx.Resources.DiskMB
		inventory = append(inventory, sbx.toInventoryEntry())
	}

	avail := ResourceQuantity{
		VCPU:     maxFloat(0, s.cfg.TotalVCPU-usedVCPU),
		MemoryMB: maxInt(0, s.cfg.TotalMemoryMB-usedMem),
		DiskMB:   maxInt(0, s.cfg.TotalDiskMB-usedDisk),
	}

	caps := []string{
		"sandbox",
		"container-pod-v1",
		"managed-primary-v1",
		"managed-primary-unparkable-v1",
		"archive-upload-v1",
	}
	labels := map[string]string{
		"ucloud-sandboxes/max-sandboxes": strconv.Itoa(s.cfg.MaxSandboxes),
	}
	if s.cfg.PoolName != "" {
		labels["ucloud-sandboxes/pool"] = s.cfg.PoolName
	}
	if s.cfg.GPU.Count > 0 {
		caps = append(caps, "gpu-v1", "gpu-only-v1")
		if s.cfg.GPU.Model != "" {
			caps = append(caps, "gpu-model:"+s.cfg.GPU.Model)
			labels["ucloud-sandboxes/gpu-model"] = s.cfg.GPU.Model
		}
		labels["ucloud-sandboxes/gpu-count"] = strconv.Itoa(s.cfg.GPU.Count)
		if s.cfg.GPU.VramMB > 0 {
			labels["ucloud-sandboxes/gpu-vram-mb"] = strconv.Itoa(s.cfg.GPU.VramMB)
		}
	}
	if s.cfg.MaxSandboxes == 1 {
		caps = append(caps, "dedicated-resources-v1")
	}
	if s.cfg.TerminateAfterSandbox {
		caps = append(caps, "single-use-node-v1")
	}

	admissionOpen := !s.draining && s.unhealthyErr == "" &&
		len(s.sandboxes) < s.cfg.MaxSandboxes &&
		!(s.cfg.TerminateAfterSandbox && s.servedAny)
	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	return map[string]any{
		"node_id":         s.cfg.NodeID,
		"job_id":          s.cfg.JobID,
		"node_url":        s.cfg.NodeURL,
		"node_epoch":      s.cfg.NodeEpoch,
		"activity_epoch":  s.activityEpoch.Load(),
		"received_at":     nowStr,
		"updated_at":      nowStr,
		"draining":        s.draining || s.unhealthyErr != "",
		"admission_open":  admissionOpen,
		"active_sandboxes": len(s.sandboxes),
		"capabilities":    caps,
		"labels":          labels,
		"total_resources": ResourceQuantity{
			VCPU:     s.cfg.TotalVCPU,
			MemoryMB: s.cfg.TotalMemoryMB,
			DiskMB:   s.cfg.TotalDiskMB,
		},
		"available_resources": avail,
		"inventory":           inventory,
	}
}

func (s *WorkerServer) SendHeartbeat(ctx context.Context) error {
	if s.cfg.GatewayURL == "" {
		return nil
	}
	body, err := json.Marshal(s.HeartbeatPayload())
	if err != nil {
		return err
	}
	target := strings.TrimRight(s.cfg.GatewayURL, "/") + "/v1/nodes/heartbeat"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.cfg.GatewayToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.cfg.GatewayToken)
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("heartbeat HTTP %d", resp.StatusCode)
	}
	return nil
}

func (s *WorkerServer) RunHeartbeatLoop(ctx context.Context) {
	if err := s.SendHeartbeat(ctx); err != nil && ctx.Err() == nil {
		log.Printf("ucloud-podworker: initial heartbeat failed: %v", err)
	}
	ticker := time.NewTicker(s.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.SendHeartbeat(ctx); err != nil && ctx.Err() == nil {
				log.Printf("ucloud-podworker: heartbeat failed: %v", err)
			}
		}
	}
}

func (s *WorkerServer) handleCreateSandbox(w http.ResponseWriter, r *http.Request) {
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "failed to read body"})
		return
	}
	if len(rawBody) > maxJSONBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "body too large"})
		return
	}
	var payload map[string]any
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
		return
	}

	op, _ := payload["_ucloud_operation"].(map[string]any)
	spec := make(map[string]any, len(payload))
	for k, v := range payload {
		if k == "_ucloud_operation" {
			continue
		}
		spec[k] = v
	}

	sandboxID, _ := spec["id"].(string)
	sandboxID = strings.TrimSpace(sandboxID)
	if sandboxID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "sandbox id is required"})
		return
	}
	generation := int64(1)
	operationID := ""
	specHash := ""
	if op != nil {
		if g, ok := asInt64(op["generation"]); ok && g > 0 {
			generation = g
		}
		operationID, _ = op["operation_id"].(string)
		specHash, _ = op["spec_hash"].(string)
	}

	reqRes := ResourceQuantity{
		VCPU:     asFloat(spec["cpus"], 1.0),
		MemoryMB: int(asFloat(spec["memory_mb"], 1024)),
		DiskMB:   int(asFloat(spec["disk_mb"], 10240)),
	}
	reqGpus := 0
	if gpuObj, ok := spec["gpu"].(map[string]any); ok {
		reqGpus = int(asFloat(gpuObj["count"], 1))
	}

	s.mu.Lock()
	if existing, exists := s.sandboxes[sandboxID]; exists {
		actEpoch := s.activityEpoch.Load()
		s.mu.Unlock()
		if existing.Generation == generation && existing.OperationID == operationID && existing.SpecHash == specHash {
			writeJSON(w, http.StatusCreated, map[string]any{
				"sandbox": existing.toRecord(s.cfg.NodeEpoch, actEpoch),
			})
			return
		}
		writeJSON(w, http.StatusConflict, map[string]any{
			"error": fmt.Sprintf("sandbox %s already exists", sandboxID),
		})
		return
	}
	if s.draining || s.unhealthyErr != "" || (s.cfg.TerminateAfterSandbox && s.servedAny) || len(s.sandboxes) >= s.cfg.MaxSandboxes {
		s.mu.Unlock()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error":      "node admission closed",
			"error_code": "node_admission_closed",
			"retryable":  true,
		})
		return
	}
	gpuDevices := make([]int, 0, reqGpus)
	if reqGpus > 0 {
		for idx := 0; idx < s.cfg.GPU.Count && len(gpuDevices) < reqGpus; idx++ {
			if _, used := s.usedGpuDevices[idx]; !used {
				gpuDevices = append(gpuDevices, idx)
			}
		}
		if len(gpuDevices) < reqGpus {
			s.mu.Unlock()
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"error":      "insufficient free GPUs",
				"error_code": "node_admission_closed",
				"retryable":  true,
			})
			return
		}
	}
	for _, dev := range gpuDevices {
		s.usedGpuDevices[dev] = sandboxID
	}
	sbx := &managedSandbox{
		ID:          sandboxID,
		Spec:        spec,
		Generation:  generation,
		OperationID: operationID,
		SpecHash:    specHash,
		State:       "running",
		Resources:   reqRes,
		GpuDevices:  gpuDevices,
		CreatedAt:   time.Now().UTC(),
	}
	s.sandboxes[sandboxID] = sbx
	s.servedAny = true
	s.mu.Unlock()

	envMap := map[string]string{}
	if rawEnv, ok := spec["env"].(map[string]any); ok {
		for k, v := range rawEnv {
			envMap[k] = fmt.Sprint(v)
		}
	}
	image, _ := spec["image"].(string)
	workdir, _ := spec["workdir"].(string)
	allowEgress := specAllowsEgress(spec)

	if err := s.executor.CreateSandbox(r.Context(), SandboxCreateParams{
		ID:          sandboxID,
		Image:       image,
		Workdir:     workdir,
		Env:         envMap,
		AllowEgress: allowEgress,
		GpuDevices:  gpuDevices,
		VCPU:        reqRes.VCPU,
		MemoryMB:    reqRes.MemoryMB,
		DiskMB:      reqRes.DiskMB,
	}); err != nil {
		s.mu.Lock()
		delete(s.sandboxes, sandboxID)
		for _, dev := range gpuDevices {
			delete(s.usedGpuDevices, dev)
		}
		s.mu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}

	actEpoch := s.activityEpoch.Add(1)
	writeJSON(w, http.StatusCreated, map[string]any{
		"sandbox": sbx.toRecord(s.cfg.NodeEpoch, actEpoch),
	})
}

func (s *WorkerServer) handleSandboxRoute(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/")
	rawParts := strings.Split(rest, "/")
	if len(rawParts) == 0 || rawParts[0] == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not found"})
		return
	}
	parts := make([]string, len(rawParts))
	for i, seg := range rawParts {
		dec, err := url.PathUnescape(seg)
		if err != nil || dec == "" || strings.Contains(dec, "/") {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid path"})
			return
		}
		parts[i] = dec
	}
	sandboxID := parts[0]
	suffix := parts[1:]

	switch {
	case len(suffix) == 0 && r.Method == http.MethodGet:
		s.mu.RLock()
		sbx, ok := s.sandboxes[sandboxID]
		actEpoch := s.activityEpoch.Load()
		s.mu.RUnlock()
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "sandbox not found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sandbox": sbx.toRecord(s.cfg.NodeEpoch, actEpoch)})
	case len(suffix) == 0 && r.Method == http.MethodDelete:
		s.handleDeleteSandbox(w, r, sandboxID)
	case len(suffix) == 1 && suffix[0] == "exec" && r.Method == http.MethodPost:
		s.handleStartExec(w, r, sandboxID)
	case len(suffix) == 1 && suffix[0] == "files" && r.Method == http.MethodGet:
		s.handleReadFile(w, r, sandboxID)
	case len(suffix) == 1 && suffix[0] == "files" && r.Method == http.MethodPut:
		s.handleWriteFile(w, r, sandboxID)
	case len(suffix) == 1 && suffix[0] == "archive" && r.Method == http.MethodPut:
		s.handlePutArchive(w, r, sandboxID)
	case len(suffix) == 1 && suffix[0] == "jobs" && r.Method == http.MethodPost:
		s.handleStartJob(w, r, sandboxID)
	case len(suffix) == 2 && suffix[0] == "jobs" && r.Method == http.MethodGet:
		s.handleGetJob(w, sandboxID, suffix[1])
	case len(suffix) == 3 && suffix[0] == "jobs" && suffix[2] == "signal" && r.Method == http.MethodPost:
		s.handleSignalJob(w, r, sandboxID, suffix[1])
	case len(suffix) == 4 && suffix[0] == "jobs" && suffix[2] == "logs" && (suffix[3] == "stdout" || suffix[3] == "stderr") && r.Method == http.MethodGet:
		s.handleJobLogs(w, sandboxID, suffix[1], suffix[3])
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not found"})
	}
}

func (s *WorkerServer) handleDeleteSandbox(w http.ResponseWriter, r *http.Request, sandboxID string) {
	s.mu.Lock()
	sbx, exists := s.sandboxes[sandboxID]
	if exists {
		delete(s.sandboxes, sandboxID)
		for _, dev := range sbx.GpuDevices {
			delete(s.usedGpuDevices, dev)
		}
	}
	var toKill []*RunningProcess
	for sid, sess := range s.execSessions {
		if sess.sandboxID == sandboxID {
			toKill = append(toKill, sess.proc)
			delete(s.execSessions, sid)
		}
	}
	for jid, job := range s.jobs {
		if job.sandboxID == sandboxID {
			toKill = append(toKill, job.proc)
			delete(s.jobs, jid)
		}
	}
	remaining := len(s.sandboxes)
	singleUseExit := s.cfg.TerminateAfterSandbox && s.servedAny && remaining == 0
	if singleUseExit {
		s.draining = true
	}
	s.mu.Unlock()

	for _, proc := range toKill {
		_ = proc.Signal(syscall.SIGKILL)
	}
	if exists {
		_ = s.executor.DeleteSandbox(r.Context(), sandboxID)
		if err := s.executor.HealthCheckGPU(r.Context()); err != nil {
			s.mu.Lock()
			s.unhealthyErr = err.Error()
			s.draining = true
			s.mu.Unlock()
		}
	}
	s.activityEpoch.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": exists, "id": sandboxID})
	if singleUseExit {
		s.triggerSingleUseExit()
	}
}

func (s *WorkerServer) handleStartExec(w http.ResponseWriter, r *http.Request, sandboxID string) {
	if !s.hasSandbox(sandboxID) {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "sandbox not found"})
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "failed to read body"})
		return
	}
	var req struct {
		Command            []string          `json:"command"`
		Workdir            string            `json:"workdir"`
		Env                map[string]string `json:"env"`
		InitialWaitSeconds float64           `json:"initial_wait_seconds"`
		WaitMS             int               `json:"wait_ms"`
	}
	if err := json.Unmarshal(raw, &req); err != nil || len(req.Command) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "command is required"})
		return
	}
	proc, err := s.executor.StartExec(context.Background(), sandboxID, ExecParams{
		Command: req.Command,
		Workdir: req.Workdir,
		Env:     req.Env,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}

	sid := randomHex(16)
	if prefix := strings.TrimSpace(r.Header.Get(execSessionPrefixHeader)); prefix != "" {
		sid = prefix + "." + sid
	}
	sess := newExecSession(sid, sandboxID, proc)
	s.mu.Lock()
	s.execSessions[sid] = sess
	s.mu.Unlock()

	go runExecSessionIO(sess)

	wait := time.Duration(req.WaitMS) * time.Millisecond
	if wait <= 0 && req.InitialWaitSeconds > 0 {
		wait = time.Duration(req.InitialWaitSeconds * float64(time.Second))
	}
	if wait > 30*time.Second {
		wait = 30 * time.Second
	}
	status, exitCode, events, nextSeq := sess.waitForEvents(r.Context(), 0, wait)
	writeJSON(w, http.StatusCreated, map[string]any{
		"session_id":    sid,
		"sandbox_id":    sandboxID,
		"status":        status,
		"exit_code":     exitCode,
		"events":        events,
		"next_sequence": nextSeq,
	})
}

func runExecSessionIO(sess *execSession) {
	var wg sync.WaitGroup
	wg.Add(2)
	pump := func(stream string, r io.ReadCloser) {
		defer wg.Done()
		defer r.Close()
		buf := make([]byte, 32*1024)
		for {
			n, err := r.Read(buf)
			if n > 0 {
				chunk := make([]byte, n)
				copy(chunk, buf[:n])
				sess.appendOutput(stream, chunk)
			}
			if err != nil {
				return
			}
		}
	}
	go pump("stdout", sess.proc.Stdout())
	go pump("stderr", sess.proc.Stderr())
	wg.Wait()
	err := sess.proc.Wait()
	code := sess.proc.ExitCode()
	status := "exited"
	if err != nil && code == -1 {
		status = "failed"
	}
	sess.finish(code, status)
}

func (s *WorkerServer) handleExecRoute(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/exec/")
	parts := strings.Split(rest, "/")
	if len(parts) == 0 || parts[0] == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "exec session not found"})
		return
	}
	sid, err := url.PathUnescape(parts[0])
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid session id"})
		return
	}
	s.mu.RLock()
	sess, ok := s.execSessions[sid]
	s.mu.RUnlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{
			"error":      "exec session not found",
			"error_code": "exec_session_not_found",
		})
		return
	}

	action := ""
	if len(parts) == 2 {
		action = parts[1]
	} else if len(parts) > 2 {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not found"})
		return
	}

	switch {
	case action == "" && r.Method == http.MethodGet:
		status, exitCode, _, nextSeq := sess.snapshot(0)
		writeJSON(w, http.StatusOK, map[string]any{
			"session_id":    sid,
			"sandbox_id":    sess.sandboxID,
			"status":        status,
			"exit_code":     exitCode,
			"next_sequence": nextSeq,
		})
	case action == "events" && r.Method == http.MethodGet:
		after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		waitMS, _ := strconv.Atoi(r.URL.Query().Get("wait_ms"))
		if waitMS == 0 {
			if ws, err := strconv.ParseFloat(r.URL.Query().Get("wait"), 64); err == nil && ws > 0 {
				waitMS = int(ws * 1000)
			}
		}
		if waitMS > 30000 {
			waitMS = 30000
		}
		status, exitCode, events, nextSeq := sess.waitForEvents(r.Context(), after, time.Duration(waitMS)*time.Millisecond)
		writeJSON(w, http.StatusOK, map[string]any{
			"session_id":    sid,
			"status":        status,
			"exit_code":     exitCode,
			"events":        events,
			"next_sequence": nextSeq,
		})
	case action == "stdin" && r.Method == http.MethodPost:
		s.handleExecStdin(w, r, sess)
	case action == "close-stdin" && r.Method == http.MethodPost:
		sess.mu.Lock()
		if !sess.stdinClosed {
			_ = sess.proc.Stdin().Close()
			sess.stdinClosed = true
		}
		sess.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case action == "signal" && r.Method == http.MethodPost:
		var body struct {
			Signal any `json:"signal"`
		}
		_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
		sig := parseSignal(body.Signal)
		_ = sess.proc.Signal(sig)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "signal": int(sig)})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
	}
}

func (s *WorkerServer) handleExecStdin(w http.ResponseWriter, r *http.Request, sess *execSession) {
	ct := strings.ToLower(strings.TrimSpace(strings.Split(r.Header.Get("Content-Type"), ";")[0]))
	var payload []byte
	eof := false
	if ct == "application/octet-stream" {
		raw, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "failed to read stdin"})
			return
		}
		payload = raw
		eof = strings.EqualFold(r.URL.Query().Get("eof"), "true") || r.URL.Query().Get("eof") == "1"
	} else {
		var body struct {
			Data       string `json:"data"`
			DataBase64 string `json:"data_base64"`
			EOF        bool   `json:"eof"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, maxJSONBodyBytes)).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
			return
		}
		if body.DataBase64 != "" {
			decoded, err := base64.StdEncoding.DecodeString(body.DataBase64)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid data_base64"})
				return
			}
			payload = decoded
		} else {
			payload = []byte(body.Data)
		}
		eof = body.EOF
	}
	sess.mu.Lock()
	closed := sess.stdinClosed
	sess.mu.Unlock()
	if closed {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "stdin already closed"})
		return
	}
	if len(payload) > 0 {
		if _, err := sess.proc.Stdin().Write(payload); err != nil {
			writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error()})
			return
		}
	}
	if eof {
		sess.mu.Lock()
		if !sess.stdinClosed {
			_ = sess.proc.Stdin().Close()
			sess.stdinClosed = true
		}
		sess.mu.Unlock()
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bytes_written": len(payload)})
}

func (s *WorkerServer) handleReadFile(w http.ResponseWriter, r *http.Request, sandboxID string) {
	if !s.hasSandbox(sandboxID) {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "sandbox not found"})
		return
	}
	filePath := r.URL.Query().Get("path")
	if filePath == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "path query parameter is required"})
		return
	}
	data, err := s.executor.ReadFile(r.Context(), sandboxID, filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "file not found"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *WorkerServer) handleWriteFile(w http.ResponseWriter, r *http.Request, sandboxID string) {
	if !s.hasSandbox(sandboxID) {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "sandbox not found"})
		return
	}
	filePath := r.URL.Query().Get("path")
	if filePath == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "path query parameter is required"})
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxFileBodyBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "failed to read body"})
		return
	}
	if len(data) > maxFileBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "file too large"})
		return
	}
	if err := s.executor.WriteFile(r.Context(), sandboxID, filePath, data, 0o644); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "path": filePath, "bytes": len(data)})
}

func (s *WorkerServer) handlePutArchive(w http.ResponseWriter, r *http.Request, sandboxID string) {
	if !s.hasSandbox(sandboxID) {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "sandbox not found"})
		return
	}
	dest := r.URL.Query().Get("path")
	if dest == "" {
		dest = r.URL.Query().Get("dest")
	}
	br := bufio.NewReader(r.Body)
	magic, _ := br.Peek(2)
	gzipped := len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b
	files, totalBytes, err := s.executor.ExtractArchive(r.Context(), sandboxID, dest, br, gzipped)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"files": files,
		"bytes": totalBytes,
	})
}

func (s *WorkerServer) handleStartJob(w http.ResponseWriter, r *http.Request, sandboxID string) {
	if !s.hasSandbox(sandboxID) {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "sandbox not found"})
		return
	}
	var req struct {
		JobID   string            `json:"job_id"`
		Command []string          `json:"command"`
		Workdir string            `json:"workdir"`
		Env     map[string]string `json:"env"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxJSONBodyBytes)).Decode(&req); err != nil || len(req.Command) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "command is required"})
		return
	}
	proc, err := s.executor.StartExec(context.Background(), sandboxID, ExecParams{
		Command: req.Command,
		Workdir: req.Workdir,
		Env:     req.Env,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	_ = proc.Stdin().Close()
	jid := strings.TrimSpace(req.JobID)
	if jid == "" {
		jid = "job-" + randomHex(12)
	}
	now := time.Now().UTC()
	job := &asyncJob{
		id:        jid,
		sandboxID: sandboxID,
		command:   req.Command,
		proc:      proc,
		status:    "running",
		createdAt: now,
		updatedAt: now,
	}
	s.mu.Lock()
	s.jobs[jid] = job
	s.mu.Unlock()

	go func() {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			defer proc.Stdout().Close()
			buf := make([]byte, 32*1024)
			for {
				n, err := proc.Stdout().Read(buf)
				if n > 0 {
					job.mu.Lock()
					job.stdout.Write(buf[:n])
					job.updatedAt = time.Now().UTC()
					job.mu.Unlock()
				}
				if err != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			defer proc.Stderr().Close()
			buf := make([]byte, 32*1024)
			for {
				n, err := proc.Stderr().Read(buf)
				if n > 0 {
					job.mu.Lock()
					job.stderr.Write(buf[:n])
					job.updatedAt = time.Now().UTC()
					job.mu.Unlock()
				}
				if err != nil {
					return
				}
			}
		}()
		wg.Wait()
		_ = proc.Wait()
		code := proc.ExitCode()
		job.mu.Lock()
		job.exitCode = &code
		if code == 0 {
			job.status = "succeeded"
		} else {
			job.status = "failed"
		}
		job.updatedAt = time.Now().UTC()
		job.mu.Unlock()
	}()

	writeJSON(w, http.StatusCreated, map[string]any{"job": job.toJSON()})
}

func (s *WorkerServer) handleGetJob(w http.ResponseWriter, sandboxID, jobID string) {
	s.mu.RLock()
	job, ok := s.jobs[jobID]
	s.mu.RUnlock()
	if !ok || job.sandboxID != sandboxID {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "job not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": job.toJSON()})
}

func (s *WorkerServer) handleJobLogs(w http.ResponseWriter, sandboxID, jobID, stream string) {
	s.mu.RLock()
	job, ok := s.jobs[jobID]
	s.mu.RUnlock()
	if !ok || job.sandboxID != sandboxID {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "job not found"})
		return
	}
	job.mu.Lock()
	var data []byte
	if stream == "stdout" {
		data = append([]byte(nil), job.stdout.Bytes()...)
	} else {
		data = append([]byte(nil), job.stderr.Bytes()...)
	}
	job.mu.Unlock()
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *WorkerServer) handleSignalJob(w http.ResponseWriter, r *http.Request, sandboxID, jobID string) {
	s.mu.RLock()
	job, ok := s.jobs[jobID]
	s.mu.RUnlock()
	if !ok || job.sandboxID != sandboxID {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "job not found"})
		return
	}
	var body struct {
		Signal any `json:"signal"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	sig := parseSignal(body.Signal)
	_ = job.proc.Signal(sig)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "signal": int(sig)})
}

func (s *WorkerServer) hasSandbox(sandboxID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.sandboxes[sandboxID]
	return ok
}

func writeJSON(w http.ResponseWriter, status int, payload map[string]any) {
	encoded, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	w.WriteHeader(status)
	_, _ = w.Write(encoded)
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func toValidUTF8(raw []byte) string {
	if utf8.Valid(raw) {
		return string(raw)
	}
	return strings.ToValidUTF8(string(raw), "\uFFFD")
}

func parseSignal(raw any) syscall.Signal {
	switch v := raw.(type) {
	case float64:
		if v > 0 {
			return syscall.Signal(int(v))
		}
	case string:
		switch strings.ToUpper(strings.TrimPrefix(strings.TrimSpace(v), "SIG")) {
		case "INT":
			return syscall.SIGINT
		case "KILL":
			return syscall.SIGKILL
		case "HUP":
			return syscall.SIGHUP
		case "TERM", "":
			return syscall.SIGTERM
		}
	}
	return syscall.SIGTERM
}

func specAllowsEgress(spec map[string]any) bool {
	if np, ok := spec["network_policy"].(map[string]any); ok {
		if egress, ok := np["egress"].(string); ok {
			trimmed := strings.TrimSpace(egress)
			if trimmed != "" {
				return strings.EqualFold(trimmed, "direct")
			}
		}
	}
	if netMode, ok := spec["network_mode"].(string); ok {
		trimmed := strings.TrimSpace(netMode)
		if trimmed != "" {
			return strings.EqualFold(trimmed, "direct")
		}
	}
	// SandboxNetworkPolicy defaults egress to "direct".
	return true
}

func asFloat(raw any, fallback float64) float64 {
	switch v := raw.(type) {
	case float64:
		if v > 0 {
			return v
		}
	case int:
		if v > 0 {
			return float64(v)
		}
	}
	return fallback
}

func asInt64(raw any) (int64, bool) {
	switch v := raw.(type) {
	case float64:
		return int64(v), true
	case int64:
		return v, true
	case int:
		return int64(v), true
	}
	return 0, false
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
