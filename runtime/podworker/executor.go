package main

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// GpuInfo describes the GPU devices exposed to this worker process.
type GpuInfo struct {
	Model  string
	Count  int
	VramMB int
}

// SandboxCreateParams are the executor-level inputs for creating a sandbox.
type SandboxCreateParams struct {
	ID            string
	Image         string
	Workdir       string
	Env           map[string]string
	AllowEgress   bool
	GpuDevices    []int
	VCPU          float64
	MemoryMB      int
	DiskMB        int
}

// ExecParams describes one command execution inside a sandbox.
type ExecParams struct {
	Command []string
	Workdir string
	Env     map[string]string
}

// RunningProcess is a handle to a spawned sandbox process.
type RunningProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr io.ReadCloser
}

func (p *RunningProcess) Stdin() io.WriteCloser { return p.stdin }
func (p *RunningProcess) Stdout() io.ReadCloser { return p.stdout }
func (p *RunningProcess) Stderr() io.ReadCloser { return p.stderr }
func (p *RunningProcess) Wait() error           { return p.cmd.Wait() }

func (p *RunningProcess) ExitCode() int {
	if p.cmd.ProcessState == nil {
		return -1
	}
	return p.cmd.ProcessState.ExitCode()
}

func (p *RunningProcess) Signal(sig syscall.Signal) error {
	if p.cmd.Process == nil {
		return nil
	}
	err := p.cmd.Process.Signal(sig)
	if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

// Executor isolates sandbox creation, command execution, filesystem access,
// and GPU health checks from the HTTP/tunnel/heartbeat layer so cloud-specific
// container quirks (e.g. SDU UCloud pods) remain cleanly encapsulated.
type Executor interface {
	Name() string
	Prepare(ctx context.Context) error
	ProbeGPU(ctx context.Context) GpuInfo
	HealthCheckGPU(ctx context.Context) error
	CreateSandbox(ctx context.Context, params SandboxCreateParams) error
	DeleteSandbox(ctx context.Context, sandboxID string) error
	StartExec(ctx context.Context, sandboxID string, req ExecParams) (*RunningProcess, error)
	ReadFile(ctx context.Context, sandboxID, relPath string) ([]byte, error)
	WriteFile(ctx context.Context, sandboxID, relPath string, data []byte, mode os.FileMode) error
	ExtractArchive(ctx context.Context, sandboxID, dest string, r io.Reader, gzipped bool) (int, int64, error)
}

// parseNvidiaSMIL parses `nvidia-smi -L` output, handling both full GPUs and
// MIG slices (where `--query-gpu=memory.total` reports `[Insufficient Permissions]`
// or `[N/A]` inside unprivileged containers).
func parseNvidiaSMIL(output string) (GpuInfo, bool) {
	var gpuModel string
	gpuCount := 0
	migCount := 0
	var migProfile string
	var migVramMB int

	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "GPU ") {
			colon := strings.IndexByte(line, ':')
			if colon < 0 {
				continue
			}
			rest := strings.TrimSpace(line[colon+1:])
			if idx := strings.Index(rest, "(UUID:"); idx > 0 {
				rest = strings.TrimSpace(rest[:idx])
			}
			if gpuModel == "" && rest != "" {
				gpuModel = normalizeGpuModel(rest)
			}
			gpuCount++
			continue
		}
		if strings.HasPrefix(line, "MIG ") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				prof := fields[1] // e.g. "1g.23gb"
				parts := strings.SplitN(prof, ".", 2)
				if migProfile == "" && parts[0] != "" {
					migProfile = strings.ToLower(parts[0])
				}
				if len(parts) == 2 {
					gbStr := strings.TrimSuffix(strings.ToLower(parts[1]), "gb")
					if gb, err := strconv.Atoi(gbStr); err == nil && gb > 0 {
						vram := gb * 1024
						if migVramMB == 0 || vram < migVramMB {
							migVramMB = vram
						}
					}
				}
			}
			migCount++
		}
	}
	if migCount > 0 {
		model := gpuModel
		if model != "" && migProfile != "" {
			model = model + "-mig-" + migProfile
		}
		return GpuInfo{Model: model, Count: migCount, VramMB: migVramMB}, true
	}
	if gpuCount > 0 {
		return GpuInfo{Model: gpuModel, Count: gpuCount}, true
	}
	return GpuInfo{}, false
}

// probeNvidiaSMI detects attached GPUs or MIG slices via `nvidia-smi`.
func probeNvidiaSMI(ctx context.Context) (GpuInfo, bool) {
	var info GpuInfo
	var ok bool
	if out, err := exec.CommandContext(ctx, "nvidia-smi", "-L").Output(); err == nil {
		info, ok = parseNvidiaSMIL(string(out))
	}
	// Supplement exact per-GPU VRAM via --query-gpu when permitted (non-MIG GPUs).
	cmd := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=name,memory.total", "--format=csv,noheader,nounits")
	if out, err := cmd.Output(); err == nil {
		var model string
		var minVram int
		count := 0
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			parts := strings.SplitN(line, ",", 2)
			if len(parts) != 2 {
				continue
			}
			if model == "" {
				model = normalizeGpuModel(parts[0])
			}
			if vram, err := strconv.Atoi(strings.TrimSpace(parts[1])); err == nil && vram > 0 {
				if minVram == 0 || vram < minVram {
					minVram = vram
				}
			}
			count++
		}
		if !ok && count > 0 {
			return GpuInfo{Model: model, Count: count, VramMB: minVram}, true
		}
		if ok && info.VramMB == 0 && minVram > 0 {
			info.VramMB = minVram
		}
	}
	return info, ok
}

func normalizeGpuModel(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.ReplaceAll(s, " ", "-")
	s = strings.ReplaceAll(s, "_", "-")
	for strings.Contains(s, "--") {
		s = strings.ReplaceAll(s, "--", "-")
	}
	return strings.Trim(s, "-")
}

func checkNvidiaSMILOutput(output string) error {
	info, ok := parseNvidiaSMIL(output)
	if !ok || info.Count <= 0 {
		return errors.New("nvidia-smi returned no GPUs")
	}
	return nil
}

func healthCheckNvidiaSMI(ctx context.Context) error {
	if _, err := exec.LookPath("nvidia-smi"); err != nil {
		return nil // Not a GPU host (e.g., local test mode).
	}
	// Use `nvidia-smi -L` rather than `--query-gpu=memory.used` so unprivileged
	// MIG pods (where memory queries report `[Insufficient Permissions]`) pass.
	cmd := exec.CommandContext(ctx, "nvidia-smi", "-L")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("nvidia-smi health check failed: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return checkNvidiaSMILOutput(string(out))
}

// LocalDirExecutor runs each sandbox inside an isolated directory tree under
// stateDir. Used for development, macOS unit tests, and non-privileged hosts.
type LocalDirExecutor struct {
	stateDir string
	fallback GpuInfo

	mu        sync.RWMutex
	sandboxes map[string]SandboxCreateParams
}

func NewLocalDirExecutor(stateDir string, fallback GpuInfo) *LocalDirExecutor {
	return &LocalDirExecutor{
		stateDir:  stateDir,
		fallback:  fallback,
		sandboxes: make(map[string]SandboxCreateParams),
	}
}

func (e *LocalDirExecutor) Name() string { return "local" }

func (e *LocalDirExecutor) Prepare(_ context.Context) error {
	return os.MkdirAll(filepath.Join(e.stateDir, "sandboxes"), 0o755)
}

func (e *LocalDirExecutor) ProbeGPU(ctx context.Context) GpuInfo {
	if detected, ok := probeNvidiaSMI(ctx); ok {
		return detected
	}
	return e.fallback
}

func (e *LocalDirExecutor) HealthCheckGPU(ctx context.Context) error {
	return healthCheckNvidiaSMI(ctx)
}

func (e *LocalDirExecutor) sandboxRoot(sandboxID string) (string, error) {
	if sandboxID == "" || strings.ContainsAny(sandboxID, "/\\") || sandboxID == "." || sandboxID == ".." {
		return "", errors.New("invalid sandbox id")
	}
	return filepath.Join(e.stateDir, "sandboxes", sandboxID), nil
}

func (e *LocalDirExecutor) CreateSandbox(_ context.Context, params SandboxCreateParams) error {
	root, err := e.sandboxRoot(params.ID)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(root, "workspace"), 0o755); err != nil {
		return err
	}
	e.mu.Lock()
	e.sandboxes[params.ID] = params
	e.mu.Unlock()
	return nil
}

func (e *LocalDirExecutor) DeleteSandbox(_ context.Context, sandboxID string) error {
	root, err := e.sandboxRoot(sandboxID)
	if err != nil {
		return err
	}
	e.mu.Lock()
	delete(e.sandboxes, sandboxID)
	e.mu.Unlock()
	return os.RemoveAll(root)
}

func (e *LocalDirExecutor) resolvePath(sandboxID, reqPath string) (string, error) {
	root, err := e.sandboxRoot(sandboxID)
	if err != nil {
		return "", err
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	cleaned := filepath.Clean("/" + strings.TrimSpace(reqPath))
	if cleaned == "/" {
		cleaned = "/workspace"
	}
	rel := strings.TrimPrefix(cleaned, "/")
	full := filepath.Join(absRoot, rel)
	if full != absRoot && !strings.HasPrefix(full, absRoot+string(os.PathSeparator)) {
		return "", errors.New("path escapes sandbox root")
	}
	return full, nil
}

func (e *LocalDirExecutor) StartExec(ctx context.Context, sandboxID string, req ExecParams) (*RunningProcess, error) {
	if len(req.Command) == 0 {
		return nil, errors.New("command is required")
	}
	e.mu.RLock()
	sbx, ok := e.sandboxes[sandboxID]
	e.mu.RUnlock()
	if !ok {
		return nil, os.ErrNotExist
	}
	workdir := req.Workdir
	if workdir == "" {
		workdir = sbx.Workdir
	}
	if workdir == "" {
		workdir = "/workspace"
	}
	hostWorkdir, err := e.resolvePath(sandboxID, workdir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(hostWorkdir, 0o755); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, req.Command[0], req.Command[1:]...)
	cmd.Dir = hostWorkdir
	cmd.Env = buildSafeChildEnv(sbx.Env, req.Env, sbx.GpuDevices)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &RunningProcess{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		stderr: stderr,
	}, nil
}

func (e *LocalDirExecutor) ReadFile(_ context.Context, sandboxID, reqPath string) ([]byte, error) {
	target, err := e.resolvePath(sandboxID, reqPath)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(target)
}

func (e *LocalDirExecutor) WriteFile(_ context.Context, sandboxID, reqPath string, data []byte, mode os.FileMode) error {
	target, err := e.resolvePath(sandboxID, reqPath)
	if err != nil {
		return err
	}
	if mode == 0 {
		mode = 0o644
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	return os.WriteFile(target, data, mode)
}

func (e *LocalDirExecutor) ExtractArchive(_ context.Context, sandboxID, dest string, r io.Reader, gzipped bool) (int, int64, error) {
	if dest == "" {
		dest = "/workspace"
	}
	baseDir, err := e.resolvePath(sandboxID, dest)
	if err != nil {
		return 0, 0, err
	}
	return extractTarArchive(baseDir, r, gzipped)
}

func buildSafeChildEnv(baseEnv, overrideEnv map[string]string, gpuDevices []int) []string {
	merged := map[string]string{
		"PATH":            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		"HOME":            "/tmp",
		"LANG":            "C.UTF-8",
		"LD_LIBRARY_PATH": "/usr/lib64",
	}
	for k, v := range baseEnv {
		merged[k] = v
	}
	for k, v := range overrideEnv {
		merged[k] = v
	}
	if len(gpuDevices) > 0 {
		parts := make([]string, len(gpuDevices))
		for i, id := range gpuDevices {
			parts[i] = strconv.Itoa(id)
		}
		merged["CUDA_VISIBLE_DEVICES"] = strings.Join(parts, ",")
	}
	out := make([]string, 0, len(merged))
	for k, v := range merged {
		// Never leak gateway/worker tokens into sandbox processes.
		upper := strings.ToUpper(k)
		if strings.HasPrefix(upper, "UCLOUD_GATEWAY_TOKEN") ||
			strings.HasPrefix(upper, "UCLOUD_NODE_CONTROL_TOKEN") ||
			strings.HasPrefix(upper, "UCLOUD_SANDBOX_API_TOKEN") {
			continue
		}
		out = append(out, k+"="+v)
	}
	return out
}

func extractTarArchive(baseDir string, r io.Reader, gzipped bool) (int, int64, error) {
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return 0, 0, err
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return 0, 0, err
	}
	stream := r
	if gzipped {
		gz, err := gzip.NewReader(r)
		if err != nil {
			return 0, 0, fmt.Errorf("invalid gzip archive: %w", err)
		}
		defer gz.Close()
		stream = gz
	}
	tr := tar.NewReader(stream)
	files := 0
	var totalBytes int64
	const maxArchiveBytes int64 = 4 * 1024 * 1024 * 1024 // 4 GiB safety cap

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return files, totalBytes, fmt.Errorf("read tar entry: %w", err)
		}
		cleanName := filepath.Clean(strings.TrimLeft(hdr.Name, "/"))
		if cleanName == "." || cleanName == "" {
			continue
		}
		if strings.HasPrefix(cleanName, "..") || filepath.IsAbs(cleanName) {
			return files, totalBytes, fmt.Errorf("archive entry escapes destination: %q", hdr.Name)
		}
		target := filepath.Join(absBase, cleanName)
		if target != absBase && !strings.HasPrefix(target, absBase+string(os.PathSeparator)) {
			return files, totalBytes, fmt.Errorf("archive entry escapes destination: %q", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return files, totalBytes, err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return files, totalBytes, err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(hdr.Mode)&0o777)
			if err != nil {
				return files, totalBytes, err
			}
			n, copyErr := io.Copy(f, io.LimitReader(tr, maxArchiveBytes-totalBytes+1))
			closeErr := f.Close()
			if copyErr != nil {
				return files, totalBytes, copyErr
			}
			if closeErr != nil {
				return files, totalBytes, closeErr
			}
			totalBytes += n
			if totalBytes > maxArchiveBytes {
				return files, totalBytes, errors.New("archive exceeds maximum extracted size")
			}
			files++
		case tar.TypeSymlink:
			linkTarget := hdr.Linkname
			if filepath.IsAbs(linkTarget) {
				return files, totalBytes, fmt.Errorf("absolute symlink disallowed in archive: %q", hdr.Name)
			}
			resolved := filepath.Clean(filepath.Join(filepath.Dir(target), linkTarget))
			if resolved != absBase && !strings.HasPrefix(resolved, absBase+string(os.PathSeparator)) {
				return files, totalBytes, fmt.Errorf("symlink escapes destination: %q", hdr.Name)
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return files, totalBytes, err
			}
			_ = os.Remove(target)
			if err := os.Symlink(linkTarget, target); err != nil {
				return files, totalBytes, err
			}
		}
	}
	return files, totalBytes, nil
}
