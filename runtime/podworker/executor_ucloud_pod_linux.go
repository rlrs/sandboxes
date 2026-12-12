//go:build linux

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// UCloudPodExecutor encapsulates SDU UCloud container pod quirks verified in
// Phase 0:
//   - No /dev/kvm, /dev/fuse, /dev/ublk-control, /dev/net/tun, or root CAP_SYS_ADMIN.
//   - Host NVIDIA userspace libraries live in /usr/lib64 alongside /usr/bin/nvidia-smi.
//   - Kubernetes masks /proc/kcore & /proc/acpi, so `mount -t proc` fails inside
//     an unprivileged user namespace; `mount --rbind --make-rslave /proc` succeeds.
//   - Each sandbox runs as `nobody` inside `unshare -Urmn` (or `-Urm` when direct
//     egress is allowed) + `pivot_root` + `setpriv --no-new-privs`, blocking access
//     to /work and host files while keeping full CUDA/B200 access.
type UCloudPodExecutor struct {
	*LocalDirExecutor
	useUserNS bool
}

func NewUCloudPodExecutor(stateDir string, fallback GpuInfo) *UCloudPodExecutor {
	_, err := exec.LookPath("unshare")
	return &UCloudPodExecutor{
		LocalDirExecutor: NewLocalDirExecutor(stateDir, fallback),
		useUserNS:        err == nil,
	}
}

func (e *UCloudPodExecutor) Name() string { return "ucloud-pod" }

func (e *UCloudPodExecutor) Prepare(ctx context.Context) error {
	if err := e.LocalDirExecutor.Prepare(ctx); err != nil {
		return err
	}
	// Best-effort hardening inside a UCloud terminal-ubuntu pod:
	// strip passwordless sudo for the default ucloud user if running as root,
	// and restrict /work so unprivileged sandbox processes cannot read project data.
	if os.Geteuid() == 0 {
		if entries, err := os.ReadDir("/etc/sudoers.d"); err == nil {
			for _, ent := range entries {
				if strings.Contains(strings.ToLower(ent.Name()), "ucloud") {
					_ = os.Remove(filepath.Join("/etc/sudoers.d", ent.Name()))
				}
			}
		}
		if info, err := os.Stat("/work"); err == nil && info.IsDir() {
			_ = os.Chmod("/work", 0o700)
		}
	}
	return nil
}

func (e *UCloudPodExecutor) CreateSandbox(ctx context.Context, params SandboxCreateParams) error {
	if err := e.LocalDirExecutor.CreateSandbox(ctx, params); err != nil {
		return err
	}
	root, err := e.sandboxRoot(params.ID)
	if err != nil {
		return err
	}
	for _, sub := range []string{"tmp", "dev", "proc", "sys", "usr", "lib", "lib64", "bin", "sbin", "etc", ".old_root"} {
		_ = os.MkdirAll(filepath.Join(root, sub), 0o755)
	}
	_ = os.Chmod(filepath.Join(root, "tmp"), 0o1777)
	return nil
}

func (e *UCloudPodExecutor) StartExec(ctx context.Context, sandboxID string, req ExecParams) (*RunningProcess, error) {
	if !e.useUserNS {
		return e.LocalDirExecutor.StartExec(ctx, sandboxID, req)
	}
	if len(req.Command) == 0 {
		return nil, fmt.Errorf("command is required")
	}
	e.mu.RLock()
	sbx, ok := e.sandboxes[sandboxID]
	e.mu.RUnlock()
	if !ok {
		return nil, os.ErrNotExist
	}
	root, err := e.sandboxRoot(sandboxID)
	if err != nil {
		return nil, err
	}
	workdir := req.Workdir
	if workdir == "" {
		workdir = sbx.Workdir
	}
	if workdir == "" {
		workdir = "/workspace"
	}

	// Build the Phase 0 verified unprivileged userns + pivot_root launch script.
	// Secrets are never passed via argv; only sandbox path and command arguments
	// are forwarded.
	unshareFlags := "-Urmn"
	if sbx.AllowEgress {
		unshareFlags = "-Urm"
	}
	launchScript := `
set -eu
ROOT="$1"
WORKDIR="$2"
shift 2
mount --make-rprivate /
mount --bind "$ROOT" "$ROOT"
for d in usr lib lib64 bin sbin etc; do
  if [ -L "/$d" ]; then
    rm -rf "$ROOT/$d"
    ln -snf "$(readlink "/$d")" "$ROOT/$d"
  elif [ -d "/$d" ]; then
    mkdir -p "$ROOT/$d"
    mount --rbind --make-rslave "/$d" "$ROOT/$d" 2>/dev/null || true
  fi
done
mount --rbind --make-rslave /proc "$ROOT/proc"
mount --rbind --make-rslave /dev "$ROOT/dev"
if [ -d /dev/shm ]; then
  mkdir -p "$ROOT/dev/shm"
  mount --rbind --make-rslave /dev/shm "$ROOT/dev/shm" 2>/dev/null || true
fi
mkdir -p "$ROOT/.old_root" "$ROOT$WORKDIR"
cd "$ROOT"
pivot_root . .old_root
umount -l /.old_root 2>/dev/null || true
cd "$WORKDIR"
if command -v setpriv >/dev/null 2>&1; then
  exec setpriv --no-new-privs "$@"
fi
exec "$@"
`
	args := []string{unshareFlags, "/bin/sh", "-c", launchScript, "podworker-exec", root, workdir}
	args = append(args, req.Command...)

	var cmd *exec.Cmd
	if os.Geteuid() == 0 {
		if _, err := exec.LookPath("setpriv"); err == nil {
			spArgs := append([]string{"--reuid=65534", "--regid=65534", "--clear-groups", "unshare"}, args...)
			cmd = exec.CommandContext(ctx, "setpriv", spArgs...)
		} else {
			cmd = exec.CommandContext(ctx, "unshare", args...)
		}
	} else {
		cmd = exec.CommandContext(ctx, "unshare", args...)
	}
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

func defaultExecutor(stateDir string, fallback GpuInfo) Executor {
	return NewUCloudPodExecutor(stateDir, fallback)
}
