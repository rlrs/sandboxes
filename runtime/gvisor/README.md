# Patched gVisor runtime (`runsc`)

This directory builds the patched gVisor `runsc` binary and helper executables used by `ucloud-noded` to run isolated containers.

- **Upstream source:** gVisor `20260817.0`, commit `50e1502a95d36ad2faf2c7ef33b8bf21fe975293`.
- **Patches (`20260817/`):**
  1. `0001-ucloud-hibernation.patch` — external memory files, quota-tracked memory directories, two-phase checkpoint capture, bounded CPU burst on restore, and paused restore handoff
  2. `0002-ucloud-default-acl-umask.patch` — fixes default ACL and umask permissions (upstream issue #13688)
  3. `0003-ucloud-release-detached-mounts.patch` — opens the sentry binary in the host mount namespace and disables the automatic cgroup CPU watcher so detached mounts are released
  4. `0004-ucloud-abort-hibernation.patch` — recovers cleanly if a checkpoint capture is aborted
  5. `0005-ucloud-erofs-filestore.patch` — fixes file descriptor passing for EROFS root filesystems
  6. `0006-ucloud-ram-application-memory.patch` — stores live guest memory in swappable host RAM
  7. `0007-ucloud-reflink-application-memory.patch` — supports XFS copy-on-write (`reflink`) restore for file-backed checkpoints

## Build

Run this on Linux (Ubuntu 26.04 with Bazel 8.3.1) using a clean gVisor checkout on local disk:

```bash
sudo ./build_pinned.sh /path/to/gvisor /path/to/artifacts
```

The output directory contains `runsc`, `build-manifest.json`, and helper binaries in `gvisor-bin/`. Keep the whole directory together because VM setup and checkpoint compatibility checks verify the SHA-256 hash of every file.

## Focused tests

```bash
bazel test //pkg/sentry/pgalloc:pgalloc_test //runsc/boot:boot_test \
  //runsc/cmd:cmd_test //pkg/sentry/fsimpl/tmpfs:tmpfs_test
```
