# Patched gVisor runtime (`runsc`)

This directory builds the patched gVisor `runsc` binary and helper executables used by `ucloud-noded` to run isolated containers.

- **Upstream source:** gVisor `release-20261207.4`, commit `45c1d7d9be43d6c6f93656c5abe3b507d6073f59`.
- **Patches (`20261207/`):**
  1. `0001-ucloud-hibernation.patch` — external memory files, quota-tracked memory directories, two-phase checkpoint capture, bounded CPU burst on restore, and paused restore handoff
  2. `0002-ucloud-default-acl-umask.patch` — fixes default ACL and umask permissions (upstream issue #13688)
  3. `0003-ucloud-abort-hibernation.patch` — recovers cleanly if a checkpoint capture is aborted
  4. `0004-ucloud-erofs-filestore.patch` — fixes file descriptor passing for EROFS root filesystems
  5. `0005-ucloud-ram-application-memory.patch` — stores live guest memory in swappable host RAM
  6. `0006-ucloud-reflink-application-memory.patch` — supports XFS copy-on-write (`reflink`) restore for file-backed checkpoints

## Build

Run this on Linux (with Bazel 9.3.3) using a clean gVisor checkout on local disk:

```bash
sudo ./build_pinned.sh /path/to/gvisor /path/to/artifacts
```

The output directory contains `runsc`, `build-manifest.json`, and helper binaries in `gvisor-bin/`. Keep the whole directory together because VM setup and checkpoint compatibility checks verify the SHA-256 hash of every file.

## Focused tests

```bash
bazel test //pkg/sentry/pgalloc:pgalloc_test //runsc/boot:boot_test \
  //runsc/cmd:cmd_test //pkg/sentry/fsimpl/tmpfs:tmpfs_test
```
