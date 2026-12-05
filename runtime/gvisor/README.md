# Pinned gVisor runtime (`runsc`)

Builds the patched `runsc` binary and companion executables used by `ucloud-noded`.

- **Upstream pin:** gVisor `20260817.0`, commit `50e1502a95d36ad2faf2c7ef33b8bf21fe975293`.
- **Patches (`20260817/`):**
  1. `0001-ucloud-hibernation.patch` — external memory backing, quota memory dirs, two-phase capture, bounded restore burst, paused restore handoff
  2. `0002-ucloud-default-acl-umask.patch` — default ACL / umask fix (upstream #13688)
  3. `0003-ucloud-release-detached-mounts.patch` — host-namespace sentry exec FD & cgroup CPU watcher fix
  4. `0004-ucloud-abort-hibernation.patch` — capture-abort recovery
  5. `0005-ucloud-erofs-filestore.patch` — root EROFS filestore FD donation
  6. `0006-ucloud-ram-application-memory.patch` — swappable RAM-active application memory
  7. `0007-ucloud-reflink-application-memory.patch` — XFS reflink restore support

## Build

On Linux (Ubuntu 26.04 with Bazel 8.3.1 and a clean checkout on local disk):

```bash
sudo ./build_pinned.sh /path/to/gvisor /path/to/artifacts
```

Outputs `runsc`, `build-manifest.json`, and `gvisor-bin/` companions. Keep the directory intact — both VM init and checkpoint compatibility fingerprints attest all companion hashes.

## Focused tests

```bash
bazel test //pkg/sentry/pgalloc:pgalloc_test //runsc/boot:boot_test \
  //runsc/cmd:cmd_test //pkg/sentry/fsimpl/tmpfs:tmpfs_test
```
