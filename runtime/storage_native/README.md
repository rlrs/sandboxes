# Storage block backend (`uvm-ublk-daemon`)

This directory builds the virtual block device daemon (`uvm-ublk-daemon`) used by `ucloud-noded` to back each sandbox's writable disk.

- **Upstream source:** AgentEnv `v0.2.2`, commit `771ea55ca80abbfacc85e716ec91c40e82b3398b` (MIT license).
- **Patches applied (9):** streaming compacted snapshot export, exclusive delete on pooled devices, owner checks, premerged layer checks, idle device reuse, jemalloc allocator, writable format version check (`hybrid_upper_sub_version: 2`), and read-ahead control (`posix_fadvise`).

## Build

Run this on Linux with a stable Rust toolchain and a clean AgentEnv checkout at the pinned commit:

```bash
./build_pinned.sh /path/to/AgentENV /path/to/artifacts
```

The script outputs the `uvm-ublk-daemon` binary, license file, and a schema-3 manifest with SHA-256 checksums. Release packaging and VM setup verify this manifest before installing.

## Runtime notes

- Keep `--global-config` (`remote-blocks`) and `--resize-global-config` (`resize-blocks`) in separate directories, with background download disabled.
- Snapshot compaction, local caching, and S3/registry uploads run inside `ucloud-noded` (`runtime/noded/src/storage/`).
