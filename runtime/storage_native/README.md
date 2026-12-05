# Pinned storage-native backend (`uvm-ublk-daemon`)

Builds the pinned AgentEnv ublk/OverlayBD block backend used by `ucloud-noded`'s embedded storage engine.

- **Upstream pin:** AgentEnv `v0.2.2`, commit `771ea55ca80abbfacc85e716ec91c40e82b3398b` (MIT).
- **Patches applied (9):** streaming dense export, pooled exclusive delete, owner identity & transitions, premerged identity, device reuse, jemalloc, hybrid-upper upgrade compatibility (`hybrid_upper_sub_version: 2`), and positioned read advice.

## Build

On Linux with a stable Rust toolchain and a clean checkout at the pinned commit:

```bash
./build_pinned.sh /path/to/AgentENV /path/to/artifacts
```

Outputs a content-addressed `uvm-ublk-daemon` binary, license file, and schema-3 build manifest verified by both release packaging and VM init.

## Runtime notes

- Requires isolated `--global-config` (`remote-blocks`) and `--resize-global-config` (`resize-blocks`) directories with background download disabled.
- Compaction, local cache, and S3/OCI snapshot publishing are managed directly by `ucloud-noded` (`runtime/noded/src/storage/`).
