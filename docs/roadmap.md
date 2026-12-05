# Roadmap

Open work only, as of 0.9.75 (2026-10-18). How things work today is in
[architecture.md](architecture.md) and [images.md](images.md); why, in
[decisions.md](decisions.md). Calls that need a decision rather than work are
under [Open decisions](#open-decisions).

## Node daemon (`ucloud-noded`)

- **Create-path tails.** `runsc_create`, storage prepare (`mkfs.xfs` per create) and
  registry commit set node-side create p95 (`runtime/noded/src/`: `create.rs`, `storage.rs`, `registry/`).
- **CPU QoS for background work** (`cpu.idle`/`cpu.weight` for prefetch, publication, offload, cache fill).
- **IPv6 off on relay-egress veths** (`runtime/noded/src/network.rs`).
- **Drop the retired noded flag keys** (`direct_node_front_door`, `direct_node_rust_create/exec/pause`,
  `direct_pause_tier`, `direct_local_model_waits`, `direct_split_memory_backing`,
  `direct_node_standalone_rust`) from deployment files and their true-only check in `config.py`,
  once no rollback to 0.10.0 is possible.

## Admission

- **Drop gateway wake admission** (`wake_admission.py`, `resource_admission.py`); the node admits.

## Writable state and memory

- **Hibernate cost independent of bytes written** (gVisor patch 0008, external filestore);
  today a park after large writes takes tens of seconds (`runtime/gvisor/`, `runtime/noded/src/`).
- **One writable backing:** node-local XFS project quotas and reflink instead of per-sandbox
  ublk, `mkfs.xfs` and the growth poller (`storage_native_*.py`, `runtime/storage_native/`).

## RL state primitives

- **Commit, gateway half:** route, `image_commits` table, reconciler and SDK call on top of the
  existing worker export (`runtime/noded/src/node_lifecycle.rs`, `commit_steps.py`, builder `publish_commit`).
- **Fork and templates:** not started; open questions are partial forks and cross-deployment commits.
- **Node-side hydration:** warm a worker's cache for a planned group before its creates land
  (`environment_backend.py`, new node route).

## Images and chunk store

- **Python off the image data path:** serve toolkits and unconverted EROFS through nydusd, then
  delete `environment_nbd.py`, `environment_cache.py` and the RAFS reader in `environment_rafs.py`.
- **Docker off sandbox workers:** workers no longer use Docker's image store. Left: release the
  `sandbox.docker_quota_image_gb` reservation on fresh workers (the image cache root lives on that
  mount), an explicit FORWARD DROP policy and another `tini` before dockerd can stop, and deleting
  `DockerOverlay2RootfsStore` (`image_rootfs.py`) once builders stop using it.
- **No per-create init copy:** mount `/.ucloud-init` read-only (`runtime/noded/src/guest.rs`).
- **Placement by chunk residency** (`gateway/heartbeats.py`, `placement_choice.py`).
- **S3 outages** still fail commits and fills until S3 recovers (stalls are bounded since 0.9.67).

## Scaling and control plane

- **Cluster create rate:** target ≥ 300 creates/s; ~30/s measured at production's worker cap.
- **Cold start:** ready p50 ~2 min from zero; add image-gated scale-up (`policy.py`, `node_agent.py`).
- **Finish power-of-k:** move wakes to node-gated admission and delete the placement service.
- **Routing errors by type:** catch `RoutingUnavailable` instead of `sqlite3.DatabaseError`
  (`control_plane.py`, `gateway/heartbeats.py`), then drop that base class (kept for 0.10.x).
- **Stateless exec ingress:** add route tokens for events and files. Drop the unused
  `exec_sessions` and `exec_losses` tables once no 0.10.0 process shares the routing schema.
- **Split the single gateway host:** first move heartbeats, quarantine, host locks, build
  history and autoscaler state from host-local files into PostgreSQL.
- **Node-loss timers:** run the observe-only experiment; gaps: no alert on `unavailable`, untimed
  suspensions re-quarantined, occupied never-returning workers need an operator.

## Relay

- **Packet-watcher cost at 500 sandboxes/node** is unmeasured (one NFLOG message per packet).
- **Resource-phase hints, client half:** the SDK still ships `update_resource_phase` and
  verifiers-ucloud `resource_phase_hints`; drop them in their next releases.

## Simplification and verification

Structural cuts to shrink the codebase and daemon count while keeping all core
features and high-concurrency performance:

- **Cut A — Post-Wave-C3 dead Python sweep (done):** Deleted unreachable Python worker
  modules (`upload_archive.py`, `runtime_process.py`, `upload_spool.py`, `local_wait.py`,
  `guest_identity.py`) and stripped dead Python-worker checkpoint/migration/coordinator
  code from `hibernation.py`, `storage_native_migration.py`, and `sandbox.py`.
- **Cut B — Zero-dep Go Store hot-path daemon (`ucloud-stored`, done):** Replaced
  `runtime/chunk_serve/` and the 3 Python Store servers (`chunk_store_node`,
  `package_cache`, `git_proxy`) with one zero-dependency pure-stdlib Go binary
  (`runtime/stored`, `ucloud-stored.service`), leaving low-QPS `chunk_index` in
  one language (`sandboxes/chunk_index.py`).
- **Cut C — Remove Python storage-native middleman on workers (done):** Absorbed
  volume/snapshot orchestration, SQLite WAL v4 journal, local compaction/cache, and
  S3 + OCI Registry snapshot publishers directly into Rust `ucloud-noded`
  (`runtime/noded/src/storage/`, talking directly to `uvm-ublk-daemon`), eliminating
  `ucloud-storage-native.service` and ~6.5k LOC of privileged Python worker code.
- **Adopt standard libraries over hand-rolled plumbing:**
  - *Python gateway:* Replace hand-rolled HTTP routing/validation (`http_server.py`,
    `control_plane.py`, `gateway/request_parsing.py`) with a standard router + Pydantic
    (or `aiohttp.web`); `ucloud-gatewayd` already carries the hot data plane.
  - *Rust `runtime/noded`:* Adopt `axum`, `reqwest`/`oci-client`, and `tar`/`flate2` to
    replace hand-rolled raw-`hyper` routing, OCI client (`oci.rs`), and archive plumbing
    (`files_front.rs`, `upload_archive.rs`).
  - *Single-source wire schema:* Derive/share `SandboxSpec` and request schemas across
    Python and Rust instead of maintaining twin validators (`sandbox.py` vs
    `runtime/noded/src/registry/spec.rs`).
- **Verification-backed minimal core (`routing.py`, `policy.py`, `node_lifecycle.rs`, `storage/`):**
  - *VF-1 — Storage-native exhaustive verification (done):* Extracted single-source-of-truth
    pure transition & reconciliation table (`runtime/noded/src/storage/transitions.rs`) used by
    both `StorageEngine` and a zero-dep exhaustive BFS model checker (`storage/verify.rs`)
    proving P3/P5/P6 (exclusive ownership, publication supersession, capacity/device caps,
    and universal crash-recovery liveness across all 15 states), plus an 8-state real-SQLite
    mid-transition crash matrix and AWS SigV4 golden vectors (caught and fixed a latent
    `Releasing` reconciliation bug on `Published` volumes).
  - *VF-2 — Distributed Gateway ↔ Worker protocol model checker (done):* Zero-dep exhaustive
    BFS + reverse-BFS model checker (`runtime/noded/tests/distributed_protocol_verify.rs`,
    136,537 reachable states, 636,254 transitions) proving P1, P2, P4, and P6 across two workers,
    Gateway fences, unreliable/reordering/duplicating network, crashes/reboots, cross-worker
    migration, and two-phase S3 GC — with 5 non-vacuity negative proofs and cross-language
    trace-replay contract tests (`tests/test_distributed_protocol_traces.py`). Caught and fixed a
    real 11-step P1 split-brain race in `sandboxes/routing.py` (`route_update_is_current`) where a
    same-epoch delayed `parked` heartbeat could regress an in-flight `waking` route back to
    `parked`.
  - *VF-3 — PostgreSQL `RoutingStore` + S3 GC stateful property suite (done):* Hypothesis
    `RuleBasedStateMachine` and end-to-end boundary contract tests
    (`tests/test_postgres_stateful_verification.py`, `TEST_TIER = "contract"`) driving real
    PostgreSQL `RoutingStore`, `LifecycleCommitter`, and two-phase `storage_native_s3_gc`
    across creates, S3 parks, waking fences, stale RPC/heartbeat replays, detach/migrations,
    reboot retirements, delete fencing, and GC mark-and-sweep revalidation. Caught and fixed a
    sister waking-regression bug in `sandboxes/routing_transitions.py`
    (`plan_sandbox_state_transition`) where a delayed/replayed same-epoch `ParkReply` RPC
    could still regress an in-flight `waking` route back to `parked`.
  - *VF-4 — Autoscaler & drain safety (P7) + state-machine simplification pass (done):*
    Hypothesis property & closed-loop convergence verification over `sandboxes/policy.py`
    (`tests/test_policy_verification.py`, proving occupied-node preservation, stop/create
    caps, soft-drain exclusivity & demand release, and burst/drain convergence; caught and
    fixed two real `policy.py` conflicts where a retiring empty node could be both stopped
    and soft-drained, or both selected and cleared in the same cycle), plus four structural
    state simplifications:
    1. Gateway-owned monotonic `route_epoch` + worker `X-UCloud-Expected-Node-Epoch` RPC
       fencing (`create.rs`, `lifecycle_front.rs`, `gateway/create.py`, `gateway/sandbox_proxy.py`);
    2. Deleted the 6-phase `sandbox_migrations` journal (`planned → prepared → staged → routed
       → activated → complete`) and 5 redundant worker migration RPCs (`migration/{prepare,
       activate,finalize,abort,abort-import}`), replacing all cross-worker relocations with
       stateless **Detach → Import (`/v1/migrations/import`) → Atomic `claim_detached_sandbox`**
       (keeping the unused `sandbox_migrations` table in `routing_schema.sql` for zero-downtime
       rolling upgrades);
    3. Dead route states removed (`CANONICAL_ROUTE_STATES`);
    4. Dead `VolumeState::Sealing` / `freeze_and_seal` / duplicate `ReconcileDecision` branches
       removed from `runtime/noded/src/storage/` and re-proved in `storage/verify.rs`.

## Open decisions

- **Second store node (deferred):** removes the ~1.5 h cache-refill window after a loss, at a monthly cost; revisit only if that refill window violates training SLOs.

### Decided (2026-11-27)

- **Single memory mode:** standardize on swappable RAM-backed (`direct_ram_memory_backing`) and delete file-active (`direct_reflink_memory_restore` is removed).
- **No legacy OCI pulls on sandbox workers:** workers attach immutable chunk-store environments only; Docker/OCI pulls stay on builders.
- **Turn on `sandbox.direct_node_rust_admission`** once its two benchmark gates pass, then delete the Python admission ledger.
- **Retire relay-driven park and wake** (`guest_relay_url` + node-local model waits replace it).
- **Registry disk guard on shared drives:** `registry_disk_guard_enabled: false` disables `statvfs` percentage refusal on shared drives.
