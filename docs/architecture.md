# Architecture

Sandboxes runs untrusted agent workloads in gVisor containers across an autoscaled VM pool. One gateway host owns routing, placement, and scaling; each worker VM runs a standalone Rust daemon (`ucloud-noded`) that owns its live sandboxes, local journals, and writable storage.

<p align="center">
  <img src="assets/architecture.svg" alt="Sandboxes architecture" width="900">
</p>

For HTTP endpoints see [api.md](api.md); for deployment and recovery see [operations.md](operations.md); for all config keys run `uv run sandboxes sample-config` or read [config.py](../sandboxes/config.py).

## Components

| Host | Processes | Role |
|---|---|---|
| **Gateway host** | `ucloud-gatewayd` (Go), Python gateway API, placement worker, model relay, autoscaler, OCI registry, PostgreSQL 18 | Public API, routing & generation authority, placement queue, VM scaling, model-wait relay |
| **Sandbox workers** | `ucloud-noded` (Rust, with embedded storage engine), `uvm-ublk-daemon`, `nydusd` / environment I/O, `runsc` | Local admission, sandbox lifecycle, exec/files, writable block volumes, checkpoint & S3 snapshot publication |
| **Store node** | `ucloud-stored` (Go), optional `ucloud-chunk-index` | Content-addressed RAFS chunk cache in front of S3, package cache, GitHub git proxy |
| **Builders** | `builder_agent.py`, Docker / BuildKit | On-demand Dockerfile builds converted into chunk-store images |

## Request lifecycle

- **Create (`POST /v1/sandboxes`).** The gateway validates the spec, resolves the image to an immutable root, enqueues a durable placement command, picks a worker via power-of-k sampling (`k = 3`, with an in-flight overlay), and atomically allocates `(generation, operation_id, route_epoch)` in PostgreSQL before calling the worker. Definite rejections retry on another worker with a new generation; ambiguous timeouts keep the same incarnation for idempotent retry.
- **Exec, jobs, and files.** Routed directly to the owning worker (waking a parked sandbox first). Exec sessions carry an HMAC-signed routing prefix so follow-up polls, stdin, and signals route via heartbeats without hitting PostgreSQL. Managed-process status and logs are read from host-visible files rather than polling inside the guest.
- **Park & wake.** A sandbox can pause in place (`runsc pause`, milliseconds) or checkpoint to local disk / S3 (`park`). Managed agents waiting on model calls via the relay pause cheaply and wake when responses arrive. Wakes restore locally when the owning worker has headroom.
- **Cross-worker relocation (Detach → Import → Claim).** When a published parked sandbox moves (e.g., soft-drain or wake onto another worker), there is no multi-phase migration journal: the gateway publishes and detaches the source (`attached → detaching → detached`), calls `POST /v1/migrations/import` on the destination, and atomically claims the route (`claim_detached_sandbox`, bumping `route_epoch` and moving `detached → attached` in one CAS).
- **Delete (`DELETE /v1/sandboxes/<id>`).** Records a durable `delete_operation_id` first, then sends a generation-fenced delete to the worker. Workers keep generation tombstones so delayed creates can never resurrect a deleted incarnation.

## Images & chunk store

A sandbox root is a **signed environment**: an Ed25519-signed manifest referencing read-only filesystem components (base image plus optional toolkits) and container process config.

- **RAFS v6 (chunk store):** Deduplicated 256 KiB chunks stored in S3 and served through `ucloud-stored` to `nydusd` on workers. Workers verify manifest signatures and every chunk digest after decompression; S3 and the store node are untrusted.
- **EROFS (registry):** Used for toolkits and legacy EROFS images, served from the managed OCI registry.
- **Image index & recipes:** Named training images resolve from the gateway image index to either **prepared** chunk-store images (ready immediately) or **recipes** built on demand (in a sandbox build or on autoscaled BuildKit builders) and cached by content hash.

## State authority & fencing invariants

Every fact has one authority: PostgreSQL owns routes, generations, placement queue, and relay state; each worker's local SQLite WAL owns its live registrations, tombstones, and storage volumes; heartbeats only observe.

1. **Monotonic identity.** `(sandbox_id, generation)` is never reused; `route_epoch` increments monotonically on every ownership transfer.
2. **RPC boot fencing.** Gateway RPCs carry `X-UCloud-Expected-Node-Epoch`; `ucloud-noded` rejects stale-boot calls with `409 node_epoch_mismatch`.
3. **Intent before effect.** State intent commits before any RPC; no network call runs inside a DB transaction.
4. **Silence is never loss.** Stale heartbeats make a worker unschedulable (`503`), never deleted. Only a verified reboot (`node_epoch` change), terminal provider loss, or an acknowledged empty drain handshake retires ownership.
5. **Node-side resource admission.** `cpus`, `memory_mb`, and `disk_mb` are sandbox limits. Disk claims are hard and additive; memory admission uses live host metrics + an in-flight transition ledger.

## Formal verification

Core state machines are checked automatically in CI:

- **VF-1 (`runtime/noded/src/storage/verify.rs`):** Exhaustive BFS model checker over the pure Rust storage transition table (`transitions.rs`) plus mid-transition SQLite crash matrix.
- **VF-2 (`runtime/noded/tests/distributed_protocol_verify.rs` & `tests/test_distributed_protocol_traces.py`):** Exhaustive BFS/reverse-BFS distributed protocol checker across two workers, gateway fences, unreliable network, crashes, relocations, and two-phase S3 GC, replayed against Python `RoutingStore`.
- **VF-3 (`tests/test_postgres_stateful_verification.py`):** Hypothesis `RuleBasedStateMachine` driving real PostgreSQL `RoutingStore`, lifecycle commits, and S3 GC.
- **VF-4 (`tests/test_policy_verification.py`):** Hypothesis property & closed-loop convergence tests over autoscaler and soft-drain policy (`sandboxes/policy.py`).

## Isolation boundary

Sandboxes run under patched `runsc` (gVisor) inside isolated network namespaces with NAT blocking the host and all RFC1918/link-local/loopback ranges. Explicit relay holes (`sandbox.network_relays`) expose only configured endpoints (such as the model relay). Workloads are untrusted; gateway, worker hosts, and private networks are trusted.
