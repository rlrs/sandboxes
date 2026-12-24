# Architecture

The service runs untrusted code in gVisor containers on a pool of worker VMs. One gateway host receives client requests, decides which worker runs each sandbox, and scales the VM pool. Each worker VM runs `ucloud-noded` (a Rust daemon) that manages the sandboxes and disks on that machine.

<p align="center">
  <img src="assets/architecture.svg" alt="Sandboxes architecture" width="900">
</p>

See [api.md](api.md) for HTTP endpoints and [operations.md](operations.md) for deployment and recovery. Run `uv run sandboxes sample-config` or read [config.py](../sandboxes/config.py) for all configuration options.

See [Sandbox density for RL workloads](sandbox-density.md) for capacity estimates and the staging benchmark plan.

## Components

| Host | Programs | Responsibility |
|---|---|---|
| **Gateway host** | `ucloud-gatewayd` (Go), Python gateway API, placement worker, model relay, autoscaler, OCI container registry, PostgreSQL 18 | Serves the HTTP API, stores sandbox routes and queues in PostgreSQL, relays model calls, terminates worker reverse/forward tunnels, and scales worker and builder pools |
| **Sandbox workers** | `ucloud-noded` (Rust), `uvm-ublk-daemon` (virtual block disks), `nydusd` (read-only image mounts), `runsc` (gVisor) | Checks local CPU/memory/disk capacity, runs sandboxes and commands, manages writable disks, and saves snapshots to S3 |
| **GPU container / HPC workers** | `ucloud-podworker` (Go) | Runs dedicated GPU sandboxes (`gpu-v1`) or serverless `gpu_jobs` inside unprivileged Linux container/HPC allocations without `kvm`/`ublk`/`fuse` |
| **Store node** | `ucloud-stored` (Go), optional `ucloud-chunk-index` | Caches 256 KiB image blocks from S3 for workers, caches build packages, and proxies GitHub clones for builds |
| **Builders** | `builder_agent.py`, Docker / BuildKit | Builds Dockerfiles on demand and converts them into block-based images in S3 |

## Request flow

- **Create (`POST /v1/sandboxes`).** The gateway validates the request, resolves the image, and queues the create in PostgreSQL. It samples three ready workers and tracks in-flight creates when choosing the best fit. Before dispatch it saves the worker, generation, and operation ID. A definite rejection allows a new generation elsewhere. After a timeout, retries stay on the same worker and generation, even if a later image check fails. The gateway checks the worker’s receipt against the assignment before confirming it.
- **Group create (`POST /v1/sandboxes:batch`).** Members follow the same create and retry rules. Each worker gets one image check and parallel member requests. The gateway batches assignments and confirmations in separate transactions per worker. It records pending demand for unplaced members only while the group is active. Deleting the group also clears demand for unrouted members.
- **Commands, jobs, and files.** The gateway forwards command execution (`exec`), managed background jobs, and file transfers to the worker that owns the sandbox. If the sandbox is parked, the gateway wakes it first. Each `exec` session ID includes a signed token identifying its worker, so follow-up log reads and signals route straight to that worker without querying PostgreSQL. The worker reads managed-job status and logs from host files instead of running commands inside the sandbox.
- **Park and wake.** A worker can pause a sandbox in memory (`runsc pause`) or save its memory and writable disk to local disk or S3. During a model request through the relay, the worker can pause or park the sandbox and wake it when the response arrives. The worker records a sandbox as parked only after releasing its workspace. On restart it uses the lifecycle and storage journals to finish or roll back interrupted operations before serving requests.
- **Moving a parked sandbox to another worker.** To move a sandbox (during a drain or when the original worker is full), the gateway does not use a multi-step migration database. Instead, it runs three steps:
  1. **Detach:** ensure the sandbox snapshot is uploaded to S3, evict the local copy from the old worker, and mark the route as `detached` in PostgreSQL.
  2. **Import:** call `POST /v1/migrations/import` on the new worker so it prepares to read the S3 snapshot.
  3. **Claim:** run one atomic compare-and-swap update in PostgreSQL (`claim_detached_sandbox`) that attaches the route to the new worker and increments `route_epoch` (a counter for ownership transfers).
- **Delete (`DELETE /v1/sandboxes/<id>`).** The gateway saves a `delete_operation_id` on the route in PostgreSQL, then sends a delete request tagged with the sandbox's `generation` to the worker. The worker records the deleted generation in its local SQLite database (a tombstone) so a delayed create request for an older generation cannot recreate the sandbox.

## Images and block storage

A sandbox root filesystem is described by a signed manifest (signed with an Ed25519 key). The manifest lists read-only filesystem layers (a base image plus optional toolkits) and process settings such as environment variables and working directory.

- **Chunk store (RAFS v6):** Images are split into deduplicated 256 KiB blocks stored in S3. Workers mount these images through `nydusd` and read blocks from `ucloud-stored`. Workers verify the manifest signature and the SHA-256 hash of every block after decompression, so neither S3 nor the store node needs to be trusted.
- **Registry layers (EROFS):** Toolkits and older EROFS images are stored as blobs in the gateway's OCI registry.
- **Image index and recipes:** Training workloads can ask for images by name. The gateway image index maps each name either to a pre-built image in the chunk store or to a build recipe (Dockerfile and context) that the service builds on demand and caches by input hash.

## Ownership and safety rules

Each piece of state has one source of truth. PostgreSQL owns sandbox routes, generation counters, the placement queue, and model-relay state. Each worker's local SQLite database owns the sandboxes and disks currently on that machine. Worker heartbeats only report status; they never create or move ownership on their own.

1. **Unique sandbox versions.** A `(sandbox_id, generation)` pair is never reused, even after deletion. `route_epoch` increases every time a sandbox moves to a new worker.
2. **Boot checks on worker RPCs.** Each worker generates a unique `node_epoch` when it starts. The gateway sends `X-UCloud-Expected-Node-Epoch` on worker requests. If the worker rebooted, `ucloud-noded` rejects the stale request with HTTP `409` (`node_epoch_mismatch`).
3. **Write intent before network calls.** The gateway saves state changes to PostgreSQL before calling a worker, and never holds a database transaction open during a network call.
4. **Missing heartbeats do not delete sandboxes.** If a worker stops sending heartbeats, the gateway stops placing new sandboxes on it and returns retryable HTTP `503` errors for its sandboxes. Ownership only ends when the worker reports a new `node_epoch` (reboot), the cloud provider confirms the VM is gone, or the worker acknowledges an empty drain.
5. **Worker resource checks.** `cpus`, `memory_mb`, and `disk_mb` are enforced limits. The worker reserves the full `disk_mb` for every sandbox (no disk overcommit). For memory, shared sandboxes check current free memory and swap plus estimated memory needed by creates and wakes currently in progress.
6. **Dedicated sandboxes (`resource_class: "dedicated"`).** Dedicated sandboxes run on workers with the `dedicated-resources-v1` capability (and dedicated-only pools add `dedicated-only-v1` so shared sandboxes never land on them). `ucloud-noded` reserves whole physical CPU cores (including every hardware thread on each core) for host daemons, pins each dedicated sandbox to exclusive whole physical cores through `cpuset.cpus` without CPU throttling, reserves its full `memory_mb` with swap disabled, and excludes it from automatic pause and reclaim. Set `dedicated_sandbox.max_sandboxes_per_node = 1` to allow at most one sandbox per dedicated VM. Worker heartbeats also report host CPU steal (`cpu_steal_percent`) so benchmark harnesses can detect hypervisor interference.
7. **GPU sandboxes and multi-provider pools (`pools`).** Named pools in `deployment.json` can mix independent cloud/HPC providers alongside the primary CPU pool. GPU workers advertise `gpu-v1`, `gpu-only-v1` (preventing CPU sandboxes from landing on GPU nodes), `gpu-model:<model>`, and `ucloud-sandboxes/gpu-{model,count,vram-mb}` labels, with hard non-overcommitted CPU/RAM/GPU admission and `parkable: false`. `ucloud-gatewayd` supports three worker transports on its loopback proxy (`--tunnel-proxy-listen 127.0.0.1:18091`): direct private HTTP (VMs), outbound `HTTP/1.1 Upgrade` reverse tunnels (`/v1/worker-tunnel` → `/tunnel/<node_id>`, for NATted GPU containers such as SDU UCloud), and gateway-initiated SOCKS5 forward tunnels (`/forward/<site>/<host>:<port>` + inward `GET /v1/heartbeat` polling, for air-gapped HPC compute nodes such as JSC JUPITER that have no outbound internet). Bounded batch GPU runs from CPU sandboxes can also target pooled `gpu_job_worker` nodes through the durable `/v1/gpu-jobs` queue (`gpu-run`).

### Canceling an autoscaler drain

The autoscaler records a fresh token for each drain before contacting the
worker. A cancellation can arrive even if the drain never did. An open
worker persists and acknowledges the cancellation, then rejects a late
drain with that token while it remains the most recent cancellation.
Only the matching token can reopen a draining worker. The autoscaler waits
for an explicit cancellation acknowledgement before retiring the intent.
A subsequent idle shutdown requires a fresh drain and an empty heartbeat
with the new token and matching activity epoch.

## Automated verification

CI runs four verification suites on the core state machines:

- **Worker storage (`runtime/noded/src/storage/verify.rs`):** Checks every reachable state of the Rust storage state machine and tests crash recovery against real SQLite databases.
- **Gateway and worker protocol (`runtime/noded/tests/distributed_protocol_verify.rs`, `tests/test_distributed_protocol_traces.py`):** Exhaustively tests two workers, gateway ownership rules, dropped or reordered messages, crashes, reboots, relocations, and S3 garbage collection. Replays recorded traces against Python `RoutingStore` to verify both languages agree.
- **PostgreSQL routing (`tests/test_postgres_stateful_verification.py`):** Runs randomized sequences of creates, parks, wakes, relocations, stale heartbeats, deletes, and S3 garbage collection against a real PostgreSQL database.
- **Autoscaler policy (`tests/test_policy_verification.py`):** Runs randomized fleet scenarios and multi-step simulations against `sandboxes/policy.py` to verify scaling limits, drain rules, and occupied-node protection.

## Isolation boundary

Sandboxes run inside patched gVisor (`runsc`) containers with isolated network namespaces. Host firewall rules block sandboxes from reaching the worker host and all private IP ranges (`10.0.0.0/8`, `100.64.0.0/10`, `172.16.0.0/12`, `192.168.0.0/16`, link-local, and loopback). Only endpoints explicitly listed in `sandbox.network_relays` (such as the model relay) are reachable through a worker-managed virtual address. Code inside sandboxes is untrusted; the gateway host, worker hosts, and private network are trusted.
