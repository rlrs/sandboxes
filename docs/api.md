# HTTP API

The gateway is the only public HTTP surface. For typed request/response models, use [ucloud-sandboxes-sdk](https://github.com/rlrs/ucloud-sandboxes-sdk).

## Authentication

Every route except `/healthz` requires a token via `X-UCloud-Sandbox-Token: <key>` (preferred, since some proxies strip `Authorization`) or `Authorization: Bearer <key>`.

| Scope | Token | Access |
|---|---|---|
| **SDK** | `sandbox-api-token` | Public sandbox, exec, job, file, image, and capacity routes |
| **Op** | `gateway-token` | All gateway routes (operators, autoscaler, model relay) |
| **Heartbeat** | `heartbeat-token` | `POST /v1/nodes/heartbeat` only |

Workers expose internal lifecycle routes behind `node-control-token` (gateway only).

## Endpoints

All bodies are JSON unless noted.

| Route | Scope | Purpose |
|---|---|---|
| **Sandboxes & groups** | | |
| `POST /v1/sandboxes` | SDK | Create a sandbox (idempotent by `id` + spec) |
| `GET /v1/sandboxes` | SDK | List sandboxes (`?view=status` for compact view) |
| `DELETE /v1/sandboxes/<id>` | SDK | Delete a sandbox |
| `GET /v1/sandboxes/<id>/environment` | SDK | Resolved profile, features, and warnings (does not wake) |
| `GET /v1/sandboxes/<id>/ssh` | SDK | SSH connection details (if enabled) |
| `POST /v1/sandboxes/<id>/{park,wake,detach}` | Op | Lifecycle control (relay / autoscaler) |
| `POST /v1/sandboxes/<id>/migration` | Op | Relocate a parked sandbox to another worker (Detach → Import → Claim) |
| `POST /v1/sandboxes:batch` | SDK | Create a batch group (`<group>-0000`, …) |
| `GET`, `DELETE /v1/sandboxes:batch/<group>` | SDK | Inspect or delete all members of a group |
| **Exec, managed jobs & files** | | |
| `POST /v1/sandboxes/<id>/exec` | SDK | Start an exec session |
| `GET /v1/exec/<session>[/events]` | SDK | Session status or long-poll output/exit events |
| `POST /v1/exec/<session>/{stdin,close-stdin,signal}` | SDK | Send stdin, close stdin, or signal process |
| `POST /v1/sandboxes/<id>/jobs` | SDK | Start a managed (park-aware) process |
| `GET /v1/sandboxes/<id>/jobs/<job>[/logs/<stream>]` | SDK | Long-poll job status or logs |
| `POST /v1/sandboxes/<id>/jobs/<job>/signal` | SDK | Signal a managed job |
| `GET`, `PUT /v1/sandboxes/<id>/files?path=` | SDK | Download or upload a file (raw bytes) |
| `PUT /v1/sandboxes/<id>/archive?path=` | SDK | Upload a tar archive into a directory |
| **Images** | | |
| `GET`, `PUT /v1/image-contexts/sha256:<hex>` | SDK | Probe or upload a `tar.gz` build context |
| `POST /v1/images/build`; `GET /v1/images/builds[/<id>]` | SDK | Start, list, or poll image builds |
| `POST /v1/images/builds/<id>:cancel` | Op | Cancel a queued or running build |
| `GET /v1/images`; `POST /v1/images/pull` | SDK | List images; pre-pull an image onto workers |
| `POST /v1/image-recipes` | SDK | Register named image recipes |
| `POST /v1/images/ensure` | SDK | Check readiness and trigger missing builds |
| `GET /v1/image-index[/names,/name,/task-ids]` | SDK | Query image index and ready task IDs |
| **Capacity, fleet & health** | | |
| `GET`, `POST`, `DELETE /v1/capacity/prepare[/<id>]` | SDK | Pre-warm sandbox pool capacity |
| `GET`, `POST`, `DELETE /v1/builders/prepare[/<id>]` | SDK | Pre-warm builder pool capacity |
| `GET /v1/nodes`, `/v1/demand`, `/v1/registry`, `/v1/metrics` | Op | Fleet state and metrics snapshots |
| `GET /v1/metrics/prometheus` | Op | Prometheus scrape endpoint (`ucloud_fleet_*`) |
| `POST`, `DELETE /v1/nodes/<job>/drain` | Op | Soft-drain (`{"evict": true}` also deletes sandboxes) or undrain |
| `GET /v1/creates`; `POST /v1/creates:cancel` | Op | Inspect or cancel queued creates |
| `POST /v1/nodes/heartbeat` | Heartbeat | Worker heartbeat ingest |
| `GET /healthz` | None | Service identity and version |

## Errors, retries & idempotency

Errors return `{"error": "...", "error_code": "...", "retryable": bool}`.

- **`503` (+ `Retry-After`)** — transient (capacity full, image building, worker waking). Repeat the identical request; all mutating endpoints are idempotent.
- **`409`** — conflict (reused `id` with different spec, sandbox deleting, stale `generation`). Do not retry as sent.
- **`410` `node_lost`** — owning worker died and the sandbox cannot resume; create a new one.

**Create spec basics:** `id`, `image`, `profile` (`container`, `linux_session`, or `linux_host`), `cpus`, `memory_mb`, `disk_mb`, plus optional `command`, `env`, `network`, `ttl_seconds`, `labels`, `toolkits`, `parkable`, `managed_process`. Unknown fields are rejected. Pass `X-UCloud-Image-Reference-Kind: registry|name` to disambiguate image references.
