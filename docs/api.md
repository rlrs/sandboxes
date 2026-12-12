# HTTP API

The gateway serves the only public HTTP API. For a typed Python client, use [ucloud-sandboxes-sdk](https://github.com/rlrs/ucloud-sandboxes-sdk).

## Authentication

Every route except `GET /healthz` requires an API token. Send it in the `X-UCloud-Sandbox-Token: <key>` header (preferred because some proxies strip `Authorization`) or in `Authorization: Bearer <key>`.

| Scope | Token file | Allowed routes |
|---|---|---|
| **SDK** | `sandbox-api-token` | Public sandbox, exec, job, file, image, and capacity routes |
| **Op** | `gateway-token` | All gateway routes (used by operators, the autoscaler, and the model relay) |
| **Heartbeat** | `heartbeat-token` | `POST /v1/nodes/heartbeat` only |

Workers expose internal lifecycle routes behind `node-control-token`. Only the gateway calls workers directly.

## Endpoints

Request and response bodies use JSON unless noted.

| Route | Scope | Purpose |
|---|---|---|
| **Sandboxes and groups** | | |
| `POST /v1/sandboxes` | SDK | Create a sandbox (repeating the same `id` and spec is safe and returns the same sandbox) |
| `GET /v1/sandboxes` | SDK | List sandboxes (add `?view=status` for compact output) |
| `DELETE /v1/sandboxes/<id>` | SDK | Delete a sandbox |
| `GET /v1/sandboxes/<id>/environment` | SDK | Show the sandbox's profile, features, and warnings (does not wake a parked sandbox) |
| `GET /v1/sandboxes/<id>/ssh` | SDK | Get SSH connection details, if SSH is enabled |
| `POST /v1/sandboxes/<id>/{park,wake,detach}` | Op | Park, wake, or detach a sandbox (used by the relay and autoscaler) |
| `POST /v1/sandboxes/<id>/migration` | Op | Move a parked sandbox to another worker |
| `POST /v1/sandboxes:batch` | SDK | Create a group of sandboxes from one spec (`<group>-0000`, …) |
| `GET`, `DELETE /v1/sandboxes:batch/<group>` | SDK | List or delete all sandboxes in a group |
| **Commands, jobs, and files** | | |
| `POST /v1/sandboxes/<id>/exec` | SDK | Start a command session |
| `GET /v1/exec/<session>[/events]` | SDK | Read session status or wait for new output and exit events (long-poll) |
| `POST /v1/exec/<session>/{stdin,close-stdin,signal}` | SDK | Send standard input, close standard input, or send a Unix signal |
| `POST /v1/sandboxes/<id>/jobs` | SDK | Start a managed background process that can pause during model waits |
| `GET /v1/sandboxes/<id>/jobs/<job>[/logs/<stream>]` | SDK | Wait for job status updates or stream logs (long-poll) |
| `POST /v1/sandboxes/<id>/jobs/<job>/signal` | SDK | Send a Unix signal to a managed job |
| `GET`, `PUT /v1/sandboxes/<id>/files?path=` | SDK | Download or upload one file (raw bytes) |
| `PUT /v1/sandboxes/<id>/archive?path=` | SDK | Upload a tar archive and extract it into a directory |
| **Images** | | |
| `GET`, `PUT /v1/image-contexts/sha256:<hex>` | SDK | Check for or upload a `tar.gz` Docker build context |
| `POST /v1/images/build`; `GET /v1/images/builds[/<id>]` | SDK | Start, list, or check status of image builds |
| `POST /v1/images/builds/<id>:cancel` | Op | Cancel a queued or running image build |
| `GET /v1/images`; `POST /v1/images/pull` | SDK | List cached images; pull an image onto workers ahead of time |
| `POST /v1/image-recipes` | SDK | Register named image build recipes |
| `POST /v1/images/ensure` | SDK | Check if named images are ready and start builds for missing ones |
| `GET /v1/image-index[/names,/name,/task-ids]` | SDK | List indexed images and task IDs whose images are ready |
| **Capacity, fleet, and health** | | |
| `GET`, `POST`, `DELETE /v1/capacity/prepare[/<id>]` | SDK | Reserve worker capacity before a burst of sandbox creates |
| `GET`, `POST`, `DELETE /v1/builders/prepare[/<id>]` | SDK | Reserve builder capacity before a burst of image builds |
| `GET /v1/nodes`, `/v1/demand`, `/v1/registry`, `/v1/metrics` | Op | Inspect worker heartbeats, pending demand, registry status, and metrics |
| `GET /v1/metrics/prometheus` | Op | Export fleet metrics in Prometheus text format (`ucloud_fleet_*`) |
| `POST`, `DELETE /v1/nodes/<job>/drain` | Op | Drain a worker (stop placing new sandboxes and move parked ones; pass `{"evict": true}` to delete sandboxes) or cancel a drain |
| `GET /v1/creates`; `POST /v1/creates:cancel` | Op | List or cancel queued sandbox creates |
| `POST /v1/nodes/heartbeat` | Heartbeat | Receive a status heartbeat from a worker |
| `GET /v1/worker-tunnel` | Op | Upgrade an outbound worker TCP/TLS connection into a reverse tunnel (`Upgrade: ucloud-worker-tunnel-v1`) |
| **Serverless GPU jobs** | | |
| `POST /v1/gpu-jobs` | SDK | Queue a bounded serverless GPU command (returns presigned `input_upload_url` when `has_input_archive` is true) |
| `GET /v1/gpu-jobs/<id>[/events]` | SDK | Poll GPU job status/output URL or read streaming stdout/stderr events (`?after=<seq>`) |
| `POST /v1/gpu-jobs/<id>/cancel` | SDK | Cancel a queued or running GPU job |
| `POST /v1/gpu-jobs:claim`; `POST /v1/gpu-jobs/<id>/{heartbeat,events,commit}` | Op | Lease-fenced worker claim, lease extension, event append, and completion commit |
| `GET /healthz` | None | Return service name and version |

## Errors and retries

Error responses have the format `{"error": "...", "error_code": "...", "retryable": true|false}`.

- **`503` (with `Retry-After` header):** Temporary failure, such as a full pool, an image still building, or a worker waking a sandbox. Wait and repeat the exact same request. Mutating endpoints are safe to retry with the same inputs.
- **`409`:** Conflict, such as reusing a sandbox `id` with a different spec, calling a sandbox being deleted, or sending an old `generation`. Do not repeat the same request unchanged.
- **`410` (`node_lost`):** The worker running the sandbox failed and cannot resume it. Create a new sandbox.

## Sandbox create fields

`POST /v1/sandboxes` accepts `id`, `image`, `profile` (`container`, `linux_session`, or `linux_host`), `cpus`, `memory_mb`, and `disk_mb`. Optional fields include `command`, `env`, `network`, `ttl_seconds`, `labels`, `toolkits`, `parkable`, `managed_process`, `resource_class` (`"shared"` by default, or `"dedicated"`), and `gpu` (`{"count": 1, "model": "...", "min_vram_mb": 0}`). When `resource_class` is `"dedicated"`, `cpus` must be a positive whole number, `memory_mb` is required, and `parkable` must be `false`; the response includes `sandbox.dedicated` with the assigned CPU list (`cpus`, `cpuset`) and reserved `memory_mb`. When `gpu` is set, `parkable` must be `false` and the sandbox is scheduled only onto workers advertising `gpu-v1` with matching model, free GPU count, and VRAM. The gateway rejects unknown fields. Send `X-UCloud-Image-Reference-Kind: registry` or `name` to specify whether `image` is a registry address or an image-index name.
