# sandboxes

Self-hosted infrastructure for running AI agents, evaluations, and RL rollouts in isolated Linux sandboxes. Pick an image and resource limits (`cpus`, `memory_mb`, `disk_mb`), then run commands and transfer files over a Python SDK or HTTP API.

<p align="center">
  <img src="docs/assets/architecture.svg" alt="Sandboxes architecture" width="920">
</p>

## Highlights

- **gVisor isolation on autoscaled VMs.** Each worker runs a standalone Rust daemon (`ucloud-noded`) managing `runsc` sandboxes, writable block volumes (`uvm-ublk-daemon`), and on-demand read-only rootfs mounts (`nydusd`).
- **On-demand images.** Run OCI images, prepared chunk-store images, or recipes built on demand. Workers mount signed RAFS/EROFS roots read-only via `ucloud-stored` and fetch only the chunks a sandbox reads.
- **High-density model waits.** Managed agents pause or checkpoint to disk/S3 while waiting on model calls via an OpenAI-compatible relay, letting many more agents share a worker.
- **Provider-agnostic fleet.** Built-in providers for **SDU UCloud** and **Hetzner Cloud**; add another cloud by implementing `ComputeProvider`.

## Quick start (client)

This repository is the server; the typed Python client lives in [ucloud-sandboxes-sdk](https://github.com/rlrs/ucloud-sandboxes-sdk).

```bash
export UCLOUD_SANDBOX_URL="https://sandbox-gateway.example.org"
export UCLOUD_SANDBOX_API_TOKEN="<sandbox-api-token>"
```

```python
from uuid import uuid4
from ucloud_sandboxes_sdk import Image, SandboxClient, SandboxSpec

client = SandboxClient.from_env()
sandbox = client.create_sandbox(
    SandboxSpec(
        id=f"example-{uuid4().hex}",
        image=Image.from_registry("python:3.12-slim"),
        command=["sleep", "300"],
        cpus=1,
        memory_mb=2048,
        disk_mb=10240,
        ttl_seconds=600,
    )
)
try:
    print(sandbox.exec(["python", "-c", "print('hello')"], timeout_seconds=30).stdout)
finally:
    sandbox.delete()
```

> Sandboxes run Linux userspace under gVisor, not a guest kernel: workloads requiring `systemd`, kernel modules, or host devices are not supported.

## Documentation

- [Architecture](docs/architecture.md) — components, request lifecycle, images & chunk store, fencing invariants, verification
- [HTTP API](docs/api.md) — authentication, endpoints, and retry/idempotency rules
- [Deployment & Operations](docs/operations.md) — first deployment (Hetzner / UCloud), upgrades, backups, and recovery
- [Development guide](AGENTS.md) — repo layout, test tiers, and release process (`bash scripts/check.sh`)
- [Changelog](CHANGELOG.md) — release history (`vX.Y.Z`)
