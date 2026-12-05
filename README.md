# sandboxes

A self-hosted server that runs AI agents, evaluations, and reinforcement-learning tasks in isolated Linux containers. You choose an image and limits for CPU, memory, and disk. Then you run commands and transfer files through a Python SDK or an HTTP API.

<p align="center">
  <img src="docs/assets/architecture.svg" alt="Sandboxes architecture" width="920">
</p>

## How it works

- **Isolated containers on autoscaled VMs.** Each worker VM runs `ucloud-noded` (a Rust service). It starts sandboxes under gVisor (`runsc`), a user-space Linux kernel that keeps untrusted code separate from the host kernel. Each sandbox gets a read-only image filesystem and its own writable disk.
- **Fast image startup.** Workers do not download full container images before starting a sandbox. Instead, images are split into 256 KiB blocks in S3 and cached on a store VM (`ucloud-stored`). Workers fetch only the blocks that a sandbox actually reads.
- **Paused waits for AI models.** When an agent waits for an LLM response through the model relay, the worker pauses the sandbox or saves its state to disk or S3. The worker frees CPU and memory during the wait and resumes the sandbox when the response arrives.
- **Cloud providers.** The autoscaler starts and stops worker VMs automatically. SDU UCloud and Hetzner Cloud are built in. You can add another cloud by implementing one Python class (`ComputeProvider`).

## Quick start (client)

This repository contains the server. The Python client lives in [ucloud-sandboxes-sdk](https://github.com/rlrs/ucloud-sandboxes-sdk).

Set the gateway URL and API token:

```bash
export UCLOUD_SANDBOX_URL="https://sandbox-gateway.example.org"
export UCLOUD_SANDBOX_API_TOKEN="<sandbox-api-token>"
```

Create a sandbox, run a command, and delete the sandbox:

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
    result = sandbox.exec(["python", "-c", "print('hello')"], timeout_seconds=30)
    print(result.stdout)
finally:
    sandbox.delete()
```

Note: Sandboxes use gVisor, not a full virtual machine kernel. Workloads that need `systemd`, Linux kernel modules, or host hardware devices will not run.

## Documentation

- [Architecture](docs/architecture.md): system components, request flow, image storage, safety rules, and automated verification
- [HTTP API](docs/api.md): tokens, endpoints, and error handling
- [Deployment and Operations](docs/operations.md): how to deploy on Hetzner Cloud or UCloud, upgrade, back up, and recover
- [Development Guide](AGENTS.md): repository layout, tests (`bash scripts/check.sh`), and releases
- [Changelog](CHANGELOG.md): release history
