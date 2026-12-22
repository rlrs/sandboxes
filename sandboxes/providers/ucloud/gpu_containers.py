"""Modular SDU UCloud GPU container pod provider.

All SDU UCloud container-pod specifics live in this module (isolated from
provider-neutral pool/GPU scheduling and from other GPU clouds):

- SDU UCloud B200 GPU machine types run Docker containers (``terminal-ubuntu``),
  not ``vm-ubuntu`` virtual machines.
- Container jobs do not attach to UCloud private networks; instead the worker
  (``ucloud-podworker``) dials an outbound TLS reverse tunnel to the gateway.
- Fast bootstrap uses ``batchScript`` + ``extraArgs`` (zero SSH, auto-exits when
  the worker stops), with an SSH fallback when no ``batch_script_path`` is set.
- Every UCloud job has a hard ``timeAllocation`` (extendable via API); the core
  pool evaluator uses ``ProviderInstance.expires_at`` to pre-drain cleanly.
"""

from __future__ import annotations

from dataclasses import dataclass
import time
from typing import Any, Callable, Mapping, Sequence

from ...deployment import (
    GPU_COUNT_LABEL,
    GPU_MODEL_LABEL,
    GPU_VRAM_MB_LABEL,
    POOL_LABEL,
)
from ...models import ProviderInstance
from ..base import InstanceCreateIntent, ProviderConfiguration
from .adapter import UCloudJobProvider
from .api import SessionStore, UCloudClient
from .config import default_session_path
from .payloads import VmTimeAllocation

UCLOUD_GPU_CONTAINER_PROVIDER_KIND = "ucloud_gpu_container"
DEFAULT_GPU_APPLICATION_NAME = "terminal-ubuntu"
DEFAULT_GPU_APPLICATION_VERSION = "Sep2026"
DEFAULT_GPU_PRODUCT_CATEGORY = "gpu-nvidia-b200"
DEFAULT_GPU_PRODUCT_ID = "gpu-nvidia-b200-1-mig.1g"
DEFAULT_GPU_PRODUCT_PROVIDER = "ucloud"


@dataclass(frozen=True)
class UCloudGpuSkuSpec:
    """Empirical hardware envelope for one SDU UCloud GPU container SKU."""

    product_id: str
    product_category: str
    gpu_model: str
    gpu_count: int
    gpu_vram_mb: int
    vcpu: float
    memory_mb: int
    disk_mb: int


def _b200_sku(count: int, *, mig: bool) -> UCloudGpuSkuSpec:
    # CPU and RAM scale with device count. Disk and per-device VRAM stay fixed.
    return UCloudGpuSkuSpec(
        product_id=f"gpu-nvidia-b200-{count}-{'mig.1g' if mig else 'gpu'}",
        product_category=DEFAULT_GPU_PRODUCT_CATEGORY,
        gpu_model="nvidia-b200-mig-1g" if mig else "nvidia-b200",
        gpu_count=count,
        gpu_vram_mb=20992 if mig else 192000,
        vcpu=(6.0 if mig else 16.0) * count,
        memory_mb=(36864 if mig else 131072) * count,
        disk_mb=262144 if mig else 524288,
    )


UCLOUD_GPU_SKUS: Mapping[str, UCloudGpuSkuSpec] = {
    sku.product_id: sku for sku in (
        *(_b200_sku(count, mig=True) for count in (1, 2, 3, 4)),
        *(_b200_sku(count, mig=False) for count in (1, 2, 4, 8)),
    )
}


def gpu_sku_for_product(product_id: str) -> UCloudGpuSkuSpec | None:
    return UCLOUD_GPU_SKUS.get(product_id.strip())


@dataclass(frozen=True)
class UCloudGpuContainerSettings:
    """Configuration for a pool backed by SDU UCloud GPU container pods."""

    project_id: str
    session_file: str = ""
    product_id: str = DEFAULT_GPU_PRODUCT_ID
    product_category: str = DEFAULT_GPU_PRODUCT_CATEGORY
    product_provider: str = DEFAULT_GPU_PRODUCT_PROVIDER
    application_name: str = DEFAULT_GPU_APPLICATION_NAME
    application_version: str = DEFAULT_GPU_APPLICATION_VERSION
    time_allocation_hours: int = 1
    time_allocation_minutes: int = 0
    worker_mode: str = "sandbox"
    gateway_url: str = ""
    tunnel_proxy_base_url: str = "http://127.0.0.1:18091"
    batch_script_drive_id: str = ""
    batch_script_path: str = ""
    token_file_path: str = "/etc/ucloud-podworker/tokens.env"
    podworker_binary_url: str = ""
    ssh_enabled: bool | None = None
    terminate_after_sandbox: bool = True

    @property
    def uses_batch_script(self) -> bool:
        return bool(self.batch_script_drive_id and self.batch_script_path)

    @property
    def effective_ssh_enabled(self) -> bool:
        if self.ssh_enabled is not None:
            return self.ssh_enabled
        return not self.uses_batch_script

    @classmethod
    def from_provider(
        cls,
        provider: ProviderConfiguration,
    ) -> "UCloudGpuContainerSettings":
        values = provider.settings_for(UCLOUD_GPU_CONTAINER_PROVIDER_KIND, cls, scope="project_id")
        defaults = cls(project_id=provider.scope_id.strip())
        values["session_file"] = str(values.get("session_file") or default_session_path())
        for name, default in vars(defaults).items():
            if name not in {"project_id", "session_file"} and isinstance(default, str):
                values[name] = str(values.get(name) or default).strip()
        sku = gpu_sku_for_product(values["product_id"])
        if sku and not provider.settings.get("product_category"):
            values["product_category"] = sku.product_category
        for name in ("time_allocation_hours", "time_allocation_minutes"):
            values[name] = _non_negative_int(values.get(name, getattr(defaults, name)), name)

        settings = cls(project_id=defaults.project_id, **values)
        if settings.time_allocation_minutes >= 60:
            raise ValueError("time_allocation_minutes must be in [0, 59]")
        if settings.time_allocation_hours == settings.time_allocation_minutes == 0:
            raise ValueError("time_allocation must be positive")
        if settings.worker_mode not in {"sandbox", "gpu-jobs"}:
            raise ValueError("worker_mode must be 'sandbox' or 'gpu-jobs'")
        if bool(settings.batch_script_drive_id) != bool(settings.batch_script_path):
            raise ValueError("batch_script_drive_id and batch_script_path must be set together")
        if settings.ssh_enabled is not None and not isinstance(settings.ssh_enabled, bool):
            raise ValueError("ssh_enabled must be a boolean")
        if not isinstance(settings.terminate_after_sandbox, bool):
            raise ValueError("terminate_after_sandbox must be a boolean")
        return settings

    def to_provider(self) -> ProviderConfiguration:
        omitted = {"project_id", "session_file"}
        if not self.uses_batch_script:
            omitted.update(("batch_script_drive_id", "batch_script_path"))
        if not self.podworker_binary_url:
            omitted.add("podworker_binary_url")
        return ProviderConfiguration(
            kind=UCLOUD_GPU_CONTAINER_PROVIDER_KIND,
            scope_id=self.project_id,
            settings={k: v for k, v in vars(self).items() if k not in omitted and v is not None},
        )


def render_gpu_container_extra_args(
    settings: UCloudGpuContainerSettings,
    intent: InstanceCreateIntent,
) -> list[str]:
    """Render non-secret bootstrap flags passed to the UCloud batchScript.

    Secrets (gateway / node-control tokens) are NEVER placed in ``extraArgs``
    because UCloud job parameters and Linux ``/proc/<pid>/cmdline`` are visible
    inside the container. Tokens are loaded from ``token_file_path`` instead.
    """

    product_id = intent.product_id or settings.product_id
    sku = gpu_sku_for_product(product_id)
    args = [
        f"--mode={settings.worker_mode}",
        "--executor=ucloud-pod",
        f"--node-id={intent.node_id}",
        f"--token-env-file={settings.token_file_path}",
    ]
    if intent.pool:
        args.append(f"--pool={intent.pool}")
    if settings.gateway_url:
        args.append(f"--gateway-url={settings.gateway_url}")
    if settings.tunnel_proxy_base_url:
        args.append(f"--tunnel-proxy-base={settings.tunnel_proxy_base_url}")
    if settings.podworker_binary_url:
        args.append(f"--podworker-url={settings.podworker_binary_url}")
    if sku is not None:
        args.extend(
            [
                f"--gpu-model={sku.gpu_model}",
                f"--gpu-count={sku.gpu_count}",
                f"--gpu-vram-mb={sku.gpu_vram_mb}",
                f"--vcpu={int(sku.vcpu)}",
                f"--memory-mb={sku.memory_mb}",
                f"--disk-mb={sku.disk_mb}",
            ]
        )
    args.append(
        f"--terminate-after-sandbox={'true' if settings.terminate_after_sandbox else 'false'}"
    )
    return args


def render_gpu_container_submission_item(
    settings: UCloudGpuContainerSettings,
    intent: InstanceCreateIntent,
) -> dict[str, Any]:
    """Render one SDU UCloud ``POST /api/jobs`` item for a GPU container pod."""

    product_id = intent.product_id or settings.product_id
    sku = gpu_sku_for_product(product_id)
    category = sku.product_category if sku else settings.product_category

    labels = {str(k): str(v) for k, v in intent.labels.items()}
    labels["ucloud-sandboxes/gpu-container"] = "true"
    if intent.pool:
        labels[POOL_LABEL] = intent.pool
    if sku is not None:
        labels[GPU_MODEL_LABEL] = sku.gpu_model
        labels[GPU_COUNT_LABEL] = str(sku.gpu_count)
        labels[GPU_VRAM_MB_LABEL] = str(sku.gpu_vram_mb)

    parameters: dict[str, Any] = {}
    if settings.uses_batch_script:
        parameters["batchScript"] = {
            "mount": {
                "drive": settings.batch_script_drive_id,
                "path": settings.batch_script_path,
            }
        }
        parameters["extraArgs"] = {
            "values": render_gpu_container_extra_args(settings, intent)
        }

    time_alloc = VmTimeAllocation(
        hours=settings.time_allocation_hours,
        minutes=settings.time_allocation_minutes,
        seconds=0,
    ).to_dict()

    return {
        "name": intent.name,
        "hostname": intent.node_id,
        "application": {
            "name": settings.application_name,
            "version": settings.application_version,
        },
        "product": {
            "id": product_id,
            "category": category,
            "provider": settings.product_provider,
        },
        "replicas": 1,
        "timeAllocation": time_alloc,
        "parameters": parameters,
        "resources": [],
        "labels": labels,
        "sshEnabled": settings.effective_ssh_enabled,
        "allowDuplicateJob": False,
    }


def render_ucloud_pod_bootstrap_script() -> str:
    """Return the read-only POSIX bootstrap script placed in UCloud storage.

    When mounted via ``batchScript``, the container boots in ~5-7 seconds, loads
    tokens from a mode-0600 file (never from argv), runs ``ucloud-podworker`` via
    ``exec``, and terminates billing automatically the moment the worker exits.
    """

    return """#!/bin/sh
set -eu
TOKEN_ENV_FILE=""
PODWORKER_URL=""
BIN="/tmp/ucloud-podworker"
PASS_ARGS=""

for arg in "$@"; do
  case "$arg" in
    --token-env-file=*) TOKEN_ENV_FILE="${arg#--token-env-file=}" ;;
    --podworker-url=*) PODWORKER_URL="${arg#--podworker-url=}" ;;
    *) PASS_ARGS="$PASS_ARGS $arg" ;;
  esac
done

if [ -n "$TOKEN_ENV_FILE" ] && [ -r "$TOKEN_ENV_FILE" ]; then
  # shellcheck disable=SC1090
  . "$TOKEN_ENV_FILE"
  export UCLOUD_GATEWAY_TOKEN UCLOUD_NODE_CONTROL_TOKEN
fi

if [ ! -x "$BIN" ]; then
  if [ -x /work/bin/ucloud-podworker ]; then
    cp /work/bin/ucloud-podworker "$BIN"
  elif [ -n "$PODWORKER_URL" ]; then
    curl -fsSL "$PODWORKER_URL" -o "$BIN"
  else
    echo "ucloud-podworker binary not found" >&2
    exit 1
  fi
  chmod 0755 "$BIN"
fi

# shellcheck disable=SC2086
exec "$BIN" $PASS_ARGS
"""


class UCloudGpuContainerProvider(UCloudJobProvider):
    """ComputeProvider implementation for SDU UCloud GPU container pods."""

    kind = UCLOUD_GPU_CONTAINER_PROVIDER_KIND
    requires_continuity_history = False
    requires_guest_continuity = False
    _create_errors = ("UCloud rejected the GPU container job submission",
                      "UCloud response did not return created job ids")
    _terminate_errors = ("UCloud rejected GPU container termination",
                         "UCloud response did not prove GPU container termination")

    def __init__(
        self,
        settings: UCloudGpuContainerSettings,
        client: UCloudClient | None = None,
        *,
        deployment_id: str = "",
        pool_name: str = "",
        client_factory: Callable[[SessionStore], UCloudClient] = UCloudClient,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        session = settings.session_file if settings.session_file.strip() else default_session_path()
        super().__init__(settings.project_id, client, session, client_factory, deployment_id)
        self.settings = settings
        self._pool_name = pool_name.strip()

    def list_instances(self) -> list[ProviderInstance]:
        return self._browse()

    def _payload_is_managed(self, payload: dict[str, Any]) -> bool:
        spec = payload.get("specification")
        labels = spec.get("labels") if isinstance(spec, dict) else None
        if not isinstance(labels, dict):
            return False
        if labels.get("ucloud-sandboxes/gpu-container") != "true":
            return False
        if (
            self._deployment_id
            and labels.get("ucloud-sandboxes/deployment") != self._deployment_id
        ):
            return False
        if self._pool_name and labels.get(POOL_LABEL) != self._pool_name:
            return False
        return True

    def instance_is_eligible(self, instance: ProviderInstance) -> bool:
        return instance.labels.get("ucloud-sandboxes/gpu-container") == "true"

    def render_create_request(
        self,
        intents: Sequence[InstanceCreateIntent],
    ) -> dict[str, Any]:
        return {
            "type": "bulk",
            "items": [
                render_gpu_container_submission_item(self.settings, intent)
                for intent in intents
            ],
        }

    def _termination_confirmed(self, ids: tuple[str, ...], response: dict[str, Any]) -> bool:
        # Pod termination can return one empty success object per job.
        items = response.get("responses")
        return super()._termination_confirmed(ids, response) or (
            isinstance(items, list) and len(items) == len(ids)
            and all(isinstance(item, dict)
                    and all(item.get(k) in (None, "") for k in ("error", "why", "message"))
                    for item in items)
        )


def _non_negative_int(value: object, field_name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer")
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{field_name} must be an integer") from exc
    if parsed < 0:
        raise ValueError(f"{field_name} must be non-negative")
    return parsed
