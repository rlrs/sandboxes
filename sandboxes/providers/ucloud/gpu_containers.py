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
from pathlib import Path
import time
from typing import Any, Callable, Mapping, Sequence

from ...deployment import (
    GPU_COUNT_LABEL,
    GPU_MODEL_LABEL,
    GPU_VRAM_MB_LABEL,
    POOL_LABEL,
)
from ...models import ProviderInstance
from ..base import (
    InstanceBootstrapAccess,
    InstanceCreateIntent,
    ProviderConfiguration,
    ProviderError,
    ProviderMutationResult,
)
from .adapter import _http_error_result, _response_instance_ids, _response_is_rejection
from .api import SessionStore, UCloudClient, UCloudError, UCloudHttpError
from .bootstrap import bootstrap_access
from .config import default_session_path
from .models import instance_from_payload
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


UCLOUD_GPU_SKUS: Mapping[str, UCloudGpuSkuSpec] = {
    "gpu-nvidia-b200-1-mig.1g": UCloudGpuSkuSpec(
        product_id="gpu-nvidia-b200-1-mig.1g",
        product_category="gpu-nvidia-b200",
        gpu_model="nvidia-b200-mig-1g",
        gpu_count=1,
        gpu_vram_mb=20992,
        vcpu=6.0,
        memory_mb=36864,
        disk_mb=262144,
    ),
    "gpu-nvidia-b200-2-mig.1g": UCloudGpuSkuSpec(
        product_id="gpu-nvidia-b200-2-mig.1g",
        product_category="gpu-nvidia-b200",
        gpu_model="nvidia-b200-mig-1g",
        gpu_count=2,
        gpu_vram_mb=20992,
        vcpu=12.0,
        memory_mb=73728,
        disk_mb=262144,
    ),
    "gpu-nvidia-b200-3-mig.1g": UCloudGpuSkuSpec(
        product_id="gpu-nvidia-b200-3-mig.1g",
        product_category="gpu-nvidia-b200",
        gpu_model="nvidia-b200-mig-1g",
        gpu_count=3,
        gpu_vram_mb=20992,
        vcpu=18.0,
        memory_mb=110592,
        disk_mb=262144,
    ),
    "gpu-nvidia-b200-4-mig.1g": UCloudGpuSkuSpec(
        product_id="gpu-nvidia-b200-4-mig.1g",
        product_category="gpu-nvidia-b200",
        gpu_model="nvidia-b200-mig-1g",
        gpu_count=4,
        gpu_vram_mb=20992,
        vcpu=24.0,
        memory_mb=147456,
        disk_mb=262144,
    ),
    **{
        f"gpu-nvidia-b200-{count}-gpu": UCloudGpuSkuSpec(
            product_id=f"gpu-nvidia-b200-{count}-gpu",
            product_category="gpu-nvidia-b200",
            gpu_model="nvidia-b200",
            gpu_count=count,
            gpu_vram_mb=192000,
            vcpu=float(16 * count),
            memory_mb=128 * 1024 * count,
            disk_mb=524288,
        )
        for count in (1, 2, 4, 8)
    },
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
        if provider.kind != UCLOUD_GPU_CONTAINER_PROVIDER_KIND:
            raise ValueError(
                f"expected {UCLOUD_GPU_CONTAINER_PROVIDER_KIND} provider, got {provider.kind!r}"
            )
        allowed = {
            "session_file",
            "product_id",
            "product_category",
            "product_provider",
            "application_name",
            "application_version",
            "time_allocation_hours",
            "time_allocation_minutes",
            "worker_mode",
            "gateway_url",
            "tunnel_proxy_base_url",
            "batch_script_drive_id",
            "batch_script_path",
            "token_file_path",
            "podworker_binary_url",
            "ssh_enabled",
            "terminate_after_sandbox",
        }
        unknown = sorted(set(provider.settings) - allowed)
        if unknown:
            raise ValueError(
                f"provider {UCLOUD_GPU_CONTAINER_PROVIDER_KIND} contains unknown fields: "
                + ", ".join(unknown)
            )
        raw = provider.settings
        hours = _non_negative_int(
            raw.get("time_allocation_hours", 1), "time_allocation_hours"
        )
        minutes = _non_negative_int(
            raw.get("time_allocation_minutes", 0), "time_allocation_minutes"
        )
        if minutes >= 60:
            raise ValueError("time_allocation_minutes must be in [0, 59]")
        if hours == 0 and minutes == 0:
            raise ValueError("time_allocation must be positive")
        worker_mode = str(raw.get("worker_mode") or "sandbox").strip()
        if worker_mode not in {"sandbox", "gpu-jobs"}:
            raise ValueError("worker_mode must be 'sandbox' or 'gpu-jobs'")
        batch_drive = str(raw.get("batch_script_drive_id") or "").strip()
        batch_path = str(raw.get("batch_script_path") or "").strip()
        if bool(batch_drive) != bool(batch_path):
            raise ValueError(
                "batch_script_drive_id and batch_script_path must be set together"
            )
        raw_ssh = raw.get("ssh_enabled")
        if raw_ssh is not None and not isinstance(raw_ssh, bool):
            raise ValueError("ssh_enabled must be a boolean")
        raw_term = raw.get("terminate_after_sandbox", True)
        if not isinstance(raw_term, bool):
            raise ValueError("terminate_after_sandbox must be a boolean")
        product_id = str(raw.get("product_id") or DEFAULT_GPU_PRODUCT_ID).strip()
        sku = gpu_sku_for_product(product_id)
        default_category = sku.product_category if sku else DEFAULT_GPU_PRODUCT_CATEGORY
        return cls(
            project_id=provider.scope_id.strip(),
            session_file=str(raw.get("session_file") or default_session_path()),
            product_id=product_id,
            product_category=str(raw.get("product_category") or default_category).strip(),
            product_provider=str(raw.get("product_provider") or DEFAULT_GPU_PRODUCT_PROVIDER).strip(),
            application_name=str(raw.get("application_name") or DEFAULT_GPU_APPLICATION_NAME).strip(),
            application_version=str(raw.get("application_version") or DEFAULT_GPU_APPLICATION_VERSION).strip(),
            time_allocation_hours=hours,
            time_allocation_minutes=minutes,
            worker_mode=worker_mode,
            gateway_url=str(raw.get("gateway_url") or "").strip(),
            tunnel_proxy_base_url=str(
                raw.get("tunnel_proxy_base_url") or "http://127.0.0.1:18091"
            ).strip(),
            batch_script_drive_id=batch_drive,
            batch_script_path=batch_path,
            token_file_path=str(
                raw.get("token_file_path") or "/etc/ucloud-podworker/tokens.env"
            ).strip(),
            podworker_binary_url=str(raw.get("podworker_binary_url") or "").strip(),
            ssh_enabled=raw_ssh,
            terminate_after_sandbox=raw_term,
        )

    def to_provider(self) -> ProviderConfiguration:
        settings: dict[str, Any] = {
            "product_id": self.product_id,
            "product_category": self.product_category,
            "product_provider": self.product_provider,
            "application_name": self.application_name,
            "application_version": self.application_version,
            "time_allocation_hours": self.time_allocation_hours,
            "time_allocation_minutes": self.time_allocation_minutes,
            "worker_mode": self.worker_mode,
            "gateway_url": self.gateway_url,
            "tunnel_proxy_base_url": self.tunnel_proxy_base_url,
            "token_file_path": self.token_file_path,
            "terminate_after_sandbox": self.terminate_after_sandbox,
        }
        if self.uses_batch_script:
            settings["batch_script_drive_id"] = self.batch_script_drive_id
            settings["batch_script_path"] = self.batch_script_path
        if self.podworker_binary_url:
            settings["podworker_binary_url"] = self.podworker_binary_url
        if self.ssh_enabled is not None:
            settings["ssh_enabled"] = self.ssh_enabled
        return ProviderConfiguration(
            kind=UCLOUD_GPU_CONTAINER_PROVIDER_KIND,
            scope_id=self.project_id,
            settings=settings,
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


class UCloudGpuContainerProvider:
    """ComputeProvider implementation for SDU UCloud GPU container pods."""

    kind = UCLOUD_GPU_CONTAINER_PROVIDER_KIND
    requires_continuity_history = False
    requires_guest_continuity = False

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
        if not settings.project_id.strip():
            raise ValueError("UCloud project id is required")
        self.settings = settings
        self.scope_id = settings.project_id.strip()
        self._client = client
        self._client_factory = client_factory
        self._deployment_id = deployment_id.strip()
        self._pool_name = pool_name.strip()
        self._monotonic = monotonic

    @property
    def client(self) -> UCloudClient:
        if self._client is None:
            session_path = (
                Path(self.settings.session_file)
                if self.settings.session_file.strip()
                else default_session_path()
            )
            self._client = self._client_factory(SessionStore(session_path))
        return self._client

    def list_instances(self) -> list[ProviderInstance]:
        try:
            payloads = self.client.browse_all_jobs(
                self.scope_id,
                include_application=False,
            )
        except UCloudError as exc:
            raise ProviderError(str(exc)) from exc
        return [
            self.decode_instance(item)
            for item in payloads
            if self._payload_is_managed(item)
        ]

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

    def decode_instance(self, payload: dict[str, Any]) -> ProviderInstance:
        return instance_from_payload(payload)

    def retrieve_instance(
        self,
        instance_id: str,
        *,
        include_updates: bool = True,
    ) -> ProviderInstance:
        try:
            payload = self.client.retrieve_job(
                self.scope_id,
                instance_id,
                include_updates=include_updates,
            )
        except UCloudError as exc:
            raise ProviderError(str(exc)) from exc
        return self.decode_instance(payload)

    def bootstrap_access(
        self,
        instance: ProviderInstance,
    ) -> InstanceBootstrapAccess:
        return bootstrap_access(instance, private_network_ids=frozenset())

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

    def create(self, request: dict[str, Any]) -> ProviderMutationResult:
        try:
            response = self.client.submit_jobs(self.scope_id, request)
        except UCloudHttpError as exc:
            return _http_error_result(exc)
        except Exception as exc:
            return ProviderMutationResult(status="uncertain", error=str(exc))
        instance_ids = _response_instance_ids(response)
        if _response_is_rejection(response):
            return ProviderMutationResult(
                status="rejected",
                response=response,
                error="UCloud rejected the GPU container job submission",
            )
        if instance_ids:
            return ProviderMutationResult(
                status="accepted",
                instance_ids=instance_ids,
                response=response,
            )
        return ProviderMutationResult(
            status="uncertain",
            response=response,
            error="UCloud response did not return created job ids",
        )

    def terminate(
        self,
        instance_ids: tuple[str, ...],
    ) -> ProviderMutationResult:
        try:
            response = self.client.terminate_jobs(self.scope_id, instance_ids)
        except UCloudHttpError as exc:
            return _http_error_result(exc)
        except Exception as exc:
            return ProviderMutationResult(status="uncertain", error=str(exc))
        response_ids = _response_instance_ids(response)
        if _response_is_rejection(response):
            return ProviderMutationResult(
                status="rejected",
                response=response,
                error="UCloud rejected GPU container termination",
            )
        raw_responses = response.get("responses")
        all_empty_ok = (
            isinstance(raw_responses, list)
            and len(raw_responses) == len(instance_ids)
            and all(
                isinstance(item, dict)
                and not any(item.get(k) not in (None, "") for k in ("error", "why", "message"))
                for item in raw_responses
            )
        )
        if instance_ids and (set(instance_ids).issubset(response_ids) or all_empty_ok):
            return ProviderMutationResult(
                status="accepted",
                instance_ids=instance_ids,
                response=response,
            )
        return ProviderMutationResult(
            status="uncertain",
            response=response,
            error="UCloud response did not prove GPU container termination",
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
