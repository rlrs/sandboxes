"""Provider-neutral named worker pools and pure GPU/multi-pool demand routing."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
import re
from typing import Any, Literal, Mapping, Sequence

from .capabilities import (
    DEDICATED_RESOURCES_CAPABILITY,
    GPU_CAPABILITY,
    GPU_ONLY_CAPABILITY,
    SINGLE_USE_NODE_CAPABILITY,
    gpu_model_capability,
    has_capability,
)
from .deployment import POOL_LABEL
from .models import (
    GpuCapacity,
    GpuSpec,
    ResourceQuantity,
    SandboxDemand,
    SandboxNode,
    SandboxPlacementRequest,
    ScalePolicy,
    parse_iso_datetime,
)
from .providers.base import ProviderConfiguration

POOL_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
PoolMode = Literal["sandbox_node", "gpu_job_worker"]
VALID_POOL_MODES = frozenset({"sandbox_node", "gpu_job_worker"})


@dataclass(frozen=True)
class WorkerPoolConfig:
    """Named worker pool with its own provider, scaling policy, and accelerator shape."""

    name: str
    enabled: bool = True
    mode: PoolMode = "sandbox_node"
    provider: ProviderConfiguration | None = None
    product_id: str = ""
    disk_gb: int = 128
    default_vcpu: float = 6.0
    default_memory_mb: int = 36_000
    gpu: GpuCapacity | None = None
    min_nodes: int = 0
    max_nodes: int = 4
    max_sandboxes_per_node: int = 1
    terminate_after_sandbox: bool = True
    scale_down_idle_seconds: int = 120
    pre_expiry_drain_seconds: int = 300
    capabilities: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not POOL_NAME_RE.fullmatch(self.name):
            raise ValueError(f"pool name {self.name!r} is invalid")
        if not isinstance(self.enabled, bool):
            raise ValueError(f"pools.{self.name}.enabled must be a boolean")
        if self.mode not in VALID_POOL_MODES:
            raise ValueError(
                f"pools.{self.name}.mode must be one of: "
                + ", ".join(sorted(VALID_POOL_MODES))
            )
        if not isinstance(self.product_id, str):
            raise ValueError(f"pools.{self.name}.product_id must be a string")
        if isinstance(self.disk_gb, bool) or not isinstance(self.disk_gb, int) or self.disk_gb < 1:
            raise ValueError(f"pools.{self.name}.disk_gb must be a positive integer")
        if (
            isinstance(self.default_vcpu, bool)
            or not isinstance(self.default_vcpu, (int, float))
            or self.default_vcpu < 1.0
        ):
            raise ValueError(f"pools.{self.name}.default_vcpu must be >= 1.0")
        if (
            isinstance(self.default_memory_mb, bool)
            or not isinstance(self.default_memory_mb, int)
            or self.default_memory_mb < 256
        ):
            raise ValueError(f"pools.{self.name}.default_memory_mb must be >= 256")
        if isinstance(self.min_nodes, bool) or not isinstance(self.min_nodes, int) or self.min_nodes < 0:
            raise ValueError(f"pools.{self.name}.min_nodes must be >= 0")
        if isinstance(self.max_nodes, bool) or not isinstance(self.max_nodes, int) or self.max_nodes < 0:
            raise ValueError(f"pools.{self.name}.max_nodes must be >= 0")
        if self.min_nodes > self.max_nodes:
            raise ValueError(f"pools.{self.name}.min_nodes cannot exceed max_nodes")
        if (
            isinstance(self.max_sandboxes_per_node, bool)
            or not isinstance(self.max_sandboxes_per_node, int)
            or self.max_sandboxes_per_node < 0
        ):
            raise ValueError(f"pools.{self.name}.max_sandboxes_per_node must be >= 0")
        if not isinstance(self.terminate_after_sandbox, bool):
            raise ValueError(f"pools.{self.name}.terminate_after_sandbox must be a boolean")
        if (
            isinstance(self.scale_down_idle_seconds, bool)
            or not isinstance(self.scale_down_idle_seconds, int)
            or self.scale_down_idle_seconds < 1
        ):
            raise ValueError(f"pools.{self.name}.scale_down_idle_seconds must be >= 1")
        if (
            isinstance(self.pre_expiry_drain_seconds, bool)
            or not isinstance(self.pre_expiry_drain_seconds, int)
            or self.pre_expiry_drain_seconds < 0
        ):
            raise ValueError(f"pools.{self.name}.pre_expiry_drain_seconds must be >= 0")

    @property
    def resources(self) -> ResourceQuantity:
        return ResourceQuantity(
            vcpu=float(self.default_vcpu),
            memory_mb=self.default_memory_mb,
            disk_mb=self.disk_gb * 1024,
        )

    @property
    def effective_capabilities(self) -> tuple[str, ...]:
        caps: list[str] = list(self.capabilities)
        if self.mode == "sandbox_node" and "sandbox" not in caps:
            caps.append("sandbox")
        if (
            self.mode == "sandbox_node"
            and self.max_sandboxes_per_node == 1
            and DEDICATED_RESOURCES_CAPABILITY not in caps
        ):
            caps.append(DEDICATED_RESOURCES_CAPABILITY)
        if self.gpu is not None:
            for item in (
                GPU_CAPABILITY,
                GPU_ONLY_CAPABILITY,
                gpu_model_capability(self.gpu.model),
            ):
                if item not in caps:
                    caps.append(item)
        if self.terminate_after_sandbox and SINGLE_USE_NODE_CAPABILITY not in caps:
            caps.append(SINGLE_USE_NODE_CAPABILITY)
        return tuple(caps)

    def matches_placement_request(self, request: SandboxPlacementRequest) -> bool:
        if self.mode != "sandbox_node":
            return False
        if self.gpu is not None:
            if request.gpu is None:
                return False
            if not request.gpu.matches_capacity(self.gpu):
                return False
        elif request.gpu is not None:
            return False
        if request.resources.vcpu > 0 and request.resources.vcpu > self.default_vcpu:
            return False
        if request.resources.memory_mb > 0 and request.resources.memory_mb > self.default_memory_mb:
            return False
        if request.resources.disk_mb > 0 and request.resources.disk_mb > self.disk_gb * 1024:
            return False
        return True

    def matches_gpu_job(self, gpu: GpuSpec) -> bool:
        return (
            self.mode == "gpu_job_worker"
            and self.gpu is not None
            and gpu.matches_capacity(self.gpu)
        )

    def to_scale_policy(self, base_policy: ScalePolicy) -> ScalePolicy:
        return replace(
            base_policy,
            min_nodes=self.min_nodes if self.enabled else 0,
            max_nodes=self.max_nodes if self.enabled else 0,
            warm_resources=ResourceQuantity(),
            scale_down_idle_seconds=self.scale_down_idle_seconds,
            default_node_resources=self.resources,
            target_cpu_utilization=1.0,
            target_memory_utilization=1.0,
            live_pressure_enabled=False,
            create_pressure_enabled=False,
        )

    @classmethod
    def from_dict(cls, name: str, raw: object) -> "WorkerPoolConfig":
        if not isinstance(raw, dict):
            raise ValueError(f"pools.{name} must be an object")
        allowed = {
            "enabled",
            "mode",
            "provider",
            "product_id",
            "disk_gb",
            "default_vcpu",
            "default_memory_mb",
            "gpu",
            "min_nodes",
            "max_nodes",
            "max_sandboxes_per_node",
            "terminate_after_sandbox",
            "scale_down_idle_seconds",
            "pre_expiry_drain_seconds",
            "capabilities",
        }
        unsupported = sorted(set(raw) - allowed)
        if unsupported:
            raise ValueError(
                f"pools.{name} contains unknown fields: " + ", ".join(unsupported)
            )
        provider_raw = raw.get("provider")
        provider = (
            ProviderConfiguration.from_dict(provider_raw)
            if provider_raw is not None
            else None
        )
        gpu_raw = raw.get("gpu")
        gpu = GpuCapacity.from_dict(gpu_raw) if gpu_raw is not None else None
        caps_raw = raw.get("capabilities", ())
        if not isinstance(caps_raw, (list, tuple)) or any(
            not isinstance(item, str) or not item.strip() for item in caps_raw
        ):
            raise ValueError(f"pools.{name}.capabilities must be a list of strings")
        return cls(
            name=name,
            enabled=raw.get("enabled", True),
            mode=raw.get("mode", "sandbox_node"),
            provider=provider,
            product_id=raw.get("product_id", ""),
            disk_gb=raw.get("disk_gb", 128),
            default_vcpu=float(raw.get("default_vcpu", 6.0))
            if not isinstance(raw.get("default_vcpu", 6.0), bool)
            else raw.get("default_vcpu"),
            default_memory_mb=raw.get("default_memory_mb", 36_000),
            gpu=gpu,
            min_nodes=raw.get("min_nodes", 0),
            max_nodes=raw.get("max_nodes", 4),
            max_sandboxes_per_node=raw.get("max_sandboxes_per_node", 1),
            terminate_after_sandbox=raw.get("terminate_after_sandbox", True),
            scale_down_idle_seconds=raw.get("scale_down_idle_seconds", 120),
            pre_expiry_drain_seconds=raw.get("pre_expiry_drain_seconds", 300),
            capabilities=tuple(item.strip() for item in caps_raw),
        )

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "enabled": self.enabled,
            "mode": self.mode,
            "product_id": self.product_id,
            "disk_gb": self.disk_gb,
            "default_vcpu": self.default_vcpu,
            "default_memory_mb": self.default_memory_mb,
            "min_nodes": self.min_nodes,
            "max_nodes": self.max_nodes,
            "max_sandboxes_per_node": self.max_sandboxes_per_node,
            "terminate_after_sandbox": self.terminate_after_sandbox,
            "scale_down_idle_seconds": self.scale_down_idle_seconds,
            "pre_expiry_drain_seconds": self.pre_expiry_drain_seconds,
        }
        if self.provider is not None:
            provider = self.provider.to_dict()
            if self.provider.kind == "ucloud":
                provider.pop("session_file", None)
            payload["provider"] = provider
        if self.gpu is not None:
            payload["gpu"] = self.gpu.to_dict()
        if self.capabilities:
            payload["capabilities"] = list(self.capabilities)
        return payload


def _sum_resources(requests: Sequence[SandboxPlacementRequest]) -> ResourceQuantity:
    total = ResourceQuantity()
    for req in requests:
        total = total + req.resources.scaled(
            cpu=req.count, memory=req.count, disk=req.count
        )
    return total


def _build_demand_slice(
    placement_requests: Sequence[SandboxPlacementRequest],
    prepared_requests: Sequence[SandboxPlacementRequest],
    *,
    source: SandboxDemand,
    include_suppressed: bool = False,
) -> SandboxDemand:
    reqs = tuple(placement_requests)
    prep = tuple(prepared_requests)
    return SandboxDemand(
        pending_resources=_sum_resources(reqs),
        suppressed_pending_resources=(
            source.suppressed_pending_resources if include_suppressed else ResourceQuantity()
        ),
        pending_count=sum(req.count for req in reqs),
        suppressed_pending_count=source.suppressed_pending_count if include_suppressed else 0,
        oldest_pending_seconds=source.oldest_pending_seconds if (reqs or prep) else 0,
        oldest_capacity_pending_seconds=(
            source.oldest_capacity_pending_seconds if reqs else 0
        ),
        placement_requests=reqs,
        prepared_placement_requests=prep,
    )


def select_pool_for_request(
    request: SandboxPlacementRequest,
    pools: Mapping[str, WorkerPoolConfig],
) -> str | None:
    """Choose the tightest matching enabled pool for a GPU/pool request."""

    candidates: list[tuple[tuple[int, int, str], str]] = []
    for name, pool in pools.items():
        if not pool.enabled or not pool.matches_placement_request(request):
            continue
        gpu_count = pool.gpu.count if pool.gpu is not None else 0
        gpu_vram = pool.gpu.vram_mb if pool.gpu is not None else 0
        candidates.append(((gpu_count, gpu_vram, name), name))
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0])
    return candidates[0][1]


def partition_pool_demands(
    demand: SandboxDemand,
    pools: Mapping[str, WorkerPoolConfig],
) -> tuple[SandboxDemand, dict[str, SandboxDemand]]:
    """Separate GPU/pool-targeted demand from CPU shared/dedicated demand.

    GPU requests never fall back onto CPU pools even when no matching GPU pool
    is currently enabled.
    """

    remaining_reqs: list[SandboxPlacementRequest] = []
    remaining_prep: list[SandboxPlacementRequest] = []
    by_pool_reqs: dict[str, list[SandboxPlacementRequest]] = {name: [] for name in pools}
    by_pool_prep: dict[str, list[SandboxPlacementRequest]] = {name: [] for name in pools}

    for req in demand.placement_requests:
        if req.gpu is None:
            remaining_reqs.append(req)
            continue
        pool_name = select_pool_for_request(req, pools)
        if pool_name is not None:
            by_pool_reqs[pool_name].append(req)

    for req in demand.prepared_placement_requests:
        if req.gpu is None:
            remaining_prep.append(req)
            continue
        pool_name = select_pool_for_request(req, pools)
        if pool_name is not None:
            by_pool_prep[pool_name].append(req)

    cpu_demand = _build_demand_slice(
        remaining_reqs, remaining_prep, source=demand, include_suppressed=True
    )
    pool_demands = {
        name: _build_demand_slice(by_pool_reqs[name], by_pool_prep[name], source=demand)
        for name in pools
    }
    return cpu_demand, pool_demands


def node_pool_name(node: SandboxNode) -> str:
    """Return the pool label assigned to a node, or empty string for default pools."""

    label = node.job.labels.get(POOL_LABEL, "").strip()
    if label:
        return label
    if node.heartbeat is not None:
        return node.heartbeat.labels.get(POOL_LABEL, "").strip()
    return ""


def expiring_node_job_ids(
    nodes: Sequence[SandboxNode],
    *,
    now: datetime,
    pre_expiry_drain_seconds: int,
) -> tuple[str, ...]:
    """Identify running nodes within ``pre_expiry_drain_seconds`` of provider expiry."""

    if pre_expiry_drain_seconds <= 0:
        return ()
    result: list[str] = []
    for node in nodes:
        expires_at = node.job.expires_at
        if not node.job.is_running or expires_at is None:
            continue
        remaining = (expires_at - now).total_seconds()
        if remaining <= pre_expiry_drain_seconds:
            result.append(node.job_id)
    return tuple(sorted(result))


def single_use_retire_job_ids(nodes: Sequence[SandboxNode]) -> tuple[str, ...]:
    """Identify single-use nodes that completed their sandbox and are now empty."""

    result: list[str] = []
    for node in nodes:
        heartbeat = node.heartbeat
        if heartbeat is None or not node.is_idle:
            continue
        if not has_capability(heartbeat.capabilities, SINGLE_USE_NODE_CAPABILITY):
            continue
        if heartbeat.activity_epoch > 0:
            result.append(node.job_id)
    return tuple(sorted(result))


def gpu_job_queue_demand(
    queued_jobs: Sequence[Mapping[str, Any]],
    pools: Mapping[str, WorkerPoolConfig],
    *,
    now: datetime,
) -> dict[str, SandboxDemand]:
    """Translate pending serverless GPU jobs into per-pool autoscaler demand."""

    reqs_by_pool: dict[str, list[SandboxPlacementRequest]] = {
        name: [] for name, pool in pools.items() if pool.mode == "gpu_job_worker"
    }
    oldest_by_pool: dict[str, int] = {name: 0 for name in reqs_by_pool}

    for job in queued_jobs:
        gpu_raw = job.get("gpu")
        if isinstance(gpu_raw, GpuSpec):
            gpu = gpu_raw
        elif isinstance(gpu_raw, dict):
            gpu = GpuSpec.from_dict(gpu_raw)
        else:
            gpu = GpuSpec(
                model=str(job.get("gpu_model") or ""),
                count=int(job.get("gpu_count") or 1),
                min_vram_mb=int(job.get("min_vram_mb") or 0),
            )
        requested_pool = str(job.get("pool_name") or job.get("pool") or "").strip()
        candidates = sorted(
            (
                (pool.gpu.count if pool.gpu else 0, pool.gpu.vram_mb if pool.gpu else 0, name)
                for name, pool in pools.items()
                if pool.enabled
                and (not requested_pool or name == requested_pool)
                and pool.matches_gpu_job(gpu)
            ),
            key=lambda item: item,
        )
        if not candidates:
            continue
        pool_name = candidates[0][2]
        pool = pools[pool_name]
        reqs_by_pool[pool_name].append(
            SandboxPlacementRequest(
                resources=pool.resources,
                count=1,
                gpu=gpu,
            )
        )
        created = parse_iso_datetime(job.get("created_at"))
        if created is not None:
            age = max(0, int((now - created).total_seconds()))
            oldest_by_pool[pool_name] = max(oldest_by_pool[pool_name], age)

    demands: dict[str, SandboxDemand] = {}
    for name, reqs in reqs_by_pool.items():
        demands[name] = SandboxDemand(
            pending_resources=_sum_resources(reqs),
            pending_count=len(reqs),
            oldest_pending_seconds=oldest_by_pool[name],
            oldest_capacity_pending_seconds=oldest_by_pool[name],
            placement_requests=tuple(reqs),
        )
    return demands


@dataclass(frozen=True)
class PoolScalePlan:
    """Pure per-pool scaling, pre-expiry drain, and single-use retirement plan."""

    pool_name: str
    scale_up_count: int
    stop_job_ids: tuple[str, ...]
    drain_job_ids: tuple[str, ...]
    retire_job_ids: tuple[str, ...]


def evaluate_named_pool_scale(
    pool: WorkerPoolConfig,
    nodes: Sequence[SandboxNode],
    demand: SandboxDemand,
    *,
    base_policy: ScalePolicy,
    now: datetime,
) -> PoolScalePlan:
    """Evaluate scaling, expiry draining, and single-use retirement for one named pool."""

    from .policy import evaluate_scale

    policy = pool.to_scale_policy(base_policy)
    expiring = expiring_node_job_ids(
        nodes, now=now, pre_expiry_drain_seconds=pool.pre_expiry_drain_seconds
    )
    retiring = (
        single_use_retire_job_ids(nodes) if pool.terminate_after_sandbox else ()
    )
    expiring_set = set(expiring)
    retiring_set = set(retiring)
    active_nodes = [
        node for node in nodes if node.job_id not in expiring_set and node.job_id not in retiring_set
    ]
    decision = evaluate_scale(active_nodes, demand, policy, now=now)
    stop_ids = tuple(
        sorted({*decision.stops, *retiring})
    )
    drain_ids = tuple(
        sorted(job_id for job_id in expiring if job_id not in set(stop_ids))
    )
    return PoolScalePlan(
        pool_name=pool.name,
        scale_up_count=decision.creates,
        stop_job_ids=stop_ids,
        drain_job_ids=drain_ids,
        retire_job_ids=retiring,
    )

