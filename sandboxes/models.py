from __future__ import annotations

from dataclasses import MISSING, asdict, dataclass, field, fields
from datetime import datetime, timedelta, timezone
from enum import Enum
import math
import re
from typing import Any

from .resource_evidence import MemoryBackingCapacity, ResourceEvidence


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_iso_datetime(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    # Go's RFC3339Nano drops trailing zeros, so a timestamp carries one to nine
    # fractional digits, while Python 3.10's fromisoformat() accepts exactly
    # three or six. Write the same instant with six (microseconds: the highest
    # precision Python's datetime retains).
    raw = re.sub(r"\.(\d{1,9})(?=[+-]\d{2}:\d{2}$|$)",
                 lambda match: "." + match.group(1)[:6].ljust(6, "0"), raw)
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


class SandboxLifecycleObservation(str, Enum):
    """Closed worker-observation projection accepted as gateway route state.

    Every other observation still proves presence to reconciliation, but its
    vocabulary belongs to the node subsystem that owns that transition.
    """

    RUNNING = "running"
    PARKED = "parked"

    @classmethod
    def parse(cls, value: object) -> "SandboxLifecycleObservation | None":
        if not isinstance(value, str):
            return None
        try:
            return cls(value.strip().lower())
        except ValueError:
            return None

    @property
    def route_state(self) -> str:
        return self.value


def sandbox_route_state_from_observation(value: object) -> str | None:
    """Project a worker observation onto the gateway's routable states."""

    observation = SandboxLifecycleObservation.parse(value)
    return observation.route_state if observation is not None else None


@dataclass(frozen=True)
class ResourceQuantity:
    vcpu: float = 0.0
    memory_mb: int = 0
    disk_mb: int = 0

    @classmethod
    def from_dict(cls, raw: object) -> "ResourceQuantity":
        if not isinstance(raw, dict) or set(raw) != {
            "vcpu",
            "memory_mb",
            "disk_mb",
        }:
            raise ValueError("resource quantity has an invalid schema")
        vcpu = raw["vcpu"]
        memory_mb = raw["memory_mb"]
        disk_mb = raw["disk_mb"]
        if (
            isinstance(vcpu, bool)
            or not isinstance(vcpu, (int, float))
            or not math.isfinite(float(vcpu))
            or float(vcpu) < 0
        ):
            raise ValueError("resource vcpu must be non-negative and finite")
        if (
            isinstance(memory_mb, bool)
            or not isinstance(memory_mb, int)
            or memory_mb < 0
        ):
            raise ValueError("resource memory_mb must be a non-negative integer")
        if isinstance(disk_mb, bool) or not isinstance(disk_mb, int) or disk_mb < 0:
            raise ValueError("resource disk_mb must be a non-negative integer")
        return cls(
            vcpu=float(vcpu),
            memory_mb=memory_mb,
            disk_mb=disk_mb,
        )

    @property
    def is_valid(self) -> bool:
        return (
            math.isfinite(self.vcpu)
            and self.vcpu >= 0
            and self.memory_mb >= 0
            and self.disk_mb >= 0
        )

    def to_dict(self) -> dict[str, float | int]:
        return {
            "vcpu": self.vcpu,
            "memory_mb": self.memory_mb,
            "disk_mb": self.disk_mb,
        }

    def scaled(self, *, cpu: float, memory: float, disk: float) -> "ResourceQuantity":
        return ResourceQuantity(
            vcpu=self.vcpu * cpu,
            memory_mb=int(self.memory_mb * memory),
            disk_mb=int(self.disk_mb * disk),
        )

    def __add__(self, other: "ResourceQuantity") -> "ResourceQuantity":
        return ResourceQuantity(
            vcpu=self.vcpu + other.vcpu,
            memory_mb=self.memory_mb + other.memory_mb,
            disk_mb=self.disk_mb + other.disk_mb,
        )

    def fits_within(self, capacity: "ResourceQuantity") -> bool:
        return (
            self.vcpu <= capacity.vcpu
            and self.memory_mb <= capacity.memory_mb
            and self.disk_mb <= capacity.disk_mb
        )


GPU_MODEL_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")


@dataclass(frozen=True)
class GpuCapacity:
    """Typed GPU inventory offered by a worker node or worker pool."""

    model: str
    count: int = 1
    vram_mb: int = 0

    def __post_init__(self) -> None:
        normalized = self.model.strip().lower() if isinstance(self.model, str) else ""
        if not normalized or not GPU_MODEL_RE.fullmatch(normalized):
            raise ValueError("gpu capacity model must be a valid lowercase slug")
        object.__setattr__(self, "model", normalized)
        if isinstance(self.count, bool) or not isinstance(self.count, int) or self.count < 1:
            raise ValueError("gpu capacity count must be a positive integer")
        if isinstance(self.vram_mb, bool) or not isinstance(self.vram_mb, int) or self.vram_mb < 0:
            raise ValueError("gpu capacity vram_mb must be a non-negative integer")

    @classmethod
    def from_dict(cls, raw: object) -> "GpuCapacity":
        if not isinstance(raw, dict):
            raise ValueError("gpu capacity must be an object")
        unsupported = sorted(set(raw) - {"model", "count", "vram_mb"})
        if unsupported:
            raise ValueError("unsupported gpu capacity fields: " + ", ".join(unsupported))
        return cls(
            model=raw.get("model", ""),
            count=raw.get("count", 1),
            vram_mb=raw.get("vram_mb", 0),
        )

    def to_dict(self) -> dict[str, str | int]:
        raw: dict[str, str | int] = {"model": self.model, "count": self.count}
        if self.vram_mb > 0:
            raw["vram_mb"] = self.vram_mb
        return raw


@dataclass(frozen=True)
class GpuSpec:
    """Requested GPU allocation for a sandbox or serverless GPU job."""

    model: str = ""
    count: int = 1
    min_vram_mb: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.model, str):
            raise ValueError("gpu model must be a string")
        normalized = self.model.strip().lower()
        if normalized and not GPU_MODEL_RE.fullmatch(normalized):
            raise ValueError("gpu model must be a valid lowercase slug")
        object.__setattr__(self, "model", normalized)
        if isinstance(self.count, bool) or not isinstance(self.count, int) or self.count < 1:
            raise ValueError("gpu count must be a positive integer")
        if (
            isinstance(self.min_vram_mb, bool)
            or not isinstance(self.min_vram_mb, int)
            or self.min_vram_mb < 0
        ):
            raise ValueError("gpu min_vram_mb must be a non-negative integer")

    @classmethod
    def from_dict(cls, raw: object) -> "GpuSpec":
        if not isinstance(raw, dict):
            raise ValueError("gpu must be an object")
        unsupported = sorted(set(raw) - {"model", "count", "min_vram_mb"})
        if unsupported:
            raise ValueError("unsupported gpu fields: " + ", ".join(unsupported))
        return cls(
            model=raw.get("model", ""),
            count=raw.get("count", 1),
            min_vram_mb=raw.get("min_vram_mb", 0),
        )

    def to_dict(self) -> dict[str, str | int]:
        raw: dict[str, str | int] = {"count": self.count}
        if self.model:
            raw["model"] = self.model
        if self.min_vram_mb > 0:
            raw["min_vram_mb"] = self.min_vram_mb
        return raw

    def matches_capacity(self, capacity: GpuCapacity) -> bool:
        if self.model and capacity.model != self.model:
            return False
        if self.count > capacity.count:
            return False
        if self.min_vram_mb > 0 and capacity.vram_mb < self.min_vram_mb:
            return False
        return True


def node_gpu_capacity(heartbeat: "NodeHeartbeat") -> GpuCapacity | None:
    """Read advertised GPU capacity from extensible worker heartbeat labels."""

    from .deployment import GPU_COUNT_LABEL, GPU_MODEL_LABEL, GPU_VRAM_MB_LABEL

    model = heartbeat.labels.get(GPU_MODEL_LABEL, "").strip().lower()
    if not model:
        return None
    raw_count = heartbeat.labels.get(GPU_COUNT_LABEL, "1").strip()
    raw_vram = heartbeat.labels.get(GPU_VRAM_MB_LABEL, "0").strip()
    try:
        return GpuCapacity(
            model=model,
            count=int(raw_count) if raw_count else 1,
            vram_mb=int(raw_vram) if raw_vram else 0,
        )
    except ValueError:
        return None


@dataclass(frozen=True)
class SandboxMemoryObservation:
    """Historical cgroup charge, not a memory limit or a capacity reservation."""

    memory_bytes: int
    sampled_at: str

    def __post_init__(self):
        if type(self.memory_bytes) is not int or not 0 <= self.memory_bytes <= 2**63 - 1:
            raise ValueError("observed memory must be nonnegative signed 64-bit bytes")
        if parse_iso_datetime(self.sampled_at) is None:
            raise ValueError("observed memory requires a sample timestamp")

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict) or set(value) != {"memory_bytes", "sampled_at"}:
            return None
        try:
            return cls(**value)
        except (TypeError, ValueError):
            return None


@dataclass(frozen=True)
class SandboxInventoryEntry:
    """A versioned node-side observation of one sandbox.

    The generation and operation ID let the control plane distinguish a delayed
    response from the current incarnation of a sandbox with the same public ID.
    """

    sandbox_id: str
    generation: int
    operation_id: str
    spec_hash: str
    state: str = ""
    resources: ResourceQuantity = ResourceQuantity()
    storage_schema: str = ""
    snapshot_manifest_digest: str = ""
    snapshot_repository: str = ""
    snapshot_tag: str = ""
    storage_snapshot: dict[str, Any] = field(default_factory=dict)
    storage_dependency: dict[str, Any] | None = None
    memory_observation: SandboxMemoryObservation | None = None
    # A parked managed-process sandbox's exact job record, as the job status
    # body (docs/architecture.md). The gateway validates and fences it.
    managed_process: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.storage_dependency is not None and not isinstance(
            self.storage_dependency, dict
        ):
            raise ValueError("sandbox storage dependency must be an object")
        if not self.sandbox_id:
            raise ValueError("sandbox inventory id is required")
        if self.generation < 1:
            raise ValueError("sandbox inventory generation must be positive")
        if (
            re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", self.operation_id)
            is None
        ):
            raise ValueError("sandbox inventory operation_id is invalid")
        if re.fullmatch(r"[0-9a-f]{64}", self.spec_hash) is None:
            raise ValueError("sandbox inventory spec_hash is invalid")
        if not self.state:
            raise ValueError("sandbox inventory state is required")
        if not self.resources.is_valid:
            raise ValueError("sandbox inventory resources are invalid")
        snapshot_values = (
            self.storage_schema,
            self.snapshot_manifest_digest,
            self.snapshot_repository,
            self.snapshot_tag,
        )
        if any(snapshot_values) != all(snapshot_values):
            raise ValueError("sandbox inventory snapshot identity is incomplete")
        if self.storage_snapshot and not all(snapshot_values):
            raise ValueError("sandbox inventory snapshot descriptor has no identity")
        if all(snapshot_values) and not self.storage_snapshot:
            raise ValueError("sandbox inventory snapshot descriptor is required")

    @property
    def route_state(self) -> str | None:
        return sandbox_route_state_from_observation(self.state)

    @classmethod
    def from_dict(cls, raw: object) -> "SandboxInventoryEntry | None":
        if not isinstance(raw, dict):
            return None
        sandbox_id = str(raw.get("sandbox_id") or "").strip()
        if not sandbox_id:
            return None
        required_keys = {
            "sandbox_id",
            "generation",
            "operation_id",
            "spec_hash",
            "state",
            "resources",
        }
        snapshot_keys = {
            "storage_schema",
            "snapshot_manifest_digest",
            "snapshot_repository",
            "snapshot_tag",
            "storage_snapshot",
        }
        supplied_snapshot_keys = set(raw) & snapshot_keys
        allowed_keys = required_keys | snapshot_keys | {
            "storage_dependency", "memory_observation", "managed_process",
        }
        if not required_keys.issubset(raw) or set(raw) - allowed_keys:
            return None
        if supplied_snapshot_keys and supplied_snapshot_keys != snapshot_keys:
            return None
        generation_raw = raw.get("generation")
        if isinstance(generation_raw, bool):
            return None
        try:
            generation = int(generation_raw)
        except (TypeError, ValueError):
            return None
        if generation < 1:
            return None
        operation_id = raw.get("operation_id")
        spec_hash = raw.get("spec_hash")
        state = raw.get("state")
        if (
            not isinstance(operation_id, str)
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", operation_id) is None
            or not isinstance(spec_hash, str)
            or re.fullmatch(r"[0-9a-f]{64}", spec_hash) is None
            or not isinstance(state, str)
            or not state
        ):
            return None
        try:
            resources = ResourceQuantity.from_dict(raw["resources"])
        except ValueError:
            return None
        storage_schema = raw.get("storage_schema", "")
        snapshot_manifest_digest = raw.get("snapshot_manifest_digest", "")
        snapshot_repository = raw.get("snapshot_repository", "")
        snapshot_tag = raw.get("snapshot_tag", "")
        storage_snapshot = raw.get("storage_snapshot", {})
        storage_dependency = raw.get("storage_dependency")
        if storage_dependency is not None and not isinstance(storage_dependency, dict):
            return None
        if (
            not isinstance(storage_schema, str)
            or not isinstance(snapshot_manifest_digest, str)
            or not isinstance(snapshot_repository, str)
            or not isinstance(snapshot_tag, str)
            or not isinstance(storage_snapshot, dict)
        ):
            return None
        snapshot_values = (
            storage_schema,
            snapshot_manifest_digest,
            snapshot_repository,
            snapshot_tag,
        )
        if any(snapshot_values) != all(snapshot_values):
            return None
        if bool(storage_snapshot) != all(snapshot_values):
            return None
        return cls(
            sandbox_id=sandbox_id,
            generation=generation,
            operation_id=operation_id,
            spec_hash=spec_hash,
            state=state,
            resources=resources,
            storage_schema=storage_schema,
            snapshot_manifest_digest=snapshot_manifest_digest,
            snapshot_repository=snapshot_repository,
            snapshot_tag=snapshot_tag,
            storage_snapshot=dict(storage_snapshot),
            storage_dependency=(
                dict(storage_dependency) if storage_dependency is not None else None
            ),
            memory_observation=SandboxMemoryObservation.from_dict(raw.get("memory_observation")),
            # Evidence for the gateway's job cache only: a malformed record
            # never costs the sandbox its inventory entry.
            managed_process=(
                dict(raw["managed_process"])
                if isinstance(raw.get("managed_process"), dict) else None
            ),
        )

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "sandbox_id": self.sandbox_id,
            "generation": self.generation,
            "operation_id": self.operation_id,
            "spec_hash": self.spec_hash,
            "state": self.state,
            "resources": self.resources.to_dict(),
        }
        if self.storage_dependency is not None:
            payload["storage_dependency"] = dict(self.storage_dependency)
        if self.memory_observation is not None:
            payload["memory_observation"] = asdict(self.memory_observation)
        if self.managed_process is not None:
            payload["managed_process"] = dict(self.managed_process)
        if self.storage_snapshot:
            payload.update(
                {
                    "storage_schema": self.storage_schema,
                    "snapshot_manifest_digest": self.snapshot_manifest_digest,
                    "snapshot_repository": self.snapshot_repository,
                    "snapshot_tag": self.snapshot_tag,
                    "storage_snapshot": dict(self.storage_snapshot),
                }
            )
        return payload


@dataclass(frozen=True)
class ResidentWaitMetrics:
    resident_waits: int
    checkpoint_inflight: int
    checkpoints_completed: int
    reclaim_target_bytes: int
    projected_reclaim_bytes: int
    reason: str
    cache_reclaim_inflight: int = 0
    cache_reclaim_attempts: int = 0
    cache_reclaimed_bytes: int = 0
    cache_refault_backoffs: int = 0
    admitted_demand_bytes: int | None = None
    pending_demand_bytes: int | None = None
    unknown_transition_memory_costs: int | None = None
    admitted_ram_backing_bytes: int | None = None
    pending_ram_backing_bytes: int | None = None
    # Pause tier (C1.1). Readers accept these before pause-tier nodes emit them.
    paused_sandboxes: int = 0
    pauses: int = 0
    thaws: int = 0
    thaw_ms_total: int = 0
    thaw_ms_max: int = 0
    pause_reclaims: int = 0
    pause_reclaimed_bytes: int = 0
    pause_reclaim_ms_total: int = 0
    pause_reclaim_cancellations: int = 0
    pause_reclaim_stalls: int = 0
    pause_escalations: int = 0
    thaw_prefetches: int = 0
    thaw_prefetched_bytes: int = 0
    thaw_prefetch_ms_total: int = 0
    # Why pause reclaims ended (pause_tier.STOP_COUNTERS).
    pause_reclaim_target_reached: int = 0
    pause_reclaim_not_shrinking: int = 0
    pause_reclaim_partial: int = 0
    pause_reclaim_errors: int = 0

    @classmethod
    def from_dict(cls, raw: object) -> "ResidentWaitMetrics | None":
        if not isinstance(raw, dict):
            return None
        # Every defaulted field was added after the first writers shipped.
        raw = {item.name: item.default for item in fields(cls)
               if item.default is not MISSING} | raw
        optional = {item.name for item in fields(cls) if item.default is None}
        if set(raw) != {item.name for item in fields(cls)}:
            return None
        if not isinstance(raw["reason"], str) or raw["reason"] not in {
            "resident_headroom",
            "storage_backpressure",
            "queued_demand",
            "memory_headroom",
            "memory_reclaim",
            "memory_backing_headroom",
            "memory_backing_unavailable",
        }:
            return None
        for name, value in raw.items():
            if name in optional and value is None:
                continue
            if name != "reason" and (type(value) is not int or value < 0):
                return None
        return cls(**raw)


# Attach-time prefetch, startup traces and metadata hints are gone. Their
# names stay in the set for one release, always 0 (``prefetch_enabled``
# false): a gateway rejects any other set, so dropping them would drop the
# heartbeats of 0.10.0 workers, or of this release's after a gateway rollback.
RETIRED_ENVIRONMENT_IO_METRICS = frozenset((
    "prefetch_enabled", "prefetch_jobs_active", "prefetch_ranges_inflight", "metadata_hint_present",
    "metadata_hint_absent", "metadata_hint_unsupported", "trace_hint_present", "trace_hint_absent",
    "trace_hint_invalid", "trace_recordings_started", "traces_recorded", "trace_chunks_recorded",
    "metadata_prefetch_wait_timeouts", "prefetch_start_failures",
    *(f"{kind}_prefetch_{name}" for kind in ("metadata", "trace") for name in (
        "jobs", "chunks", "bytes", "failed_chunks", "skipped_chunks", "truncated", "seconds")),
))


def retired_environment_io_metrics() -> dict[str, int | float | bool]:
    """The retired names as a backend reports them: 0, 0.0 or False."""
    return {name: False if name == "prefetch_enabled" else 0.0 if name.endswith("_seconds") else 0
            for name in RETIRED_ENVIRONMENT_IO_METRICS}


# Exactly EnvironmentBackend.metrics() (docs/images.md).
# Agents report None for a backend whose names differ, never a partial map. A
# gateway rejects any other set: a new name needs readers of the old set first.
ENVIRONMENT_IO_METRICS = frozenset((
    "hits", "misses", "downloaded_bytes", "corruptions", "fetch_retries", "cached_bytes", "pending_misses",
    "active_components", "prefetch_joined_reads", *RETIRED_ENVIRONMENT_IO_METRICS,
))


def environment_io_metrics(raw: object) -> dict[str, int | float | bool] | None:
    """Every name, non-negative; ``*_seconds`` are floats, ``prefetch_enabled`` a bool."""
    if not isinstance(raw, dict) or set(raw) != ENVIRONMENT_IO_METRICS:
        return None
    for name, value in raw.items():
        kind = bool if name == "prefetch_enabled" else float if name.endswith("_seconds") else int
        if type(value) is not kind or not math.isfinite(value) or value < 0:
            return None
    return dict(raw)


# A new runtime metric field goes here with its default for one release, so a
# gateway upgraded before its workers accepts their heartbeats and its own
# persisted rows (control_state._heartbeat_payload_is_canonical). Empty while
# every field is older than the previous release.
NODE_RUNTIME_METRIC_DEFAULTS: dict[str, object] = {
    "cpu_steal_percent": None,
}


@dataclass(frozen=True)
class NodeRuntimeMetrics:
    collected_at: datetime
    cpu_percent: float | None = None
    cpu_vcpu: float | None = None
    cpu_count: int = 0
    memory_total_mb: int = 0
    memory_used_mb: int = 0
    memory_available_mb: int = 0
    memory_percent: float | None = None
    memory_working_set_mb: int = 0
    swap_total_mb: int = 0
    swap_used_mb: int = 0
    swap_free_mb: int = 0
    memory_psi_some_avg10: float | None = None
    memory_psi_full_avg10: float | None = None
    io_psi_some_avg10: float | None = None
    io_psi_full_avg10: float | None = None
    load_average_1m: float | None = None
    load_average_5m: float | None = None
    load_average_15m: float | None = None
    storage_hard_capacity_mb: int = 0
    storage_hard_reserved_mb: int = 0
    storage_cache_mb: int = 0
    storage_active_operations: int = 0
    storage_waiting_operations: int = 0
    storage_max_concurrent_operations: int = 0
    storage_publication_active: int = 0
    storage_publication_waiting: int = 0
    storage_publication_limit: int = 0
    storage_publication_queue_wait_ms_total: int = 0
    storage_publication_queue_wait_ms_max: int = 0
    storage_publication_duration_ms_total: int = 0
    storage_publication_duration_ms_max: int = 0
    storage_snapshot_publications: int = 0
    storage_snapshot_compactions: int = 0
    storage_snapshot_uploaded_bytes: int = 0
    storage_published_volumes: int = 0
    storage_error_volumes: int = 0
    storage_device_pool_enabled: bool = False
    storage_device_pool_low_watermark: int = 0
    storage_device_pool_high_watermark: int = 0
    storage_device_pool_idle_devices: int = 0
    storage_ublk_active_devices: int = 0
    storage_ublk_live_devices: int = 0
    storage_ublk_max_devices: int = 0
    storage_device_pool_acquires: int = 0
    storage_device_pool_reused_acquires: int = 0
    storage_device_pool_new_acquires: int = 0
    storage_device_pool_releases: int = 0
    storage_device_pool_discards: int = 0
    # Dynamic disk claims (docs/architecture.md). A zero grant means new
    # workspaces are full size; a zero idle claim means the formula applies.
    storage_workspace_grant_mb: int = 0
    storage_memory_idle_claim_mb: int = 0
    storage_workspace_growths: int = 0
    storage_workspace_growth_refusals: int = 0
    image_materialization_active_operations: int = 0
    image_materialization_waiting_operations: int = 0
    image_materialization_max_concurrent_operations: int = 0
    image_pull_active_operations: int = 0
    image_pull_waiting_operations: int = 0
    image_pull_max_concurrent_operations: int = 0
    resource_evidence: ResourceEvidence | None = None
    memory_backing: MemoryBackingCapacity | None = None
    resident_wait: ResidentWaitMetrics | None = None
    # None on Docker workers and while the backend is unreachable or predates
    # its metrics RPC (it outlives agent upgrades).
    environment_io: dict[str, int | float | bool] | None = None
    # A fixed loop timed once at agent start (runtime_metrics.cpu_check_ms);
    # 0 is unknown. The scale policy retires a node over max_cpu_check_ms.
    cpu_check_ms: int = 0
    # Host hypervisor CPU steal percentage sampled from /proc/stat (field 8).
    cpu_steal_percent: float | None = None

    @classmethod
    def from_dict(cls, raw: object) -> "NodeRuntimeMetrics | None":
        field_names = {item.name for item in fields(cls)}
        if not isinstance(raw, dict):
            return None
        raw = dict(raw)
        for name, default in NODE_RUNTIME_METRIC_DEFAULTS.items():
            raw.setdefault(name, default)
        if set(raw) != field_names:
            return None
        collected_at = parse_iso_datetime(raw["collected_at"])
        if collected_at is None:
            return None
        float_fields = {
            "cpu_percent",
            "cpu_steal_percent",
            "cpu_vcpu",
            "memory_percent",
            "memory_psi_some_avg10",
            "memory_psi_full_avg10",
            "io_psi_some_avg10",
            "io_psi_full_avg10",
            "load_average_1m",
            "load_average_5m",
            "load_average_15m",
        }
        evidence = raw["resource_evidence"]
        if evidence is not None:
            evidence = ResourceEvidence.from_dict(evidence)
            if evidence is None:
                return None
        resident_wait = raw["resident_wait"]
        if resident_wait is not None:
            resident_wait = ResidentWaitMetrics.from_dict(resident_wait)
            if resident_wait is None:
                return None
        memory_backing = raw["memory_backing"]
        if memory_backing is not None:
            memory_backing = MemoryBackingCapacity.from_dict(memory_backing)
            if memory_backing is None:
                return None
        environment_io = raw["environment_io"]
        if environment_io is not None:
            environment_io = environment_io_metrics(environment_io)
            if environment_io is None:
                return None
        values: dict[str, object] = {
            "collected_at": collected_at,
            "resource_evidence": evidence,
            "resident_wait": resident_wait,
            "memory_backing": memory_backing,
            "environment_io": environment_io,
        }
        for name in float_fields:
            value = raw[name]
            if value is not None and (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
            ):
                return None
            values[name] = None if value is None else float(value)
        device_pool_enabled = raw["storage_device_pool_enabled"]
        if not isinstance(device_pool_enabled, bool):
            return None
        values["storage_device_pool_enabled"] = device_pool_enabled
        integer_fields = field_names - float_fields
        integer_fields -= {
            "collected_at",
            "storage_device_pool_enabled",
            "resource_evidence",
            "resident_wait",
            "memory_backing",
            "environment_io",
        }
        for name in integer_fields:
            value = raw[name]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                return None
            values[name] = value
        return cls(**values)

    def to_dict(self) -> dict[str, object]:
        raw = asdict(self)
        raw["collected_at"] = self.collected_at.isoformat()
        raw["resource_evidence"] = (
            self.resource_evidence.to_dict()
            if self.resource_evidence is not None
            else None
        )
        return raw


class InstancePhase(str, Enum):
    PROVISIONING = "provisioning"
    RUNNING = "running"
    UNAVAILABLE = "unavailable"
    LOST = "lost"
    TERMINAL = "terminal"


@dataclass(frozen=True)
class ProviderInstance:
    """Provider-neutral compute instance observed by the autoscaler.

    ``state`` and ``raw`` are retained at the provider-adapter boundary and for
    diagnostics. Core scheduling, lifecycle, and recovery use normalized fields.
    """

    id: str
    name: str
    application_name: str
    application_version: str
    product_id: str
    product_category: str
    state: str
    phase: InstancePhase
    hostname: str | None = None
    created_at: datetime | None = None
    started_at: datetime | None = None
    expires_at: datetime | None = None
    cpu: int | None = None
    memory_gb: int | None = None
    disk_gb: int | None = None
    ssh_enabled: bool | None = None
    private_network_ids: tuple[str, ...] = ()
    queue_status: str | None = None
    latest_note: str | None = None
    labels: dict[str, str] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
    # Provider time of the latest past interruption (power-off, suspension)
    # of a RUNNING instance. Its guest may have survived; the controller
    # trusts it again only after verifying continuity past this instant.
    interrupted_at: datetime | None = None

    @property
    def is_final(self) -> bool:
        return self.phase is InstancePhase.TERMINAL

    @property
    def is_running(self) -> bool:
        return self.phase is InstancePhase.RUNNING

    @property
    def is_provisioning(self) -> bool:
        return self.phase is InstancePhase.PROVISIONING

    @property
    def is_lost(self) -> bool:
        return self.phase is InstancePhase.LOST

    @property
    def is_unavailable(self) -> bool:
        return self.phase is InstancePhase.UNAVAILABLE


@dataclass(frozen=True)
class NodeHeartbeat:
    node_id: str
    job_id: str
    updated_at: datetime
    active_sandboxes: int
    active_image_builds: int = 0
    active_sandbox_creates: int = 0
    idle_since: datetime | None = None
    draining: bool = False
    node_url: str | None = None
    agent_version: str = ""
    deployment_id: str = ""
    init_version: str = ""
    capabilities: tuple[str, ...] = ()
    total_resources: ResourceQuantity = ResourceQuantity()
    resources_known: bool = False
    used_resources: ResourceQuantity = ResourceQuantity()
    labels: dict[str, str] = field(default_factory=dict)
    cached_images: tuple[str, ...] = ()
    cached_images_known: bool = False
    runtime_metrics: NodeRuntimeMetrics | None = None
    reported_at: datetime | None = None
    received_at: datetime | None = None
    node_epoch: str = ""
    retired_node_epochs: tuple[str, ...] = ()
    activity_epoch: int = 0
    inventory: tuple[SandboxInventoryEntry, ...] = ()
    inventory_complete: bool = False
    reserved_resources: ResourceQuantity = ResourceQuantity()
    build_reserved_resources: ResourceQuantity = ResourceQuantity()
    physical_disk_total_mb: int = 0
    physical_disk_free_mb: int = 0
    drain_token: str = ""
    drain_activity_epoch: int = 0
    admission_open: bool = True

    def is_fresh(self, now: datetime, ttl_seconds: int) -> bool:
        age = (now - self.freshness_at).total_seconds()
        return ttl_seconds >= 0 and 0 <= age <= ttl_seconds

    @property
    def freshness_at(self) -> datetime:
        """Return the gateway-controlled receipt time when it is available."""

        return self.received_at or self.updated_at

    @property
    def free_resources(self) -> ResourceQuantity:
        unavailable = (
            self.used_resources
            + self.reserved_resources
            + self.build_reserved_resources
        )
        disk_mb = max(0, self.total_resources.disk_mb - unavailable.disk_mb)
        metrics = self.runtime_metrics
        if (
            "storage-native-v1" in self.capabilities
            and metrics is not None
            and metrics.storage_hard_capacity_mb > 0
        ):
            # The storage daemon is the physical admission authority. Route
            # accounting can lag a mounted volume transition or a durable
            # deletion retry, so nominal node disk must never over-credit the
            # bytes the daemon has already promised.
            disk_mb = min(
                disk_mb,
                max(
                    0,
                    metrics.storage_hard_capacity_mb - metrics.storage_hard_reserved_mb,
                ),
            )
            if (
                metrics.storage_ublk_max_devices > 0
                and metrics.storage_ublk_active_devices
                >= metrics.storage_ublk_max_devices
            ):
                disk_mb = 0
        return ResourceQuantity(
            vcpu=max(0.0, self.total_resources.vcpu - unavailable.vcpu),
            memory_mb=max(0, self.total_resources.memory_mb - unavailable.memory_mb),
            disk_mb=disk_mb,
        )

    @property
    def active_workloads(self) -> int:
        reserved = self.reserved_resources + self.build_reserved_resources
        reserved_work = int(
            reserved.vcpu > 0 or reserved.memory_mb > 0 or reserved.disk_mb > 0
        )
        return (
            max(0, self.active_sandboxes)
            + max(0, self.active_image_builds)
            + max(0, self.active_sandbox_creates)
            + reserved_work
        )


# Controller-owned heartbeat label: the autoscaler chose this worker to empty
# as its parks move away. It keeps serving its own sandboxes; only creates and
# migration destinations avoid it. The value is the ISO selection time.
SOFT_DRAIN_LABEL = "ucloud-sandboxes/soft-drain"


def is_soft_drained(heartbeat: NodeHeartbeat | None) -> bool:
    return bool(heartbeat is not None and heartbeat.labels.get(SOFT_DRAIN_LABEL))


# Controller-owned heartbeat label: an operator drained this worker (gateway
# POST /v1/nodes/<job>/drain). Placement stops using it at once; it retires
# like a failing host, parks moving away, and stops once empty. ISO time.
OPERATOR_DRAIN_LABEL = "ucloud-sandboxes/operator-drain"


def is_operator_drained(heartbeat: NodeHeartbeat | None) -> bool:
    return bool(heartbeat is not None and heartbeat.labels.get(OPERATOR_DRAIN_LABEL))


# Controller-owned heartbeat label: gateway receipt times of this job's last
# proven boot changes, comma-separated ISO, oldest first. One reboot loses
# processes only; two within a day mark a failing host, which soft-drains and
# retires through the ordinary drain handshake.
EPOCH_RETIREMENTS_LABEL = "ucloud-sandboxes/controller-epoch-retirements"
EPOCH_RETIREMENT_HISTORY, REPEATED_REBOOTS, REPEATED_REBOOT_WINDOW = 4, 2, timedelta(hours=24)


def epoch_retirements(heartbeat: NodeHeartbeat | None) -> tuple[datetime, ...]:
    raw = heartbeat.labels.get(EPOCH_RETIREMENTS_LABEL, "") if heartbeat else ""
    return tuple(at for item in raw.split(",") if (at := parse_iso_datetime(item)))


def repeatedly_rebooted(heartbeat: NodeHeartbeat | None, now: datetime) -> bool:
    window = REPEATED_REBOOT_WINDOW
    return sum(now - at <= window for at in epoch_retirements(heartbeat)) >= REPEATED_REBOOTS


def retiring_reason(heartbeat: NodeHeartbeat | None, now: datetime, *, max_cpu_check_ms: int = 0) -> str | None:
    """Why a worker serves what it holds but takes no new demand, else None:
    an operator drain, repeated reboots, or a boot CPU check over the policy's
    limit (a VM on a slow host; 0 turns the check off)."""
    if is_operator_drained(heartbeat):
        return "drained by an operator"
    if repeatedly_rebooted(heartbeat, now):
        return f"rebooted {REPEATED_REBOOTS} times within a day"
    metrics = heartbeat.runtime_metrics if heartbeat is not None else None
    if max_cpu_check_ms > 0 and metrics is not None and metrics.cpu_check_ms > max_cpu_check_ms:
        return f"CPU check took {metrics.cpu_check_ms} ms, over the {max_cpu_check_ms} ms limit"
    return None


@dataclass(frozen=True)
class SandboxNode:
    job: ProviderInstance
    heartbeat: NodeHeartbeat | None
    active_sandboxes: int
    heartbeat_fresh: bool

    @property
    def job_id(self) -> str:
        return self.job.id

    @property
    def state(self) -> str:
        return self.job.state

    @property
    def is_ready(self) -> bool:
        return bool(self.job.is_running and self.heartbeat_fresh)

    @property
    def is_schedulable(self) -> bool:
        heartbeat = self.heartbeat
        return bool(
            self.is_ready
            and heartbeat is not None
            and not heartbeat.draining
            and heartbeat.admission_open
        )

    @property
    def is_provisioning(self) -> bool:
        return bool(
            self.job.is_provisioning
            or (
                self.job.is_running
                and self.heartbeat is None
                and not self.heartbeat_fresh
            )
        )

    @property
    def is_unreachable(self) -> bool:
        return bool(
            self.job.is_running
            and self.heartbeat is not None
            and not self.heartbeat_fresh
        )

    @property
    def is_idle(self) -> bool:
        heartbeat_workloads = self.heartbeat.active_workloads if self.heartbeat else 0
        return self.is_ready and self.active_sandboxes == 0 and heartbeat_workloads == 0


@dataclass(frozen=True)
class SandboxPlacementRequest:
    resources: ResourceQuantity
    count: int = 1
    excluded_job_ids: tuple[str, ...] = ()
    # The image, when known, lets the autoscaler forecast usage from history.
    image: str = ""
    resource_class: str = "shared"
    gpu: GpuSpec | None = None

    def __post_init__(self) -> None:
        if isinstance(self.count, bool) or not isinstance(self.count, int):
            raise ValueError("placement request count must be an integer")
        if self.count <= 0:
            raise ValueError("placement request count must be positive")


@dataclass(frozen=True)
class SandboxDemand:
    pending_resources: ResourceQuantity = ResourceQuantity()
    suppressed_pending_resources: ResourceQuantity = ResourceQuantity()
    pending_count: int = 0
    suppressed_pending_count: int = 0
    oldest_pending_seconds: int = 0
    # Unlike oldest_pending_seconds, excludes capacity preparations. A warm
    # reservation's age must not make a new create look persistently queued.
    oldest_capacity_pending_seconds: int = 0
    placement_requests: tuple[SandboxPlacementRequest, ...] = ()
    prepared_placement_requests: tuple[SandboxPlacementRequest, ...] = ()

    @property
    def prepared_resources(self) -> ResourceQuantity:
        total = ResourceQuantity()
        for request in self.prepared_placement_requests:
            total = total + request.resources.scaled(
                cpu=request.count,
                memory=request.count,
                disk=request.count,
            )
        return total

    @property
    def desired_resources(self) -> ResourceQuantity:
        return self.pending_resources + self.prepared_resources


@dataclass(frozen=True)
class LiveScaleSignals:
    """Bounded recent observations used to retain latency headroom.

    Requested resources remain the hard placement and disk-admission model.
    These signals only let the autoscaler add capacity sooner and retain it
    longer when the ready pool is measurably busy.
    """

    window_seconds: int = 0
    observation_samples: int = 0
    latest_observation_age_seconds: int | None = None
    pressure_samples: int = 0
    latest_pressure_age_seconds: int | None = None
    cpu_utilization: float | None = None
    memory_utilization: float | None = None
    memory_psi_full_avg10: float | None = None
    io_psi_full_avg10: float | None = None
    storage_queue_utilization: float | None = None
    image_materialization_queue_utilization: float | None = None
    create_pressure_samples: int = 0
    latest_create_pressure_age_seconds: int | None = None
    sandbox_create_rejections: int = 0
    sandbox_create_limit: int = 0
    provisioning_samples: int = 0
    provisioning_p95_seconds: float | None = None
    scale_up_wait_samples: int = 0
    scale_up_wait_p95_seconds: float | None = None
    latest_schedule_age_seconds: int | None = None

    def to_dict(self) -> dict[str, float | int | None]:
        return {
            "window_seconds": self.window_seconds,
            "observation_samples": self.observation_samples,
            "latest_observation_age_seconds": (self.latest_observation_age_seconds),
            "pressure_samples": self.pressure_samples,
            "latest_pressure_age_seconds": self.latest_pressure_age_seconds,
            "cpu_utilization": self.cpu_utilization,
            "memory_utilization": self.memory_utilization,
            "memory_psi_full_avg10": self.memory_psi_full_avg10,
            "io_psi_full_avg10": self.io_psi_full_avg10,
            "storage_queue_utilization": self.storage_queue_utilization,
            "image_materialization_queue_utilization": (
                self.image_materialization_queue_utilization
            ),
            "create_pressure_samples": self.create_pressure_samples,
            "latest_create_pressure_age_seconds": (
                self.latest_create_pressure_age_seconds
            ),
            "sandbox_create_rejections": self.sandbox_create_rejections,
            "sandbox_create_limit": self.sandbox_create_limit,
            "provisioning_samples": self.provisioning_samples,
            "provisioning_p95_seconds": self.provisioning_p95_seconds,
            "scale_up_wait_samples": self.scale_up_wait_samples,
            "scale_up_wait_p95_seconds": self.scale_up_wait_p95_seconds,
            "latest_schedule_age_seconds": self.latest_schedule_age_seconds,
        }


@dataclass(frozen=True)
class ScalePolicy:
    min_nodes: int = 0
    max_nodes: int = 10
    warm_resources: ResourceQuantity = ResourceQuantity()
    max_create_per_cycle: int = 4
    max_stop_per_cycle: int = 1
    max_provisioning_nodes: int = 8
    provisioning_capacity_weight: float = 1.0
    stale_provisioning_after_seconds: int = 300
    # Retire a worker whose boot CPU check (runtime_metrics.cpu_check_ms) is
    # slower than this; 0 is off.
    max_cpu_check_ms: int = 0
    stale_provisioning_capacity_weight: float = 0.0
    unreachable_stop_after_seconds: int = 1800
    scale_down_idle_seconds: int = 600
    builder_scale_down_idle_seconds: int = 900
    heartbeat_ttl_seconds: int = 120
    live_pressure_enabled: bool = True
    live_pressure_window_seconds: int = 60
    live_pressure_min_samples: int = 3
    live_pressure_fresh_seconds: int = 30
    target_cpu_utilization: float = 0.70
    target_memory_utilization: float = 0.80
    max_memory_psi_full_avg10: float = 5.0
    max_io_psi_full_avg10: float = 10.0
    target_storage_queue_utilization: float = 0.75
    create_pressure_enabled: bool = True
    create_pressure_window_seconds: int = 30
    create_pressure_min_samples: int = 2
    create_pressure_fresh_seconds: int = 15
    create_target_concurrency_per_node: int = 8
    create_pressure_max_headroom_nodes: int = 1
    pressure_scale_down_cooldown_seconds: int = 300
    provisioning_latency_lookback_seconds: int = 7 * 24 * 60 * 60
    provisioning_scale_down_multiplier: float = 2.0
    drain_on_park_enabled: bool = True
    drain_on_park_moves_per_cycle: int = 4
    # Pending demand blocks a drain only when it does not fit without the
    # worker; off, any pending create the worker fits pins it.
    drain_on_park_with_pending_enabled: bool = False
    default_node_resources: ResourceQuantity = ResourceQuantity(
        vcpu=32.0,
        memory_mb=98304,
        # 2-TB worker less 440-GiB image storage, 96-GiB swap,
        # 32-GiB disposable block cache, and 16-GiB safety headroom.
        disk_mb=1_449_984,
    )


@dataclass(frozen=True)
class ScaleAction:
    kind: str
    count: int = 0
    job_ids: tuple[str, ...] = ()
    reason: str = ""


@dataclass(frozen=True)
class ScaleDecision:
    actions: tuple[ScaleAction, ...]
    ready_nodes: int
    provisioning_nodes: int
    total_nodes: int
    reasons: tuple[str, ...]
    unreachable_nodes: int = 0
    pending_resources: ResourceQuantity = ResourceQuantity()
    suppressed_pending_resources: ResourceQuantity = ResourceQuantity()
    pending_count: int = 0
    suppressed_pending_count: int = 0
    prepared_resources: ResourceQuantity = ResourceQuantity()
    desired_resources: ResourceQuantity = ResourceQuantity()
    projected_free_resources: ResourceQuantity = ResourceQuantity()
    resource_deficit: ResourceQuantity = ResourceQuantity()
    live_signals: LiveScaleSignals | None = None
    pressure_scale_up: bool = False
    create_pressure_scale_up: bool = False
    effective_scale_down_idle_seconds: int = 0
    # The worker soft-drained after this cycle (kept or newly selected), and
    # labels to remove because its surplus is gone.
    soft_drain_job_id: str = ""
    soft_drain_selected: bool = False
    soft_drain_clear_job_ids: tuple[str, ...] = ()

    @property
    def creates(self) -> int:
        return sum(action.count for action in self.actions if action.kind == "create")

    @property
    def stops(self) -> tuple[str, ...]:
        stopped: list[str] = []
        for action in self.actions:
            if action.kind == "stop":
                stopped.extend(action.job_ids)
        return tuple(stopped)
