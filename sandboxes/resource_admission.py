from __future__ import annotations

from .capabilities import (
    DEDICATED_RESOURCES_CAPABILITY,
    DISK_QUOTA_CAPABILITY,
    GPU_CAPABILITY,
    STORAGE_NATIVE_CAPABILITY,
    has_capability,
)
from .models import (
    GpuSpec,
    NodeHeartbeat,
    NodeRuntimeMetrics,
    ResourceQuantity,
    node_gpu_capacity,
)

# Resident headroom kept for the node agent, sentries and a new operation.
PHYSICAL_MEMORY_FLOOR_MB = 2048

def dynamic_request_fits(
    requested: ResourceQuantity,
    available: ResourceQuantity,
    total: ResourceQuantity,
) -> bool:
    """Apply the direct-runtime resource accounting contract.

    CPU and memory are reusable, pressure-governed resources. A request must fit
    the physical node shape, but concurrent resident routes do not reserve them.
    Writable disk remains a hard reservation and is consumed from ``available``.
    """

    if not requested.is_valid or not (
        requested.vcpu > 0 or requested.memory_mb > 0 or requested.disk_mb > 0
    ):
        return False
    return bool(
        requested.vcpu <= total.vcpu
        and requested.memory_mb <= total.memory_mb
        and requested.disk_mb <= available.disk_mb
    )


def reserve_dynamic_resources(
    available: ResourceQuantity,
    requested: ResourceQuantity,
) -> ResourceQuantity:
    """Reserve hard disk while retaining reusable CPU and memory headroom."""

    return ResourceQuantity(
        vcpu=available.vcpu,
        memory_mb=available.memory_mb,
        disk_mb=max(0, available.disk_mb - requested.disk_mb),
    )


def reusable_dynamic_resources(
    available: ResourceQuantity,
    total: ResourceQuantity,
) -> ResourceQuantity:
    """Expose physical CPU/RAM shape plus the remaining hard disk."""

    return ResourceQuantity(
        vcpu=total.vcpu,
        memory_mb=total.memory_mb,
        disk_mb=available.disk_mb,
    )


def node_accepts_dynamic_request(
    heartbeat: NodeHeartbeat,
    requested: ResourceQuantity,
    available: ResourceQuantity,
    *,
    total: ResourceQuantity | None = None,
    check_cpu: bool = True,
) -> bool:
    """Check physical/storage fit and the caller's pressure admission contract.

    Gateway create placement treats cached CPU as a ranking signal. Existing
    wake/migration placement callers retain their current CPU gate.
    Memory, disk, shape and storage safety never depend on this choice.
    """

    if not dynamic_request_fits(
        requested,
        available,
        heartbeat.total_resources if total is None else total,
    ):
        return False
    if requested.disk_mb > 0 and not has_capability(
        heartbeat.capabilities,
        DISK_QUOTA_CAPABILITY,
    ):
        return False
    return bool(
        dynamic_pressure_error(heartbeat.runtime_metrics, requested, check_cpu=check_cpu) is None
        and node_storage_pressure_allows(heartbeat, requested)
    )


def node_accepts_dedicated_request(
    heartbeat: NodeHeartbeat,
    requested: ResourceQuantity,
    available: ResourceQuantity,
) -> bool:
    """Hard non-overcommitted CPU, memory, and disk fit for dedicated sandboxes."""

    if not has_capability(heartbeat.capabilities, DEDICATED_RESOURCES_CAPABILITY):
        return False
    if not requested.is_valid or requested.vcpu < 1 or requested.memory_mb <= 0:
        return False
    if requested.disk_mb > 0 and not has_capability(
        heartbeat.capabilities,
        DISK_QUOTA_CAPABILITY,
    ):
        return False
    if (
        requested.vcpu > available.vcpu
        or requested.memory_mb > available.memory_mb
        or requested.disk_mb > available.disk_mb
    ):
        return False
    return node_storage_pressure_allows(heartbeat, requested)


def node_accepts_gpu_request(
    heartbeat: NodeHeartbeat,
    requested: ResourceQuantity,
    available: ResourceQuantity,
    gpu: GpuSpec,
    *,
    occupied_gpus: int = 0,
) -> bool:
    """Hard GPU and host-resource fit for GPU sandboxes (pod or VM workers)."""

    if not has_capability(heartbeat.capabilities, GPU_CAPABILITY):
        return False
    capacity = node_gpu_capacity(heartbeat)
    if capacity is None or not gpu.matches_capacity(capacity):
        return False
    if max(0, capacity.count - max(0, occupied_gpus)) < gpu.count:
        return False
    if not requested.is_valid:
        return False
    if (
        (requested.vcpu > 0 and requested.vcpu > available.vcpu)
        or (requested.memory_mb > 0 and requested.memory_mb > available.memory_mb)
        or (requested.disk_mb > 0 and requested.disk_mb > available.disk_mb)
    ):
        return False
    if (
        requested.disk_mb > 0
        and has_capability(heartbeat.capabilities, STORAGE_NATIVE_CAPABILITY)
        and not has_capability(heartbeat.capabilities, DISK_QUOTA_CAPABILITY)
    ):
        return False
    return node_storage_pressure_allows(heartbeat, requested)


def dynamic_pressure_error(
    metrics: NodeRuntimeMetrics | None,
    requested: ResourceQuantity,
    *,
    check_cpu: bool = True,
    check_memory_pressure: bool = True,
) -> str | None:
    """Return the shared create, wake, and exec pressure rejection reason."""

    if metrics is None:
        return "direct node has no fresh runtime metrics for dynamic admission"
    return (
        _cpu_pressure_error(metrics) if check_cpu else None
    ) or _memory_pressure_error(metrics, requested, check_psi=check_memory_pressure)


def _cpu_pressure_error(metrics: NodeRuntimeMetrics) -> str | None:
    if metrics.cpu_percent is not None and metrics.cpu_percent >= 90.0:
        return "direct node CPU pressure blocks active admission"
    if (
        metrics.cpu_count > 0
        and metrics.load_average_1m is not None
        and metrics.load_average_1m >= metrics.cpu_count * 1.25
        # Linux load includes uninterruptible I/O sleepers and decays after
        # their work completes. Do not mistake a storage flush burst for CPU
        # saturation when the current CPU sample demonstrates spare capacity.
        # Keep the conservative load backstop if CPU sampling is unavailable.
        and (metrics.cpu_percent is None or metrics.cpu_percent >= 80.0)
    ):
        return "direct node CPU load blocks active admission"
    return None


def _memory_pressure_error(
    metrics: NodeRuntimeMetrics,
    requested: ResourceQuantity,
    *,
    check_psi: bool = True,
) -> str | None:
    if (
        check_psi
        and metrics.memory_psi_full_avg10 is not None
        and metrics.memory_psi_full_avg10 >= 10.0
    ):
        return "direct node memory pressure blocks active admission"
    # Free swap can absorb cold anonymous pages, but cannot substitute for the
    # resident headroom needed by the node agent, sentries and a new operation.
    # Keep a physical floor even before PSI's ten-second average catches up to
    # reclaim. Larger sandbox limits remain reusable and may use RAM plus swap.
    if metrics.memory_total_mb > 0 and metrics.memory_available_mb < PHYSICAL_MEMORY_FLOOR_MB:
        return "direct node has insufficient physical live memory headroom"
    minimum_headroom_mb = max(PHYSICAL_MEMORY_FLOOR_MB, requested.memory_mb)
    if metrics.swap_total_mb > 0:
        available_memory_mb = metrics.memory_available_mb + metrics.swap_free_mb
        memory_is_known = True
    else:
        available_memory_mb = metrics.memory_available_mb
        memory_is_known = metrics.memory_total_mb > 0
    if memory_is_known and available_memory_mb < minimum_headroom_mb:
        return "direct node has insufficient live memory headroom"
    return None


def node_storage_pressure_allows(
    heartbeat: NodeHeartbeat,
    requested: ResourceQuantity,
) -> bool:
    if not has_capability(heartbeat.capabilities, STORAGE_NATIVE_CAPABILITY):
        return True
    metrics = heartbeat.runtime_metrics
    if metrics is None or metrics.storage_hard_capacity_mb <= 0:
        return False
    if metrics.storage_error_volumes > 0:
        return False
    if (
        metrics.storage_ublk_max_devices > 0
        and metrics.storage_ublk_active_devices >= metrics.storage_ublk_max_devices
    ):
        return False
    maximum = metrics.storage_max_concurrent_operations
    if maximum > 0 and metrics.storage_waiting_operations >= maximum:
        return False
    hard_available = max(
        0,
        metrics.storage_hard_capacity_mb - metrics.storage_hard_reserved_mb,
    )
    return requested.disk_mb <= hard_available


def node_pressure_score(heartbeat: NodeHeartbeat) -> float:
    """Reduce live node pressure to a bounded destination-ranking score."""

    metrics = heartbeat.runtime_metrics
    if metrics is None:
        return 0.0
    values = [
        max(0.0, min(1.0, float(metrics.cpu_percent or 0.0) / 100.0)),
        max(0.0, min(1.0, float(metrics.memory_percent or 0.0) / 100.0)),
        min(1.0, metrics.memory_working_set_mb / max(1, metrics.memory_total_mb)),
        max(
            0.0,
            min(1.0, float(metrics.memory_psi_full_avg10 or 0.0) / 100.0),
        ),
    ]
    # "some" captures stalls affecting a subset of tasks, which can be severe
    # for sandbox latency even while other host CPUs remain idle. I/O pressure
    # is a relative ranking signal, not another admission/rejection threshold.
    values.extend(
        max(0.0, min(1.0, float(value or 0.0) / 100.0))
        for value in (
            metrics.memory_psi_some_avg10,
            metrics.io_psi_some_avg10,
            metrics.io_psi_full_avg10,
        )
    )
    if metrics.storage_max_concurrent_operations > 0:
        values.append(
            max(
                0.0,
                min(
                    1.0,
                    (
                        metrics.storage_active_operations
                        + metrics.storage_waiting_operations
                    )
                    / metrics.storage_max_concurrent_operations,
                ),
            )
        )
    return max(values)
