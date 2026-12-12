from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import sqlite3
from threading import RLock
import time
from typing import Any

from .deployment import BUILDER_LABEL
from .models import (
    LiveScaleSignals,
    NodeHeartbeat,
    ResourceQuantity,
    SandboxNode,
    ScalePolicy,
    is_operator_drained,
    is_soft_drained,
    parse_iso_datetime,
    repeatedly_rebooted,
    utc_now,
)
from .providers.base import InstanceCreateIntent
from .routing import (
    PendingSandboxDemand,
    ProgramRequestState,
    RoutingState,
    SandboxRoute,
    is_portable_parked_route,
)

DEFAULT_RECENT_EVENT_LIMIT = 50
DEFAULT_SCALE_UP_SAMPLE_LIMIT = 200
DEFAULT_VM_LIFECYCLE_LIMIT = 100
DEFAULT_AUTOSCALER_OPERATION_SAMPLE_LIMIT = 100
DEFAULT_METRICS_MAX_BYTES = 64 * 1024**2
DEFAULT_METRICS_MAX_EVENT_BYTES = 1024**2
DEFAULT_METRICS_MAX_EVENTS = 100_000
_PRUNE_INTERVAL = 256
_METRICS_LOCKS_GUARD = RLock()
_METRICS_LOCKS: dict[Path, RLock] = {}


@dataclass(frozen=True)
class MetricEvent:
    timestamp: str
    kind: str
    data: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {"timestamp": self.timestamp, "kind": self.kind, "data": self.data}


class MetricsStore:
    """Best-effort bounded SQLite event log shared between gateway and autoscaler."""

    def __init__(
        self,
        path: Path,
        *,
        max_bytes: int = DEFAULT_METRICS_MAX_BYTES,
        max_event_bytes: int = DEFAULT_METRICS_MAX_EVENT_BYTES,
        max_events: int = DEFAULT_METRICS_MAX_EVENTS,
    ) -> None:
        if path.suffix != ".sqlite":
            raise ValueError("metrics path must use the .sqlite suffix")
        self.path = path
        self._lock = _metrics_lock(path)
        self._max_event_bytes = max(1, min(max_event_bytes, max(1, max_bytes)))
        self._max_events = max(1, max_events)
        self._conn: sqlite3.Connection | None = None
        self._pid = 0
        self._dropped = 0
        self._writes_since_prune = 0
        with self._lock:
            self._connect_locked()

    def append(
        self,
        kind: str,
        data: dict[str, Any] | None = None,
        *,
        timestamp: str | None = None,
    ) -> MetricEvent:
        ts = timestamp or utc_now().isoformat()
        payload = data or {}
        data_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        if len(data_json.encode("utf-8")) > self._max_event_bytes:
            payload = {"metrics_payload_truncated": True, "original_bytes": len(data_json)}
            data_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        event = MetricEvent(timestamp=ts, kind=kind, data=payload)
        with self._lock:
            conn = self._connect_locked()
            try:
                rows: list[tuple[str, float, str, str]] = []
                if self._dropped:
                    dropped_json = json.dumps(
                        {"count": self._dropped, "reason": "sqlite_busy"},
                        sort_keys=True,
                        separators=(",", ":"),
                    )
                    rows.append((ts, _timestamp_epoch(ts), "metrics_dropped_events", dropped_json))
                rows.append((ts, _timestamp_epoch(ts), kind, data_json))
                conn.executemany(
                    "INSERT INTO metric_events(timestamp, timestamp_epoch, kind, data_json) VALUES (?, ?, ?, ?)",
                    rows,
                )
                self._writes_since_prune += len(rows)
                if self._writes_since_prune >= min(_PRUNE_INTERVAL, self._max_events):
                    self._prune_locked(conn)
                    self._writes_since_prune = 0
                conn.commit()
                self._dropped = 0
            except sqlite3.OperationalError:
                conn.rollback()
                self._dropped += 1
        return event

    def load_events(
        self,
        *,
        max_events: int = 1000,
        kinds: tuple[str, ...] = (),
        since_seconds: int | None = None,
    ) -> list[MetricEvent]:
        clauses: list[str] = []
        params: list[Any] = []
        normalized_kinds = tuple(dict.fromkeys(k for k in kinds if k))
        if normalized_kinds:
            clauses.append(f"kind IN ({','.join('?' for _ in normalized_kinds)})")
            params.extend(normalized_kinds)
        if since_seconds is not None:
            clauses.append("timestamp_epoch >= ?")
            params.append(time.time() - max(0, since_seconds))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        limit = ""
        if max_events > 0:
            limit = "LIMIT ?"
            params.append(max_events)
        query = f"SELECT timestamp, kind, data_json FROM metric_events {where} ORDER BY sequence DESC {limit}"
        with self._lock:
            rows = self._connect_locked().execute(query, params).fetchall()
        events: list[MetricEvent] = []
        for ts, kind, raw in reversed(rows):
            try:
                parsed = json.loads(str(raw))
            except (TypeError, json.JSONDecodeError):
                continue
            if isinstance(parsed, dict):
                events.append(MetricEvent(timestamp=ts, kind=kind, data=parsed))
        return events

    def flush(self, timeout: float = 5) -> bool:
        return True

    def close(self, timeout: float = 5) -> bool:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
        return True

    def _connect_locked(self) -> sqlite3.Connection:
        pid = os.getpid()
        if self._conn is not None and self._pid == pid:
            return self._conn
        if self._conn is not None:
            self._conn.close()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=5.0, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=1000")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS metric_events (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                timestamp_epoch REAL NOT NULL,
                kind TEXT NOT NULL,
                data_json TEXT NOT NULL
            )
            """
        )
        # Drop legacy byte-accounting triggers if opening an older metrics.sqlite.
        conn.execute("DROP TRIGGER IF EXISTS metric_events_track_insert")
        conn.execute("DROP TRIGGER IF EXISTS metric_events_track_delete")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS metric_events_kind_sequence ON metric_events(kind, sequence DESC)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS metric_events_timestamp ON metric_events(timestamp_epoch)"
        )
        self._prune_locked(conn)
        conn.commit()
        try:
            os.chmod(self.path, 0o600)
        except OSError:
            conn.close()
            raise
        self._conn = conn
        self._pid = pid
        return conn

    def _prune_locked(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            DELETE FROM metric_events
            WHERE sequence <= (SELECT COALESCE(MAX(sequence), 0) - ? FROM metric_events)
            """,
            (self._max_events,),
        )


def _timestamp_epoch(value: str) -> float:
    parsed = parse_iso_datetime(value)
    return parsed.timestamp() if parsed is not None else time.time()


class GatewayBusySampler:
    """Aggregate admission failures for the autoscaler's local feedback loop."""

    def __init__(self, store: MetricsStore | None, *, min_interval_seconds: float = 1.0) -> None:
        self.store = store
        self.min_interval_seconds = max(0.0, float(min_interval_seconds))
        self._lock = RLock()
        self._last_emit_monotonic: float | None = None
        self._pending_rejections = 0

    def record(self, *, max_concurrent_sandbox_creates: int) -> bool:
        if self.store is None:
            return False
        now_monotonic = time.monotonic()
        with self._lock:
            self._pending_rejections += 1
            if (
                self._last_emit_monotonic is not None
                and now_monotonic - self._last_emit_monotonic < self.min_interval_seconds
            ):
                return False
            rejected = self._pending_rejections
            self._pending_rejections = 0
            self._last_emit_monotonic = now_monotonic
        self.store.append(
            "sandbox_create_busy",
            {
                "outcome": "gateway_busy",
                "max_concurrent_sandbox_creates": max_concurrent_sandbox_creates,
                "aggregated_rejections": rejected,
                "sample_interval_seconds": self.min_interval_seconds,
            },
        )
        return True


def record_sandbox_scheduled(
    store: MetricsStore | None,
    *,
    sandbox_id: str,
    route: SandboxRoute,
    resources: ResourceQuantity,
    pending: PendingSandboxDemand | None,
) -> None:
    if store is None:
        return
    created = parse_iso_datetime(pending.created_at) if pending else None
    wait_ms = max(0, int((utc_now() - created).total_seconds() * 1000)) if created else None
    store.append(
        "sandbox_scheduled",
        {
            "sandbox_id": sandbox_id,
            "node_id": route.node_id,
            "job_id": route.job_id,
            "resources": resources.to_dict(),
            "had_pending_demand": pending is not None,
            "pending_attempts": pending.attempts if pending is not None else 0,
            "scale_up_wait_ms": wait_ms,
        },
    )


def record_sandbox_pending_deleted(
    store: MetricsStore | None,
    *,
    sandbox_id: str,
    pending: PendingSandboxDemand | None,
) -> None:
    if store is None or pending is None:
        return
    created = parse_iso_datetime(pending.created_at)
    age_ms = max(0, int((utc_now() - created).total_seconds() * 1000)) if created else None
    store.append(
        "sandbox_pending_deleted",
        {
            "sandbox_id": sandbox_id,
            "resources": pending.resources.to_dict(),
            "pending_attempts": pending.attempts,
            "pending_age_ms": age_ms,
        },
    )


def record_autoscaler_cycle(store: MetricsStore | None, *, cycle: int, result: dict[str, Any]) -> None:
    if store is None:
        return
    decision = result.get("decision") if isinstance(result.get("decision"), dict) else {}
    builder = result.get("builderDecision") if isinstance(result.get("builderDecision"), dict) else {}
    store.append(
        "autoscaler_cycle",
        {
            "cycle": cycle,
            "pending_resources": decision.get("pendingResources", {}),
            "suppressed_pending_resources": decision.get("suppressedPendingResources", {}),
            "pending_count": decision.get("pendingCount", 0),
            "suppressed_pending_count": decision.get("suppressedPendingCount", 0),
            "prepared_resources": decision.get("preparedResources", {}),
            "desired_resources": decision.get("desiredResources", {}),
            "projected_free_resources": decision.get("projectedFreeResources", {}),
            "resource_deficit": decision.get("resourceDeficit", {}),
            "live_signals": decision.get("liveSignals"),
            "effective_policy": result.get("effectivePolicy", {}),
            "pressure_scale_up": bool(decision.get("pressureScaleUp")),
            "create_pressure_scale_up": bool(decision.get("createPressureScaleUp")),
            "effective_scale_down_idle_seconds": decision.get("effectiveScaleDownIdleSeconds"),
            "ready_nodes": decision.get("readyNodes", 0),
            "provisioning_nodes": decision.get("provisioningNodes", 0),
            "unreachable_nodes": decision.get("unreachableNodes", 0),
            "total_nodes": decision.get("totalNodes", 0),
            "actions": decision.get("actions", []),
            "reasons": decision.get("reasons", []),
            "created_job_ids": result.get("createdJobIds", []),
            "stop_job_ids": result.get("stopJobIds", []),
            "execution": _autoscaler_execution_summary(result),
            "pending_image_builds": result.get("pendingImageBuilds", 0),
            "active_image_builds": result.get("activeImageBuilds", 0),
            "prepared_builder_count": result.get("preparedBuilderCount", 0),
            "build_warm_sandbox_resources": result.get("buildWarmSandboxResources", {}),
            "builder_actions": builder.get("actions", []),
            "builder_reasons": builder.get("reasons", []),
            "registry_disk": result.get("registryDisk"),
        },
    )


def _autoscaler_execution_summary(result: dict[str, Any]) -> dict[str, Any]:
    """Expose controller outcomes without persisting drain tokens or payloads."""
    return {
        "execute": bool(result.get("execute")),
        "controller_lock_held": bool(result.get("controllerLockHeld")),
        "blocked_create_roles": _string_list(result.get("blockedCreateRoles")),
        "created_job_ids": _string_list(result.get("createdJobIds")),
        "provider_operations": _bounded_result_summaries(
            result.get("providerOperationResults"),
            (("operationId", "operation_id"), ("kind", "kind"), ("role", "role"),
             ("state", "state"), ("jobIds", "job_ids"), ("source", "source"), ("error", "error")),
        ),
        "scale_down": {
            "requested_job_ids": _string_list(result.get("requestedStopJobIds")),
            "planned_job_ids": _string_list(result.get("stopJobIds")),
            "blocked_job_ids": _string_list(result.get("blockedStopJobIds")),
            "blocked_storage_detach_job_ids": _string_list(
                result.get("blocked_storage_native_detach_stop_job_ids")
            ),
            "draining_job_ids": _string_list(result.get("drainingJobIds")),
            "canceling_drain_job_ids": _string_list(result.get("cancelingDrainJobIds")),
            "canceled_drain_job_ids": _string_list(result.get("canceledDrainJobIds")),
            "drain_ready_job_ids": _string_list(result.get("drainReadyStopJobIds")),
            "unreachable_ready_job_ids": _string_list(result.get("unreachableReadyStopJobIds")),
            "terminated_job_ids": _string_list(result.get("definitelyTerminatedJobIds")),
            "drain_attempts": _bounded_result_summaries(
                result.get("drainResults"),
                (("jobId", "job_id"), ("role", "role"), ("action", "action"),
                 ("requestSucceeded", "request_succeeded"), ("heartbeatReady", "heartbeat_ready"),
                 ("cancellationAcknowledged", "cancellation_acknowledged"), ("error", "error")),
            ),
            "storage_detach_attempts": _bounded_result_summaries(
                result.get("storage_native_detach_results"),
                (("job_id", "job_id"), ("sandbox_id", "sandbox_id"),
                 ("request_succeeded", "request_succeeded"), ("error", "error")),
            ),
            "pending_delete_attempts": _bounded_result_summaries(
                result.get("pending_delete_results"),
                (("job_id", "job_id"), ("sandbox_id", "sandbox_id"),
                 ("delete_operation_id", "delete_operation_id"),
                 ("request_succeeded", "request_succeeded"), ("error", "error")),
            ),
            "stuck_start_deletes": _bounded_result_summaries(
                result.get("stuck_start_results"),
                (("job_id", "job_id"), ("sandbox_id", "sandbox_id"),
                 ("generation", "generation"), ("deleted", "deleted"), ("error", "error")),
            ),
            "orphaned_migration_reconciles": _bounded_result_summaries(
                result.get("orphanedMigrationReconciles"),
                (("migration_id", "migration_id"), ("sandbox_id", "sandbox_id"),
                 ("phase", "phase"), ("error", "error")),
            ),
        },
    }


def _string_list(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple, set)):
        return []
    return [str(item) for item in value][:DEFAULT_AUTOSCALER_OPERATION_SAMPLE_LIMIT]


def _bounded_result_summaries(
    value: Any, fields: tuple[tuple[str, str], ...],
) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    summaries: list[dict[str, Any]] = []
    for raw in value[:DEFAULT_AUTOSCALER_OPERATION_SAMPLE_LIMIT]:
        if not isinstance(raw, dict):
            continue
        summary: dict[str, Any] = {}
        for source, destination in fields:
            item = raw.get(source)
            if isinstance(item, str):
                summary[destination] = item[:2000]
            elif isinstance(item, (bool, int, float)) or item is None:
                summary[destination] = item
            elif isinstance(item, (list, tuple, set)):
                summary[destination] = _string_list(item)
        summaries.append(summary)
    return summaries


def record_vm_submitted(
    store: MetricsStore | None, *, cycle: int, job_id: str, intent: InstanceCreateIntent,
) -> None:
    if store is None:
        return
    store.append(
        "vm_submitted",
        {
            "cycle": cycle,
            "job_id": job_id,
            "role": intent.role,
            "node_id": intent.node_id,
            "node_url": intent.node_url,
            "name": intent.name,
            "hostname": intent.node_id,
        },
    )


def record_vm_observed(store: MetricsStore | None, *, cycle: int, node: SandboxNode) -> None:
    if store is None:
        return
    job = node.job
    store.append(
        "vm_observed",
        {
            "cycle": cycle,
            "job_id": job.id,
            "role": "builder" if job.labels.get(BUILDER_LABEL) == "true" else "sandbox",
            "state": job.state,
            "name": job.name,
            "hostname": job.hostname or "",
            "created_at": _iso_or_none(job.created_at),
            "started_at": _iso_or_none(job.started_at),
            "expires_at": _iso_or_none(job.expires_at),
            "latest_note": job.latest_note or "",
            "queue_status": job.queue_status or "",
            "product_id": job.product_id,
            "cpu": job.cpu,
            "memory_gb": job.memory_gb,
            "disk_gb": job.disk_gb,
            "ready": node.is_ready,
            "provisioning": node.is_provisioning,
            "heartbeat_fresh": node.heartbeat_fresh,
            "phase": job.phase.value,
            "interrupted_at": _iso_or_none(job.interrupted_at),
            "node_epoch": node.heartbeat.node_epoch if node.heartbeat else "",
        },
    )


def record_node_epoch_retired(
    store: MetricsStore | None, previous: NodeHeartbeat | None, heartbeat: NodeHeartbeat,
) -> None:
    if store is not None and previous is not None and previous.node_epoch not in ("", heartbeat.node_epoch):
        store.append(
            "node_epoch_retired",
            {
                "job_id": heartbeat.job_id,
                "node_id": heartbeat.node_id,
                "retired_node_epoch": previous.node_epoch,
                "node_epoch": heartbeat.node_epoch,
                "downtime_seconds": (heartbeat.freshness_at - previous.freshness_at).total_seconds(),
                "retiring": repeatedly_rebooted(heartbeat, heartbeat.freshness_at),
            },
        )


def record_vm_init_attempt(
    store: MetricsStore | None,
    *,
    job_id: str,
    node_id: str,
    role: str,
    status: str,
    attempts: int,
    started_at: str,
    finished_at: str,
    duration_ms: int,
    stage_duration_ms: int | None = None,
    run_duration_ms: int | None = None,
    returncode: int | None = None,
    error: str = "",
    skipped: bool = False,
    reason: str = "",
    retry_delay_seconds: int | None = None,
    init_phases_ms: dict[str, int] | None = None,
    init_total_ms: int | None = None,
) -> None:
    if store is None:
        return
    store.append(
        "vm_init_attempt",
        {
            "job_id": job_id,
            "node_id": node_id,
            "role": role,
            "status": status,
            "attempts": attempts,
            "started_at": started_at,
            "finished_at": finished_at,
            "duration_ms": duration_ms,
            "stage_duration_ms": stage_duration_ms,
            "run_duration_ms": run_duration_ms,
            "returncode": returncode,
            "error": error,
            "skipped": skipped,
            "reason": reason,
            "retry_delay_seconds": retry_delay_seconds,
            "init_phases_ms": init_phases_ms or {},
            "init_total_ms": init_total_ms,
        },
    )


def record_node_heartbeat(
    store: MetricsStore | None, heartbeat: NodeHeartbeat, *, first: bool = False,
) -> None:
    if store is None:
        return
    store.append("node_heartbeat", _heartbeat_metrics(heartbeat))
    if first:
        store.append(
            "node_first_heartbeat",
            {
                "node_id": heartbeat.node_id,
                "job_id": heartbeat.job_id,
                "heartbeat_updated_at": heartbeat.updated_at.isoformat(),
            },
        )


def build_live_scale_signals(events: list[MetricEvent], policy: ScalePolicy) -> LiveScaleSignals:
    """Reduce recent observations into a deliberately small feedback surface."""
    now = utc_now()
    pressure_cutoff = now.timestamp() - max(1, policy.live_pressure_window_seconds)
    create_cutoff = now.timestamp() - max(1, policy.create_pressure_window_seconds)
    observation_samples = pressure_samples = create_pressure_samples = 0
    latest_observation_epoch = latest_pressure_epoch = latest_create_pressure_epoch = None
    latest_cpu = latest_memory = latest_psi = latest_io_psi = None
    latest_storage_queue = latest_image_materialization_queue = None
    sandbox_create_rejections = sandbox_create_limit = 0

    for event in events:
        event_epoch = _timestamp_epoch(event.timestamp)
        if event.kind == "sandbox_create_busy" and event_epoch >= create_cutoff:
            attrs = event.data
            if attrs.get("outcome") == "gateway_busy":
                create_pressure_samples += 1
                sandbox_create_rejections += max(0, _optional_int(attrs.get("aggregated_rejections")) or 0)
                if latest_create_pressure_epoch is None or event_epoch >= latest_create_pressure_epoch:
                    latest_create_pressure_epoch = event_epoch
                    sandbox_create_limit = max(0, _optional_int(attrs.get("max_concurrent_sandbox_creates")) or 0)
            continue
        if event.kind != "node_heartbeat" or event_epoch < pressure_cutoff:
            continue
        data = event.data
        capabilities = data.get("capabilities")
        if capabilities is not None and "sandbox" not in capabilities:
            continue
        actual = data.get("actual_usage")
        if not isinstance(actual, dict):
            continue
        active_workloads = _optional_int(data.get("active_workloads"))
        if active_workloads is None:
            active_workloads = _optional_int(data.get("active_sandboxes"))
        storage_active = _optional_int(actual.get("storage_active_operations")) or 0
        storage_waiting = _optional_int(actual.get("storage_waiting_operations")) or 0
        mat_active = _optional_int(actual.get("image_materialization_active_operations")) or 0
        mat_waiting = _optional_int(actual.get("image_materialization_waiting_operations")) or 0
        if (active_workloads or 0) <= 0 and storage_active + storage_waiting <= 0 and mat_active + mat_waiting <= 0:
            continue

        cpu = _fraction_from_percent(actual.get("cpu_percent"))
        memory = _fraction_from_percent(actual.get("memory_percent"))
        total_mem = _optional_int(actual.get("memory_total_mb")) or 0
        working_set = _optional_int(actual.get("memory_working_set_mb")) or 0
        if total_mem > 0 and working_set > 0:
            memory = max(memory or 0.0, min(1.0, working_set / total_mem))
        psi = _optional_float(actual.get("memory_psi_full_avg10"))
        io_psi = _optional_float(actual.get("io_psi_full_avg10"))
        storage_limit = _optional_int(actual.get("storage_max_concurrent_operations")) or 0
        storage_queue = min(1.0, (storage_active + storage_waiting) / storage_limit) if storage_limit > 0 else None
        mat_limit = _optional_int(actual.get("image_materialization_max_concurrent_operations")) or 0
        mat_queue = min(1.0, mat_waiting / mat_limit) if mat_limit > 0 else None

        observation_samples += 1
        if latest_observation_epoch is None or event_epoch >= latest_observation_epoch:
            latest_observation_epoch = event_epoch
            latest_cpu, latest_memory = cpu, memory
            latest_psi, latest_io_psi = psi, io_psi
            latest_storage_queue, latest_image_materialization_queue = storage_queue, mat_queue

        if any((
            cpu is not None and cpu >= policy.target_cpu_utilization,
            memory is not None and memory >= policy.target_memory_utilization,
            psi is not None and psi >= policy.max_memory_psi_full_avg10,
            io_psi is not None and io_psi >= policy.max_io_psi_full_avg10,
            storage_queue is not None and storage_queue >= policy.target_storage_queue_utilization,
            mat_queue is not None and mat_queue >= policy.target_storage_queue_utilization,
        )):
            pressure_samples += 1
            if latest_pressure_epoch is None or event_epoch >= latest_pressure_epoch:
                latest_pressure_epoch = event_epoch

    lifecycle = _vm_lifecycle_summary(events)
    provisioning_values = sorted(
        value / 1000.0
        for item in lifecycle.get("items", [])
        if isinstance(item, dict)
        if (value := _optional_int(item.get("submit_to_first_heartbeat_ms"))) is not None
    )
    latest_schedule = max(
        (_timestamp_epoch(e.timestamp) for e in events if e.kind == "sandbox_scheduled"),
        default=None,
    )
    scale_wait_values = sorted(
        value / 1000.0
        for e in events
        if e.kind == "sandbox_scheduled"
        if (value := _optional_int(e.data.get("scale_up_wait_ms"))) is not None
    )
    def _age(epoch: float | None) -> int | None:
        return None if epoch is None else max(0, int(now.timestamp() - epoch))

    return LiveScaleSignals(
        window_seconds=max(1, policy.live_pressure_window_seconds),
        observation_samples=observation_samples,
        latest_observation_age_seconds=_age(latest_observation_epoch),
        pressure_samples=pressure_samples,
        latest_pressure_age_seconds=_age(latest_pressure_epoch),
        cpu_utilization=latest_cpu,
        memory_utilization=latest_memory,
        memory_psi_full_avg10=latest_psi,
        io_psi_full_avg10=latest_io_psi,
        storage_queue_utilization=latest_storage_queue,
        image_materialization_queue_utilization=latest_image_materialization_queue,
        create_pressure_samples=create_pressure_samples,
        latest_create_pressure_age_seconds=_age(latest_create_pressure_epoch),
        sandbox_create_rejections=sandbox_create_rejections,
        sandbox_create_limit=sandbox_create_limit,
        provisioning_samples=len(provisioning_values),
        provisioning_p95_seconds=_percentile_float(provisioning_values, 0.95),
        scale_up_wait_samples=len(scale_wait_values),
        scale_up_wait_p95_seconds=_percentile_float(scale_wait_values, 0.95),
        latest_schedule_age_seconds=_age(latest_schedule),
    )


def build_metrics_snapshot(
    heartbeats: dict[str, NodeHeartbeat],
    routing_state: RoutingState | None,
    events: list[MetricEvent],
    *,
    heartbeat_ttl_seconds: int,
    program_requests: list[ProgramRequestState] | None = None,
) -> dict[str, Any]:
    now = utc_now()
    items = list(heartbeats.values())
    fresh = [hb for hb in items if hb.is_fresh(now, heartbeat_ttl_seconds)]
    sandbox_nodes = [hb for hb in fresh if "sandbox" in hb.capabilities]
    builder_nodes = [hb for hb in fresh if "image-build" in hb.capabilities]
    schedulable_sandbox = [hb for hb in sandbox_nodes if not hb.draining and hb.admission_open]
    routing = routing_state or RoutingState({}, {}, {})
    fresh_sandbox_by_id = {hb.node_id: hb for hb in sandbox_nodes}
    routes = list(routing.sandboxes.values())
    state_counts: dict[str, int] = {}
    worker_state_counts: dict[str, int] = {}
    for route in routes:
        state = str(route.state or "unknown").strip().lower() or "unknown"
        state_counts[state] = state_counts.get(state, 0) + 1
        worker_state_counts[route.worker_state] = worker_state_counts.get(route.worker_state, 0) + 1

    sandbox_resources = _aggregate_node_resources(sandbox_nodes)
    provisional = _routes_created_after_heartbeat_count(routes, fresh_sandbox_by_id)
    pending = [x for x in routing.pending.values() if not x.is_expired(now)]
    cap_pending = [x for x in pending if x.is_capacity_demand]
    sup_pending = [x for x in pending if not x.is_capacity_demand]
    prepared = [x for x in routing.prepared.values() if not x.is_expired(now)]
    prepared_builders = [x for x in routing.prepared_builders.values() if not x.is_expired(now)]
    pending_builds = [x for x in routing.image_builds.values() if not x.is_expired(now)]

    scale_events = [
        e for e in events if e.kind == "sandbox_scheduled" and isinstance(e.data.get("scale_up_wait_ms"), int)
    ][-DEFAULT_SCALE_UP_SAMPLE_LIMIT:]
    node_events = [e for e in events if e.kind == "node_heartbeat"][-DEFAULT_RECENT_EVENT_LIMIT:]
    latest_autoscaler = next((e for e in reversed(events) if e.kind == "autoscaler_cycle"), None)

    return {
        "generated_at": now.isoformat(),
        "nodes": {
            "total": len(items),
            "fresh": len(fresh),
            "sandbox": len(sandbox_nodes),
            "sandbox_ready": len(schedulable_sandbox),
            "sandbox_draining": sum(1 for hb in sandbox_nodes if hb.draining),
            "sandbox_admission_closed": sum(1 for hb in sandbox_nodes if not hb.admission_open),
            "builder": len(builder_nodes),
            "items": [_node_metrics(hb, now, heartbeat_ttl_seconds) for hb in items],
            "samples": sum(1 for e in events if e.kind == "node_heartbeat"),
            "recent_samples": [e.to_dict() for e in node_events],
        },
        "resources": {
            "fresh": _aggregate_node_resources(fresh),
            "sandbox": sandbox_resources,
            "builder": _aggregate_node_resources(builder_nodes),
            "schedulable_sandbox": _aggregate_node_resources(schedulable_sandbox),
            "schedulable_builder": _aggregate_node_resources(builder_nodes),
        },
        "sandboxes": {
            "running": sandbox_resources["active_sandboxes"] + provisional,
            "active_routes": len(routes),
            "routes_on_fresh_nodes": sum(1 for r in routes if r.node_id in fresh_sandbox_by_id),
            "portable_parked_routes": sum(is_portable_parked_route(r) for r in routes),
            "provisional_running_routes": provisional,
            "stale_routes": sum(
                r.node_id not in fresh_sandbox_by_id and not is_portable_parked_route(r) for r in routes
            ),
            "states": dict(sorted(state_counts.items())),
            "worker_states": dict(sorted(worker_state_counts.items())),
            "pending": len(cap_pending),
            "pending_resources": _sum_resources(cap_pending, "resources").to_dict(),
            "oldest_pending_seconds": _oldest_age_seconds(cap_pending),
            "pending_attempts": sum(x.attempts for x in cap_pending),
            "suppressed_pending": len(sup_pending),
            "suppressed_pending_resources": _sum_resources(sup_pending, "resources").to_dict(),
            "suppressed_pending_attempts": sum(x.attempts for x in sup_pending),
        },
        "capacity": {
            "prepared": len(prepared),
            "prepared_sandboxes": sum(x.count for x in prepared),
            "prepared_resources": _sum_resources(prepared, "total_resources").to_dict(),
            "oldest_prepared_seconds": _oldest_age_seconds(prepared),
            "next_expiration_seconds": _next_expiration_seconds(prepared),
            "items": [x.to_dict() for x in prepared],
        },
        "programs": build_program_state_summary(program_requests or [], now=now),
        "images": {
            "pending_builds": len(pending_builds),
            "oldest_pending_build_seconds": _oldest_age_seconds(pending_builds),
        },
        "builders": {
            "prepared": len(prepared_builders),
            "prepared_builders": sum(x.count for x in prepared_builders),
            "oldest_prepared_seconds": _oldest_age_seconds(prepared_builders),
            "next_expiration_seconds": _next_expiration_seconds(prepared_builders),
            "items": [x.to_dict() for x in prepared_builders],
        },
        "scale_up": _scale_up_summary([int(e.data["scale_up_wait_ms"]) for e in scale_events], scale_events),
        "autoscaler": (
            {"timestamp": latest_autoscaler.timestamp, **latest_autoscaler.data}
            if latest_autoscaler is not None
            else None
        ),
        "vm_lifecycle": _vm_lifecycle_summary(events),
        "events": {"recent": [e.to_dict() for e in events[-DEFAULT_RECENT_EVENT_LIMIT:]]},
    }


def build_program_state_summary(requests: list[ProgramRequestState], *, now: Any = None) -> dict[str, Any]:
    now = now or utc_now()
    active = [r for r in requests if not r.is_terminal]
    states = ("model_wait", "ready_to_wake", "waking", "acting")
    counts = {s: 0 for s in states}
    resources = {s: ResourceQuantity() for s in states}
    for req in active:
        if req.state in counts:
            counts[req.state] += 1
            resources[req.state] = resources[req.state] + req.resources
    wait_ms = sorted(d for r in active if (d := _duration_ms(r.accepted_at, r.response_ready_at)) is not None)
    wake_ms = sorted(d for r in active if (d := _duration_ms(r.response_ready_at, r.wake_completed_at)) is not None)
    return {
        "requests": len(active),
        "rollouts": len({r.rollout_id for r in active}),
        "sandboxes": len({r.sandbox_id for r in active}),
        "states": counts,
        "resources": {s: q.to_dict() for s, q in resources.items()},
        "oldest_model_wait_seconds": _oldest_program_age_seconds(
            (r.accepted_at for r in active if r.state == "model_wait"), now
        ),
        "oldest_ready_to_wake_seconds": _oldest_program_age_seconds(
            (r.response_ready_at for r in active if r.state == "ready_to_wake"), now
        ),
        "model_wait_p50_ms": _percentile(wait_ms, 0.50),
        "model_wait_p95_ms": _percentile(wait_ms, 0.95),
        "response_to_wake_p50_ms": _percentile(wake_ms, 0.50),
        "response_to_wake_p95_ms": _percentile(wake_ms, 0.95),
    }


def _node_metrics(heartbeat: NodeHeartbeat, now: Any, ttl: int) -> dict[str, Any]:
    return {
        **_heartbeat_metrics(heartbeat),
        "fresh": heartbeat.is_fresh(now, ttl),
        "age_seconds": max(0, int((now - heartbeat.updated_at).total_seconds())),
    }


def _heartbeat_metrics(hb: NodeHeartbeat) -> dict[str, Any]:
    total, used = hb.total_resources, hb.used_resources
    return {
        "node_id": hb.node_id,
        "job_id": hb.job_id,
        "node_url": hb.node_url or "",
        "active_sandboxes": hb.active_sandboxes,
        "active_image_builds": hb.active_image_builds,
        "active_sandbox_creates": hb.active_sandbox_creates,
        "active_workloads": hb.active_workloads,
        "draining": hb.draining,
        "admission_open": hb.admission_open,
        "operator_drained": is_operator_drained(hb),
        "soft_drained": is_soft_drained(hb),
        "capabilities": list(hb.capabilities),
        "agent_version": hb.agent_version,
        "deployment_id": hb.deployment_id,
        "init_version": hb.init_version,
        "total_resources": total.to_dict(),
        "used_resources": used.to_dict(),
        "free_resources": hb.free_resources.to_dict(),
        "load": _resource_load(used, total),
        "actual_usage": hb.runtime_metrics.to_dict() if hb.runtime_metrics is not None else None,
        "idle_since": _iso_or_none(hb.idle_since),
        "heartbeat_updated_at": hb.updated_at.isoformat(),
    }


def _aggregate_node_resources(heartbeats: list[NodeHeartbeat]) -> dict[str, Any]:
    total = used = free = ResourceQuantity()
    sandboxes = builds = creates = 0
    for hb in heartbeats:
        total, used, free = total + hb.total_resources, used + hb.used_resources, free + hb.free_resources
        sandboxes += hb.active_sandboxes
        builds += hb.active_image_builds
        creates += hb.active_sandbox_creates
    return {
        "nodes": len(heartbeats),
        "active_sandboxes": sandboxes,
        "active_image_builds": builds,
        "active_sandbox_creates": creates,
        "active_workloads": sandboxes + builds + creates,
        "total": total.to_dict(),
        "used": used.to_dict(),
        "free": free.to_dict(),
        "load": _resource_load(used, total),
        "actual_usage": _aggregate_actual_usage(heartbeats),
    }


def _routes_created_after_heartbeat_count(routes: Any, by_node: dict[str, NodeHeartbeat]) -> int:
    count = 0
    for route in routes:
        hb = by_node.get(route.node_id)
        if hb is not None:
            created = parse_iso_datetime(route.created_at)
            if created is not None and created > hb.updated_at:
                count += 1
    return count


def _aggregate_actual_usage(heartbeats: list[NodeHeartbeat]) -> dict[str, Any]:
    metrics = [hb.runtime_metrics for hb in heartbeats if hb.runtime_metrics is not None]
    if not metrics:
        return {
            "samples": 0, "cpu_vcpu": None, "cpu_percent_avg": None,
            "memory_total_mb": 0, "memory_used_mb": 0, "memory_available_mb": 0,
            "memory_percent": None, "swap_total_mb": 0, "swap_used_mb": 0, "swap_free_mb": 0,
            "memory_psi_some_avg10": None, "memory_psi_full_avg10": None,
            "load_average_1m": None, "load_average_5m": None, "load_average_15m": None,
        }
    total_mem = sum(m.memory_total_mb for m in metrics)
    used_mem = sum(m.memory_used_mb for m in metrics)
    cpu_vcpus = [m.cpu_vcpu for m in metrics if m.cpu_vcpu is not None]
    return {
        "samples": len(metrics),
        "cpu_vcpu": sum(cpu_vcpus) if cpu_vcpus else None,
        "cpu_percent_avg": _avg([m.cpu_percent for m in metrics if m.cpu_percent is not None]),
        "memory_total_mb": total_mem,
        "memory_used_mb": used_mem,
        "memory_available_mb": sum(m.memory_available_mb for m in metrics),
        "memory_percent": (used_mem / total_mem) * 100.0 if total_mem > 0 else None,
        "swap_total_mb": sum(m.swap_total_mb for m in metrics),
        "swap_used_mb": sum(m.swap_used_mb for m in metrics),
        "swap_free_mb": sum(m.swap_free_mb for m in metrics),
        "memory_psi_some_avg10": _avg([m.memory_psi_some_avg10 for m in metrics if m.memory_psi_some_avg10 is not None]),
        "memory_psi_full_avg10": _avg([m.memory_psi_full_avg10 for m in metrics if m.memory_psi_full_avg10 is not None]),
        "load_average_1m": _avg([m.load_average_1m for m in metrics if m.load_average_1m is not None]),
        "load_average_5m": _avg([m.load_average_5m for m in metrics if m.load_average_5m is not None]),
        "load_average_15m": _avg([m.load_average_15m for m in metrics if m.load_average_15m is not None]),
    }


def _optional_int(raw: object) -> int | None:
    if raw is None:
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _optional_float(raw: object) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    return val if val >= 0 else None


def _fraction_from_percent(raw: object) -> float | None:
    val = _optional_float(raw)
    return min(1.0, val / 100.0) if val is not None else None


def _percentile_float(sorted_values: list[float], quantile: float) -> float | None:
    if not sorted_values:
        return None
    return sorted_values[int(round((len(sorted_values) - 1) * max(0.0, min(1.0, quantile))))]


def _metrics_lock(path: Path) -> RLock:
    key = path.resolve()
    with _METRICS_LOCKS_GUARD:
        lock = _METRICS_LOCKS.get(key)
        if lock is None:
            lock = _METRICS_LOCKS[key] = RLock()
        return lock


def _resource_load(used: ResourceQuantity, total: ResourceQuantity) -> dict[str, float | None]:
    return {
        "vcpu": used.vcpu / total.vcpu if total.vcpu > 0 else None,
        "memory": used.memory_mb / total.memory_mb if total.memory_mb > 0 else None,
        "disk": used.disk_mb / total.disk_mb if total.disk_mb > 0 else None,
    }


def _avg(values: list[float | int]) -> float | None:
    return float(sum(values)) / len(values) if values else None


def _sum_resources(items: list[Any], attr: str) -> ResourceQuantity:
    total = ResourceQuantity()
    for item in items:
        res = getattr(item, attr, None)
        if isinstance(res, ResourceQuantity):
            total = total + res
    return total


def _oldest_age_seconds(items: list[Any]) -> int:
    now = utc_now()
    oldest = 0
    for item in items:
        created = parse_iso_datetime(getattr(item, "created_at", ""))
        if created is not None:
            oldest = max(oldest, int((now - created).total_seconds()))
    return max(0, oldest)


def _oldest_program_age_seconds(timestamps: Any, now: Any) -> int:
    oldest = 0
    for ts in timestamps:
        parsed = parse_iso_datetime(ts)
        if parsed is not None:
            oldest = max(oldest, int((now - parsed).total_seconds()))
    return max(0, oldest)


def _next_expiration_seconds(items: list[Any]) -> int | None:
    now = utc_now()
    values = [
        max(0, int((exp - now).total_seconds()))
        for item in items
        if (exp := parse_iso_datetime(getattr(item, "expires_at", ""))) is not None
    ]
    return min(values) if values else None


def _scale_up_summary(values: list[int], events: list[MetricEvent]) -> dict[str, Any]:
    if not values:
        return {"samples": 0, "last_ms": None, "avg_ms": None, "p50_ms": None, "p95_ms": None, "max_ms": None, "recent": []}
    s = sorted(values)
    return {
        "samples": len(values),
        "last_ms": values[-1],
        "avg_ms": sum(values) / len(values),
        "p50_ms": _percentile(s, 0.50),
        "p95_ms": _percentile(s, 0.95),
        "max_ms": max(values),
        "recent": [e.to_dict() for e in events[-DEFAULT_RECENT_EVENT_LIMIT:]],
    }


def _percentile(sorted_values: list[int], quantile: float) -> int:
    if not sorted_values:
        return 0
    return sorted_values[int(round((len(sorted_values) - 1) * max(0.0, min(1.0, quantile))))]


def _vm_lifecycle_summary(events: list[MetricEvent]) -> dict[str, Any]:
    lifecycle_kinds = {
        "vm_submitted", "vm_observed", "vm_init_attempt",
        "node_heartbeat", "node_first_heartbeat", "sandbox_scheduled",
    }
    lifecycle_events = [e for e in events if e.kind in lifecycle_kinds]
    records: dict[str, dict[str, Any]] = {}
    for event in lifecycle_events:
        data = event.data
        job_id = data.get("job_id")
        if not isinstance(job_id, str) or not job_id:
            continue
        rec = records.setdefault(
            job_id,
            {
                "job_id": job_id, "role": "", "state": "", "node_id": "",
                "submitted_at": None, "ucloud_created_at": None, "ucloud_started_at": None,
                "first_heartbeat_at": None, "last_heartbeat_at": None,
                "first_sandbox_scheduled_at": None, "last_sandbox_scheduled_at": None,
                "last_activity_at": event.timestamp, "init_attempts": [],
            },
        )
        rec["last_activity_at"] = max(str(rec.get("last_activity_at") or ""), event.timestamp)
        if event.kind == "vm_submitted":
            rec["submitted_at"] = rec.get("submitted_at") or event.timestamp
            for k in ("role", "node_id", "node_url", "hostname", "product_id", "disk_gb"):
                _copy_first(rec, data, k)
        elif event.kind == "vm_observed":
            rec["state"] = data.get("state") or rec.get("state") or ""
            for k in ("role", "node_id", "hostname", "product_id", "disk_gb"):
                _copy_first(rec, data, k)
            rec["ucloud_created_at"] = data.get("created_at") or rec.get("ucloud_created_at")
            rec["ucloud_started_at"] = data.get("started_at") or rec.get("ucloud_started_at")
            rec["latest_note"] = data.get("latest_note") or rec.get("latest_note") or ""
            rec["ready"] = bool(data.get("ready"))
            rec["provisioning"] = bool(data.get("provisioning"))
        elif event.kind == "vm_init_attempt":
            for k in ("role", "node_id"):
                _copy_first(rec, data, k)
            rec["init_attempts"].append({
                "status": data.get("status"), "attempts": data.get("attempts"),
                "started_at": data.get("started_at"), "finished_at": data.get("finished_at"),
                "duration_ms": data.get("duration_ms"), "stage_duration_ms": data.get("stage_duration_ms"),
                "run_duration_ms": data.get("run_duration_ms"),
                "init_phases_ms": data.get("init_phases_ms") or {},
                "init_total_ms": data.get("init_total_ms"), "returncode": data.get("returncode"),
                "retry_delay_seconds": data.get("retry_delay_seconds"),
                "skipped": data.get("skipped"), "reason": data.get("reason") or "",
            })
        elif event.kind in {"node_heartbeat", "node_first_heartbeat"}:
            _copy_first(rec, data, "node_id")
            hb_at = data.get("heartbeat_updated_at") or event.timestamp
            rec["first_heartbeat_at"] = rec.get("first_heartbeat_at") or hb_at
            rec["last_heartbeat_at"] = hb_at
        elif event.kind == "sandbox_scheduled":
            if not rec.get("first_sandbox_scheduled_at"):
                rec["first_sandbox_scheduled_at"] = event.timestamp
                rec["first_sandbox_scale_up_wait_ms"] = data.get("scale_up_wait_ms")
            rec["last_sandbox_scheduled_at"] = event.timestamp

    items = sorted(records.values(), key=lambda i: str(i.get("last_activity_at") or ""), reverse=True)[
        :DEFAULT_VM_LIFECYCLE_LIMIT
    ]
    for item in items:
        item["submit_to_running_ms"] = _duration_ms(item.get("submitted_at"), item.get("ucloud_started_at"))
        item["ucloud_created_to_running_ms"] = _duration_ms(item.get("ucloud_created_at"), item.get("ucloud_started_at"))
        item["running_to_first_heartbeat_ms"] = _duration_ms(item.get("ucloud_started_at"), item.get("first_heartbeat_at"))
        item["submit_to_first_heartbeat_ms"] = _duration_ms(item.get("submitted_at"), item.get("first_heartbeat_at"))
        item["first_heartbeat_to_first_sandbox_ms"] = _duration_ms(
            item.get("first_heartbeat_at"), item.get("first_sandbox_scheduled_at")
        )
        ordered = sorted(item["init_attempts"], key=lambda a: str(a.get("started_at") or ""))
        first_at = ordered[0].get("started_at") if ordered else None
        succeeded = [a for a in ordered if a.get("status") == "succeeded" and isinstance(a.get("duration_ms"), int)]
        last_ok = succeeded[-1] if succeeded else None
        item["running_to_first_init_attempt_ms"] = _duration_ms(item.get("ucloud_started_at"), first_at)
        item["first_init_attempt_to_first_heartbeat_ms"] = _duration_ms(first_at, item.get("first_heartbeat_at"))
        item["last_successful_init_duration_ms"] = last_ok["duration_ms"] if last_ok else None
        item["last_successful_package_stage_ms"] = _optional_int(last_ok.get("stage_duration_ms")) if last_ok else None
        item["last_successful_remote_init_ms"] = _optional_int(last_ok.get("run_duration_ms")) if last_ok else None
        item["last_successful_init_phases_ms"] = dict(last_ok.get("init_phases_ms") or {}) if last_ok else {}
        item["last_successful_reported_init_ms"] = _optional_int(last_ok.get("init_total_ms")) if last_ok else None
        item["init_attempts"] = ordered[-10:]
    return {
        "samples": len(records),
        "items": items,
        "recent_events": [e.to_dict() for e in lifecycle_events[-DEFAULT_RECENT_EVENT_LIMIT:]],
    }


def _copy_first(target: dict[str, Any], source: dict[str, Any], key: str) -> None:
    if target.get(key) in (None, "") and source.get(key) not in (None, ""):
        target[key] = source.get(key)


def _duration_ms(start: object, end: object) -> int | None:
    start_dt, end_dt = parse_iso_datetime(start), parse_iso_datetime(end)
    return max(0, int((end_dt - start_dt).total_seconds() * 1000)) if start_dt and end_dt else None


def _iso_or_none(value: Any) -> str | None:
    return value.isoformat() if hasattr(value, "isoformat") else None
