from __future__ import annotations

from collections import OrderedDict
from dataclasses import replace
from datetime import datetime
from itertools import chain
import json
from pathlib import Path
from threading import Lock
from typing import Any, Iterable

from .bootstrap import VmBootstrapRecord
from .models import (
    EPOCH_RETIREMENT_HISTORY, EPOCH_RETIREMENTS_LABEL, NODE_RUNTIME_METRIC_DEFAULTS,
    OPERATOR_DRAIN_LABEL, SOFT_DRAIN_LABEL, NodeHeartbeat, epoch_retirements, parse_iso_datetime,
)
from .registry import (
    HeartbeatIdentityError,
    HeartbeatReceiptResult,
    heartbeat_binding,
    heartbeat_from_dict,
    heartbeat_to_dict,
    normalize_idle_since,
    validate_heartbeat_bindings,
)
from .routing import RoutingUnavailable, open_routing_store


_ERROR = "control state is unreadable"
# These bound retained decoding work, not fleet size or admission. PostgreSQL is
# still queried on every lookup; only unchanged validated records are reused.
_HEARTBEAT_CACHE_ENTRIES = 512
_HEARTBEAT_CACHE_BYTES = 16 * 1024**2
_ABSENT = object()
# Controller-owned metadata uses the existing extensible heartbeat labels so
# workers and the durable heartbeat schema remain wire-compatible.
QUARANTINE_REASON = "ucloud-sandboxes/controller-quarantine"
QUARANTINE_EPOCH = "ucloud-sandboxes/controller-quarantine-epoch"
# Provider interruptions at or before this ISO instant were followed by a
# verified same-guest continuity probe; only a newer one re-quarantines.
CONTINUITY_VERIFIED_THROUGH = "ucloud-sandboxes/controller-continuity-verified-through"
_QUARANTINE_KEYS = {QUARANTINE_REASON, QUARANTINE_EPOCH}
SOFT_DRAIN = SOFT_DRAIN_LABEL
_CONTROLLER_KEYS = _QUARANTINE_KEYS | {
    SOFT_DRAIN, OPERATOR_DRAIN_LABEL, CONTINUITY_VERIFIED_THROUGH, EPOCH_RETIREMENTS_LABEL,
}


def _placement_heartbeat(heartbeat: NodeHeartbeat) -> NodeHeartbeat:
    return (
        replace(heartbeat, admission_open=False)
        if heartbeat.labels.get(QUARANTINE_REASON) or heartbeat.labels.get(OPERATOR_DRAIN_LABEL)
        else heartbeat
    )


def detached_heartbeat(
    heartbeat: NodeHeartbeat, *, include_inventory: bool = True,
) -> NodeHeartbeat:
    """Copy a cached heartbeat's mutable labels and snapshot descriptors."""
    return replace(
        heartbeat,
        labels=dict(heartbeat.labels),
        inventory=tuple(
            replace(
                entry,
                storage_snapshot=_copy_json_value(entry.storage_snapshot),
                storage_dependency=_copy_json_value(entry.storage_dependency),
            )
            for entry in heartbeat.inventory
        ) if include_inventory else (),
        inventory_complete=heartbeat.inventory_complete if include_inventory else False,
    )


def _controller_labels(heartbeat: NodeHeartbeat, previous: NodeHeartbeat | None):
    labels = {k: v for k, v in heartbeat.labels.items() if k not in _CONTROLLER_KEYS}
    if previous is not None:
        labels.update(
            {k: v for k, v in previous.labels.items() if k in _CONTROLLER_KEYS}
        )
    return replace(heartbeat, labels=labels)


def quarantined_labels(heartbeat: NodeHeartbeat, reason: str) -> dict[str, str]:
    """Fence the boot first quarantined, or the one now running once ingest
    proved the boot change (its routes then name the new boot or are gone)."""
    labels = {**heartbeat.labels, QUARANTINE_REASON: reason}
    if labels.get(QUARANTINE_EPOCH) in (None, *heartbeat.retired_node_epochs):
        labels[QUARANTINE_EPOCH] = heartbeat.node_epoch
    return labels


def recovered_labels(
    fresh: NodeHeartbeat, current: NodeHeartbeat, verified_through: datetime | None,
) -> dict[str, str]:
    """End quarantine only; every other controller label keeps its owner."""
    labels = _controller_labels(fresh, current).labels
    for key in _QUARANTINE_KEYS:
        labels.pop(key, None)
    previous = parse_iso_datetime(labels.get(CONTINUITY_VERIFIED_THROUGH))
    if verified_through is not None and (previous is None or verified_through > previous):
        labels[CONTINUITY_VERIFIED_THROUGH] = verified_through.isoformat()
    return labels


class ControlStateStore:
    """The gateway/autoscaler PostgreSQL authority for heartbeats and VM bootstrap state."""

    def __init__(self, source: Path | Any) -> None:
        try:
            self._routing = (
                open_routing_store(Path(source))
                if isinstance(source, (str, Path))
                else source
            )
        except RoutingUnavailable as exc:
            raise ValueError(_ERROR) from exc
        self.path = Path(self._routing.path)
        self._heartbeat_cache: OrderedDict[str, tuple[str, NodeHeartbeat]] = OrderedDict()
        self._heartbeat_cache_bytes = 0
        self._heartbeat_cache_lock = Lock()

    def load_heartbeats(self, *, shared: bool = False) -> dict[str, NodeHeartbeat]:
        """Load every heartbeat.

        ``shared=True`` returns the validated cached objects without copying
        each inventory entry. Callers must not mutate labels or snapshot descriptors.
        """
        with self._routing.read_connection() as connection:
            rows = self._records(connection, "heartbeat")
        result = {
            job_id: _placement_heartbeat(self._read_heartbeat(job_id, raw, shared=shared))
            for job_id, raw in rows
        }
        validate_heartbeat_bindings(result.values())
        return result

    def get_heartbeat(
        self, job_id: str, *, include_inventory: bool = True,
    ) -> NodeHeartbeat | None:
        """Load one heartbeat without decoding every node inventory."""
        if not job_id:
            return None
        with self._routing.read_connection() as connection:
            stored = self._stored_heartbeat(connection, job_id, include_inventory=include_inventory)
        return _placement_heartbeat(stored) if stored is not None else None

    def _stored_heartbeat(
        self, connection, job_id: str, *, include_inventory: bool = True,
    ) -> NodeHeartbeat | None:
        """Return the raw record, without projecting controller labels onto admission."""
        row = connection.execute(
            "SELECT payload FROM control_records WHERE namespace = 'heartbeat' AND record_id = %s",
            (job_id,),
        ).fetchone()
        return self._read_heartbeat(job_id, row[0], include_inventory=include_inventory) if row else None

    def _previous_heartbeat(self, connection, heartbeat: NodeHeartbeat) -> NodeHeartbeat | None:
        # Under the control_records lock, only a new job can acquire a node
        # or URL. Existing jobs must preserve their entire binding.
        previous = self._stored_heartbeat(connection, heartbeat.job_id)
        if previous is not None:
            if heartbeat_binding(previous) != heartbeat_binding(heartbeat):
                raise HeartbeatIdentityError("heartbeat job_id is already bound")
        else:
            existing = (self._read_heartbeat(job_id, raw, shared=True)
                        for job_id, raw in self._records(connection, "heartbeat"))
            validate_heartbeat_bindings(chain(existing, (heartbeat,)))
        return previous

    def quarantine_node(self, job_id: str, reason: str) -> NodeHeartbeat | None:
        """Close placement durably without discarding authenticated inventory."""
        with self._routing.advisory_transaction("control_records") as connection:
            current = self._stored_heartbeat(connection, job_id)
            if current is None:
                return None
            labels = quarantined_labels(current, reason)
            if labels == current.labels:
                return _placement_heartbeat(current)
            stored, payload = _encode_heartbeat(replace(current, labels=labels))
            self._upsert(connection, "heartbeat", job_id, payload)
            return _placement_heartbeat(stored)

    def set_soft_drain(self, job_id: str, since: str) -> bool:
        """Mark a worker to empty through parked moves; admission stays open."""
        return self._set_controller_label(job_id, SOFT_DRAIN, since)

    def clear_soft_drain(self, job_id: str) -> bool:
        return self._set_controller_label(job_id, SOFT_DRAIN, None)

    def set_operator_drain(self, job_id: str, since: str) -> bool:
        """Close a worker to new work for good; the autoscaler retires it."""
        return self._set_controller_label(job_id, OPERATOR_DRAIN_LABEL, since)

    def clear_operator_drain(self, job_id: str) -> bool:
        return self._set_controller_label(job_id, OPERATOR_DRAIN_LABEL, None)

    def _set_controller_label(self, job_id: str, key: str, value: str | None) -> bool:
        with self._routing.advisory_transaction("control_records") as connection:
            current = self._stored_heartbeat(connection, job_id)
            if current is None or current.labels.get(key) == value:
                return False
            labels = dict(current.labels)
            if value is None:
                labels.pop(key, None)
            else:
                labels[key] = value
            _, payload = _encode_heartbeat(replace(current, labels=labels))
            self._upsert(connection, "heartbeat", job_id, payload)
            return True

    def recover_quarantined_node(
        self, heartbeat: NodeHeartbeat, *, verified_through: datetime | None = None,
    ) -> NodeHeartbeat | None:
        """Commit verified continuity only if no newer boot/revision intervened."""
        with self._routing.advisory_transaction("control_records") as connection:
            current = self._stored_heartbeat(connection, heartbeat.job_id)
            if current is None or (
                heartbeat_binding(current) != heartbeat_binding(heartbeat)
                or current.node_epoch != heartbeat.node_epoch
                or current.activity_epoch > heartbeat.activity_epoch
                or current.freshness_at > heartbeat.freshness_at
            ):
                return None
            stored, payload = _encode_heartbeat(
                replace(
                    heartbeat,
                    labels=recovered_labels(heartbeat, current, verified_through),
                    retired_node_epochs=current.retired_node_epochs,
                )
            )
            self._upsert(connection, "heartbeat", stored.job_id, payload)
            return stored

    def upsert_heartbeat(self, heartbeat: NodeHeartbeat) -> None:
        with self._routing.advisory_transaction("control_records") as connection:
            previous = self._previous_heartbeat(connection, heartbeat)
            stored, payload = _encode_heartbeat(
                normalize_idle_since(_controller_labels(heartbeat, previous), previous=previous)
            )
            self._upsert(connection, "heartbeat", stored.job_id, payload)

    def receive_heartbeat(self, heartbeat: NodeHeartbeat) -> HeartbeatReceiptResult:
        if heartbeat.received_at is None:
            raise ValueError("received heartbeat requires a gateway receipt timestamp")
        with self._routing.advisory_transaction("control_records") as connection:
            previous = self._previous_heartbeat(connection, heartbeat)
            if (
                previous is not None
                and previous.received_at is not None
                and heartbeat.received_at < previous.received_at
            ):
                return HeartbeatReceiptResult(previous, previous, False)
            retired_epochs = set(previous.retired_node_epochs if previous else ())
            heartbeat = _controller_labels(heartbeat, previous)
            if previous is not None:
                if heartbeat.node_epoch != previous.node_epoch:
                    if (
                        not heartbeat.node_epoch
                        or heartbeat.node_epoch in retired_epochs
                    ):
                        return HeartbeatReceiptResult(previous, previous, False)
                    if previous.node_epoch:
                        retired_epochs.add(previous.node_epoch)
                        history = (*epoch_retirements(previous), heartbeat.received_at)
                        heartbeat = replace(heartbeat, labels={
                            **heartbeat.labels, EPOCH_RETIREMENTS_LABEL: ",".join(
                                at.isoformat() for at in history[-EPOCH_RETIREMENT_HISTORY:]
                            ),
                        })
                elif heartbeat.activity_epoch < previous.activity_epoch:
                    return HeartbeatReceiptResult(previous, previous, False)
            stored, payload = _encode_heartbeat(
                normalize_idle_since(
                    replace(heartbeat, retired_node_epochs=tuple(sorted(retired_epochs))),
                    previous=previous,
                )
            )
            self._upsert(connection, "heartbeat", stored.job_id, payload)
            return HeartbeatReceiptResult(_placement_heartbeat(stored), previous, True)

    def remove_heartbeats(
        self,
        job_ids: Iterable[str],
    ) -> dict[str, NodeHeartbeat]:
        target_ids = {str(job_id) for job_id in job_ids if str(job_id)}
        if not target_ids:
            return {}
        with self._routing.advisory_transaction("control_records") as connection:
            rows = connection.execute(
                "DELETE FROM control_records WHERE namespace = 'heartbeat' AND record_id = ANY(%s) "
                "RETURNING record_id, payload", (sorted(target_ids),),
            ).fetchall()
            return {job_id: self._read_heartbeat(job_id, raw) for job_id, raw in sorted(rows, key=lambda r: r[0])}

    def load_bootstrap_records(self) -> dict[str, VmBootstrapRecord]:
        with self._routing.read_connection() as connection:
            result = {}
            for job_id, payload in self._records(connection, "bootstrap"):
                try:
                    record = VmBootstrapRecord.from_dict(json.loads(payload))
                except (TypeError, ValueError, json.JSONDecodeError) as exc:
                    raise ValueError("invalid bootstrap control-state record") from exc
                if record.job_id != job_id or _json(record.to_dict()) != payload:
                    raise ValueError("invalid bootstrap control-state record")
                result[job_id] = record
            return result

    def save_bootstrap_records(
        self,
        records: dict[str, VmBootstrapRecord],
    ) -> None:
        encoded = []
        for job_id, record in records.items():
            if not isinstance(record, VmBootstrapRecord):
                raise ValueError("bootstrap state values must be bootstrap records")
            parsed = VmBootstrapRecord.from_dict(record.to_dict())
            if parsed.job_id != job_id:
                raise ValueError("bootstrap state key does not match its record")
            encoded.append((job_id, _json(parsed.to_dict())))
        with self._routing.advisory_transaction("control_records") as connection:
            connection.execute(
                "DELETE FROM control_records WHERE namespace = 'bootstrap'"
            )
            if encoded:
                with connection.cursor() as cur:
                    cur.executemany(
                        "INSERT INTO control_records (namespace, record_id, payload) "
                        "VALUES (%s, %s, %s)",
                        [("bootstrap", job_id, payload) for job_id, payload in encoded],
                    )

    @staticmethod
    def _records(connection, namespace):
        return connection.execute(
            "SELECT record_id, payload FROM control_records "
            "WHERE namespace = %s ORDER BY record_id",
            (namespace,),
        ).fetchall()

    def _read_heartbeat(
        self, job_id: str, payload: str, *, include_inventory: bool = True,
        shared: bool = False,
    ) -> NodeHeartbeat:
        with self._heartbeat_cache_lock:
            cached = self._heartbeat_cache.get(job_id)
            if cached is not None and cached[0] == payload:
                heartbeat = cached[1]
                self._heartbeat_cache.move_to_end(job_id)
            else:
                heartbeat = self._decode_heartbeat(job_id, payload)
                if cached is not None:
                    self._heartbeat_cache_bytes -= len(cached[0])
                    del self._heartbeat_cache[job_id]
                if len(payload) <= _HEARTBEAT_CACHE_BYTES:
                    self._heartbeat_cache[job_id] = (payload, heartbeat)
                    self._heartbeat_cache_bytes += len(payload)
                    while (
                        len(self._heartbeat_cache) > _HEARTBEAT_CACHE_ENTRIES
                        or self._heartbeat_cache_bytes > _HEARTBEAT_CACHE_BYTES
                    ):
                        _, (evicted, _) = self._heartbeat_cache.popitem(last=False)
                        self._heartbeat_cache_bytes -= len(evicted)
        if shared and include_inventory:
            return heartbeat
        return detached_heartbeat(heartbeat, include_inventory=include_inventory)

    @staticmethod
    def _decode_heartbeat(job_id: str, payload: str) -> NodeHeartbeat:
        try:
            raw = json.loads(payload)
        except (TypeError, json.JSONDecodeError) as exc:
            raise ValueError("invalid heartbeat control-state record") from exc
        heartbeat = heartbeat_from_dict(raw) if isinstance(raw, dict) else None
        if (
            heartbeat is None
            or heartbeat.job_id != job_id
            or not _heartbeat_payload_is_canonical(raw, heartbeat, payload)
        ):
            raise ValueError("invalid heartbeat control-state record")
        return heartbeat

    @staticmethod
    def _upsert(connection, namespace, record_id, payload) -> None:
        connection.execute(
            "INSERT INTO control_records (namespace, record_id, payload) "
            "VALUES (%s, %s, %s) ON CONFLICT(namespace, record_id) "
            "DO UPDATE SET payload = EXCLUDED.payload",
            (namespace, record_id, payload),
        )


def _copy_json_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _copy_json_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_copy_json_value(item) for item in value]
    return value


def _heartbeat_payload_is_canonical(
    raw: dict[str, Any],
    heartbeat: NodeHeartbeat,
    payload: str,
) -> bool:
    encoded = heartbeat_to_dict(heartbeat)
    metrics, raw_metrics = encoded.get("runtime_metrics"), raw.get("runtime_metrics")
    if isinstance(metrics, dict) and isinstance(raw_metrics, dict):
        encoded["runtime_metrics"] = {
            name: value for name, value in metrics.items()
            if name in raw_metrics or NODE_RUNTIME_METRIC_DEFAULTS.get(name, _ABSENT) != value
        }
    return _json(encoded) == payload


def _encode_heartbeat(heartbeat: NodeHeartbeat) -> tuple[NodeHeartbeat, str]:
    parsed = heartbeat_from_dict(heartbeat_to_dict(heartbeat))
    if parsed is None:
        raise ValueError("heartbeat does not match the current schema")
    return parsed, _json(heartbeat_to_dict(parsed))


def _json(payload: object) -> str:
    return json.dumps(payload, allow_nan=False, separators=(",", ":"), sort_keys=True)
