from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
from threading import Lock, RLock
from typing import Any, Collection, Iterable, Mapping, Sequence
from uuid import NAMESPACE_URL, uuid4, uuid5

from .models import ProviderInstance
from .routing import open_routing_store


PROVIDER_OPERATION_LABEL = "ucloud-sandboxes/provider-operation"
DEPLOYMENT_LABEL = "ucloud-sandboxes/deployment"

OPERATION_KINDS = frozenset({"create", "stop"})
OPERATION_STATES = frozenset({"prepared", "uncertain", "accepted", "settled", "failed"})
PROVIDER_ROLES = frozenset({"sandbox", "builder"})
PROVIDER_OUTCOME_STATES = frozenset(
    {"accepted", "failed", "uncertain", "recovered", "retry", "conflict", "unresolved"}
)
PROVIDER_OUTCOME_SOURCES = frozenset(
    {"inventory-recovery", "prepared-replay", "planned", "journal"}
)
DRAIN_INTENT_STATES = frozenset({"active", "canceling"})
DEFAULT_UNCERTAIN_CREATE_EXPIRY_SECONDS = 300.0

_LOCAL_LOCKS_GUARD = RLock()
_LOCAL_LOCKS: dict[Path, Lock] = {}


class AutoscalerStateError(RuntimeError):
    pass


class OperationConflictError(AutoscalerStateError):
    pass


class OperationStateError(AutoscalerStateError):
    pass


class AutoscalerProcessLock:
    """One process-lifetime autoscaler lock for the supported local topology.

    The kernel owns the lock and releases it if the process exits. Unlike a
    renewable wall-clock lease, a live controller can never silently become a
    stale writer merely because a renewal thread was delayed.
    """

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._local_lock: Lock | None = None
        self._file: Any | None = None

    @property
    def held(self) -> bool:
        return self._file is not None

    def acquire(self, *, blocking: bool = False) -> bool:
        if self.held:
            return True
        resolved = self.path.resolve()
        resolved.parent.mkdir(parents=True, exist_ok=True)
        with _LOCAL_LOCKS_GUARD:
            local_lock = _LOCAL_LOCKS.get(resolved)
            if local_lock is None:
                local_lock = Lock()
                _LOCAL_LOCKS[resolved] = local_lock
        if not local_lock.acquire(blocking=blocking):
            return False
        lock_file = None
        try:
            lock_file = resolved.open("a+", encoding="utf-8")
            os.chmod(resolved, 0o600)
            flags = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
            try:
                fcntl.flock(lock_file.fileno(), flags)
            except BlockingIOError:
                lock_file.close()
                return False
            self._local_lock = local_lock
            self._file = lock_file
            return True
        finally:
            if self._file is None:
                if lock_file is not None and not lock_file.closed:
                    lock_file.close()
                local_lock.release()

    def release(self) -> None:
        lock_file = self._file
        local_lock = self._local_lock
        self._file = None
        self._local_lock = None
        if lock_file is not None:
            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
            finally:
                lock_file.close()
        if local_lock is not None:
            local_lock.release()

    def __enter__(self) -> "AutoscalerProcessLock":
        if not self.acquire(blocking=True):
            raise AutoscalerStateError(f"could not acquire autoscaler lock {self.path}")
        return self

    def __exit__(self, *_exc: object) -> None:
        self.release()


@dataclass(frozen=True)
class ProviderOperation:
    operation_id: str
    intent_key: str
    kind: str
    deployment_id: str
    role: str
    state: str
    request: dict[str, Any]
    response: dict[str, Any]
    target_job_ids: tuple[str, ...]
    created_at: datetime
    updated_at: datetime
    last_error: str = ""


@dataclass(frozen=True)
class ProviderOperationOutcome:
    operation_id: str
    kind: str
    role: str
    state: str
    job_ids: tuple[str, ...]
    source: str
    error: str = ""

    def __post_init__(self) -> None:
        _required("operation_id", self.operation_id)
        _operation_kind(self.kind)
        _provider_role(self.role)
        if self.state not in PROVIDER_OUTCOME_STATES:
            raise ValueError(f"invalid provider outcome state: {self.state}")
        if self.source not in PROVIDER_OUTCOME_SOURCES:
            raise ValueError(f"invalid provider outcome source: {self.source}")

    @classmethod
    def from_operation(
        cls,
        operation: ProviderOperation,
        *,
        source: str,
        state: str | None = None,
        job_ids: tuple[str, ...] | None = None,
        error: str | None = None,
    ) -> "ProviderOperationOutcome":
        return cls(
            operation_id=operation.operation_id,
            kind=operation.kind,
            role=operation.role,
            state=state or operation.state,
            job_ids=operation.target_job_ids if job_ids is None else job_ids,
            source=source,
            error=operation.last_error if error is None else error,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "operationId": self.operation_id,
            "kind": self.kind,
            "role": self.role,
            "state": self.state,
            "jobIds": list(self.job_ids),
            "source": self.source,
            "error": self.error,
        }


@dataclass(frozen=True)
class DrainIntent:
    deployment_id: str
    job_id: str
    role: str
    token: str
    state: str
    created_at: datetime
    updated_at: datetime


def stable_provider_operation_id(
    deployment_id: str,
    kind: str,
    intent_key: str,
) -> str:
    deployment = _required("deployment_id", deployment_id)
    operation_kind = _operation_kind(kind)
    key = _required("intent_key", intent_key)
    value = uuid5(
        NAMESPACE_URL,
        f"ucloud-sandboxes/provider-operation/{deployment}/{operation_kind}/{key}",
    )
    return f"provider-{value.hex}"


class AutoscalerStateStore:
    """PostgreSQL journal for provider ambiguity and desired drain state."""

    def __init__(self, source: Path | Any) -> None:
        self._routing = (
            open_routing_store(Path(source))
            if isinstance(source, (str, Path))
            else source
        )
        self.path = Path(self._routing.path)

    def process_lock(self) -> AutoscalerProcessLock:
        return AutoscalerProcessLock(self.path.with_name("autoscaler-state.lock"))

    def prepare_drain_intent(self, *, deployment_id: str, job_id: str, role: str, now=None) -> DrainIntent:
        key = _drain_key(deployment_id, job_id)
        role = _required("role", role)
        stamp = _datetime_to_us(_normalized_now(now))
        with self._transaction() as conn:
            row = conn.execute(
                "INSERT INTO drain_intents (deployment_id, job_id, role, token, state, created_at_us, updated_at_us) "
                "VALUES (%s, %s, %s, %s, 'active', %s, %s) ON CONFLICT (deployment_id, job_id) "
                "DO UPDATE SET updated_at_us = EXCLUDED.updated_at_us RETURNING *",
                (*key, role, f"drain-{uuid4().hex}", stamp, stamp),
            ).fetchone()
            intent = _drain_from_row(row)
            if intent.role != role:
                raise OperationConflictError(f"drain role changed for job {job_id}")
            if intent.state != "active":
                raise OperationStateError(f"drain intent for job {job_id} is {intent.state}")
            return intent

    def pending_drain_intents(self, *, deployment_id: str) -> list[DrainIntent]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM drain_intents WHERE deployment_id = %s ORDER BY created_at_us, job_id",
                (_required("deployment_id", deployment_id),),
            ).fetchall()
        return [_drain_from_row(row) for row in rows]

    def begin_drain_cancellation(self, *, deployment_id: str, job_id: str, now=None) -> DrainIntent:
        key = _drain_key(deployment_id, job_id)
        with self._transaction() as conn:
            row = conn.execute(
                "UPDATE drain_intents SET state = 'canceling', updated_at_us = %s "
                "WHERE deployment_id = %s AND job_id = %s AND state = 'active' RETURNING *",
                (_datetime_to_us(_normalized_now(now)), *key),
            ).fetchone()
            if row is None:
                row = self._drain_row(conn, *key)
                if row is None:
                    raise KeyError(f"drain intent not found: {deployment_id}/{job_id}")
            intent = _drain_from_row(row)
            if intent.state != "canceling":
                raise OperationStateError(f"drain intent for job {job_id} is {intent.state}")
            return intent

    def retire_drain_intent(self, *, deployment_id: str, job_id: str) -> DrainIntent | None:
        with self._transaction() as conn:
            row = conn.execute("DELETE FROM drain_intents WHERE deployment_id = %s AND job_id = %s RETURNING *",
                               _drain_key(deployment_id, job_id)).fetchone()
            return _drain_from_row(row) if row is not None else None

    def rotate_pending_deletes(
        self, *, deployment_id: str, pending: Sequence[tuple[str, str]],
        recorded: Collection[tuple[str, str]], budget: int, now: datetime | None = None,
    ) -> list[tuple[str, str]]:
        """Pick ``budget`` (sandbox id, delete operation id) intents to replay.

        Least recently attempted first, then ``pending`` order. The pick is
        stamped before any replay, so a crash or hung worker also rotates the
        queue; only rows of intents no longer ``recorded`` are forgotten.
        """
        deployment = _required("deployment_id", deployment_id)
        now_us = _datetime_to_us(_normalized_now(now))
        order = {key: index for index, key in enumerate(pending)}
        with self._transaction() as conn:
            attempted = {(row[0], row[1]): row[2] for row in conn.execute(
                "SELECT sandbox_id, delete_operation_id, attempted_at_us "
                "FROM pending_delete_attempts WHERE deployment_id = %s", (deployment,)).fetchall()}
            selected = sorted(order, key=lambda key: (attempted.get(key, -1), order[key]))
            stale_keys = [(deployment, *key) for key in attempted if key not in recorded]
            if stale_keys:
                with conn.cursor() as cur:
                    cur.executemany(
                        "DELETE FROM pending_delete_attempts WHERE deployment_id = %s "
                        "AND sandbox_id = %s AND delete_operation_id = %s",
                        stale_keys,
                    )
            stamped = [(deployment, *key, now_us) for key in selected[:max(0, budget)]]
            if stamped:
                with conn.cursor() as cur:
                    cur.executemany(
                        "INSERT INTO pending_delete_attempts "
                        "(deployment_id, sandbox_id, delete_operation_id, attempted_at_us) "
                        "VALUES (%s, %s, %s, %s) "
                        "ON CONFLICT (deployment_id, sandbox_id, delete_operation_id) "
                        "DO UPDATE SET attempted_at_us = EXCLUDED.attempted_at_us",
                        stamped,
                    )
        return selected[:max(0, budget)]

    def track_stuck_starts(
        self, *, deployment_id: str, keys: Collection[tuple[str, str, int, str]],
        now: datetime | None = None,
    ) -> dict[tuple[str, str, int, str], datetime]:
        """Return when each candidate was first seen, forgetting any not seen now.

        A candidate missing from one cycle starts over: only an unbroken run of
        sightings counts toward its age.
        """
        deployment = _required("deployment_id", deployment_id)
        now_us = _datetime_to_us(_normalized_now(now))
        current = set(keys)
        with self._transaction() as conn:
            seen = {(row[0], row[1], int(row[2]), row[3]): int(row[4]) for row in conn.execute(
                "SELECT job_id, sandbox_id, generation, operation_id, first_seen_us "
                "FROM stuck_start_sightings WHERE deployment_id = %s", (deployment,)).fetchall()}
            gone = [(deployment, *key) for key in seen if key not in current]
            if gone:
                with conn.cursor() as cur:
                    cur.executemany(
                        "DELETE FROM stuck_start_sightings WHERE deployment_id = %s AND job_id = %s "
                        "AND sandbox_id = %s AND generation = %s AND operation_id = %s",
                        gone,
                    )
            added = [(deployment, *key, now_us) for key in current if key not in seen]
            if added:
                with conn.cursor() as cur:
                    cur.executemany(
                        "INSERT INTO stuck_start_sightings "
                        "(deployment_id, job_id, sandbox_id, generation, operation_id, first_seen_us) "
                        "VALUES (%s, %s, %s, %s, %s, %s)",
                        added,
                    )
        return {key: _us_to_datetime(seen.get(key, now_us)) for key in current}

    def get_drain_intent(
        self,
        deployment_id: str,
        job_id: str,
    ) -> DrainIntent | None:
        with self._connect() as conn:
            row = self._drain_row(conn, str(deployment_id), str(job_id))
        return _drain_from_row(row) if row is not None else None

    def allocate_operation_intent_key(self, *, deployment_id: str, kind: str, base_key: str, now=None) -> str:
        """Reserve the next incarnation only once the previous operation is terminal."""
        deployment = _required("deployment_id", deployment_id)
        base = _required("base_key", base_key)
        with self._transaction() as conn:
            row = conn.execute(
                "INSERT INTO operation_slots (deployment_id, kind, base_key, incarnation, state, updated_at_us) "
                "VALUES (%s, %s, %s, 1, 'reserved', %s) ON CONFLICT (deployment_id, kind, base_key) DO UPDATE "
                "SET incarnation = operation_slots.incarnation + 1, state = 'reserved', updated_at_us = EXCLUDED.updated_at_us "
                "WHERE operation_slots.state IN ('settled', 'failed') RETURNING incarnation",
                (deployment, _operation_kind(kind), base, _datetime_to_us(_normalized_now(now))),
            ).fetchone()
            if row is None:
                row = conn.execute(
                    "SELECT incarnation FROM operation_slots WHERE deployment_id = %s AND kind = %s AND base_key = %s",
                    (deployment, _operation_kind(kind), base),
                ).fetchone()
        return base if row[0] == 1 else f"{base}#{row[0]}"

    def prepare_operation(self, *, intent_key: str, kind: str, deployment_id: str, request: dict[str, Any],
                          role: str, target_job_ids: Iterable[str] = (), now=None) -> ProviderOperation:
        key = _required("intent_key", intent_key)
        kind = _operation_kind(kind)
        deployment = _required("deployment_id", deployment_id)
        role = _provider_role(role)
        request = _json_object("request", request)
        job_ids = _job_ids(target_job_ids)
        operation_id = stable_provider_operation_id(deployment, kind, key)
        stamp = _datetime_to_us(_normalized_now(now))
        with self._transaction() as conn:
            row = self._operation_row(conn, operation_id)
            if row is not None:
                old = _operation_from_row(row)
                if (old.intent_key, old.kind, old.deployment_id, old.role, old.request, old.target_job_ids) != (
                    key, kind, deployment, role, request, job_ids,
                ):
                    raise OperationConflictError(f"provider operation intent changed: {key}")
                return old
            row = conn.execute(
                "INSERT INTO provider_operations (operation_id, intent_key, kind, deployment_id, role, state, "
                "request_json, response_json, target_job_ids_json, created_at_us, updated_at_us, last_error) "
                "VALUES (%s, %s, %s, %s, %s, 'prepared', %s, '{}', %s, %s, %s, '') RETURNING *",
                (operation_id, key, kind, deployment, role, _json_dump(request), _json_dump(list(job_ids)), stamp, stamp),
            ).fetchone()
            return self._record_slot(conn, row)

    def begin_provider_call(self, operation_id: str, *, now=None) -> ProviderOperation:
        return self._transition(operation_id, "prepared", "uncertain", now)

    def mark_operation_accepted(self, operation_id: str, *, response: dict[str, Any],
                                target_job_ids: Iterable[str] = (), now=None) -> ProviderOperation:
        return self._transition(operation_id, "uncertain", "accepted", now, response=response,
                                target_job_ids=target_job_ids, last_error="")

    def mark_operation_uncertain(self, operation_id: str, *, error: str, now=None) -> ProviderOperation:
        return self._transition(operation_id, "uncertain", "uncertain", now, last_error=str(error))

    def mark_operation_failed(self, operation_id: str, *, error: str, response=None, now=None) -> ProviderOperation:
        return self._transition(operation_id, "uncertain", "failed", now, response=response, last_error=str(error))

    def get_operation(self, operation_id: str) -> ProviderOperation | None:
        with self._connect() as conn:
            row = self._operation_row(conn, operation_id)
        return _operation_from_row(row) if row is not None else None

    def list_operations(self, *, kind: str | None = None, states: Iterable[str] | None = None) -> list[ProviderOperation]:
        selected = {str(state) for state in states or ()}
        if invalid := selected - OPERATION_STATES:
            raise ValueError(f"invalid provider operation states: {sorted(invalid)}")
        query, args = "SELECT * FROM provider_operations WHERE TRUE", []
        if kind is not None:
            query += " AND kind = %s"
            args.append(_operation_kind(kind))
        if selected:
            query += " AND state = ANY(%s)"
            args.append(sorted(selected))
        with self._connect() as conn:
            rows = conn.execute(query + " ORDER BY created_at_us, operation_id", args).fetchall()
        return [_operation_from_row(row) for row in rows]

    def reconcile_provider_inventory(
        self, instances: Iterable[ProviderInstance], *, now: datetime | None = None,
        uncertain_create_expiry_seconds: float | None = DEFAULT_UNCERTAIN_CREATE_EXPIRY_SECONDS,
    ) -> list[ProviderOperationOutcome]:
        now = _normalized_now(now)
        labels, observed, final = {}, set(), set()
        for instance in instances:
            job_id = str(instance.id or "").strip()
            if not job_id:
                continue
            observed.add(job_id)
            if instance.is_final:
                final.add(job_id)
            identity = tuple(str(instance.labels.get(key) or "").strip()
                             for key in (PROVIDER_OPERATION_LABEL, DEPLOYMENT_LABEL))
            if all(identity):
                labels.setdefault(identity, []).append(job_id)

        active = observed - final
        results = []
        pending = self.list_operations(states={"uncertain", "accepted"})
        # Report creates before stops, preserving creation order within each kind.
        for op in sorted(pending, key=lambda operation: operation.kind):
            targets = set(op.target_job_ids)
            jobs, error = op.target_job_ids, ""
            if op.state == "accepted":
                # Providers may remove terminated instances entirely. An accepted
                # stop is complete once none of its targets are still active.
                complete = targets <= observed if op.kind == "create" else targets.isdisjoint(active)
                if not targets or not complete:
                    continue
                self._transition(op.operation_id, "accepted", "settled", now)
                if op.kind == "create":
                    continue
                state = "recovered"
            elif op.kind == "stop":
                # An uncertain stop needs explicit terminal evidence, or a retry.
                done = bool(targets) and targets <= final
                response = {**op.response, "providerCallStarted": True}
                if done:
                    response["recoveredFromFinalJobInventory"] = True
                self._transition(op.operation_id, "uncertain", "settled" if done else "prepared", now,
                                 response=response, last_error="" if done else op.last_error)
                state = "recovered" if done else "retry"
            else:
                jobs = _job_ids(labels.get((op.operation_id, op.deployment_id), ()))
                expiry = uncertain_create_expiry_seconds
                if len(jobs) == 1:
                    self._transition(op.operation_id, "uncertain", "settled", now,
                                     response={"recoveredFromJobInventory": True}, target_job_ids=jobs, last_error="")
                    state = "recovered"
                elif jobs:
                    state = "conflict"
                elif expiry and expiry > 0 and (now - op.updated_at).total_seconds() >= expiry:
                    note = f"expired unresolved after {int(expiry)}s without matching provider instance"
                    error = f"{op.last_error}; {note}" if op.last_error else note
                    self.mark_operation_failed(op.operation_id, error=error, now=now,
                                               response={"expiredUnresolvedFromJobInventory": True})
                    state = "failed"
                else:
                    state = "unresolved"
            results.append(ProviderOperationOutcome.from_operation(
                op, source="inventory-recovery", state=state, job_ids=jobs, error=error))
        return results

    def compact_terminal_history(self, *, keep: int = 1000) -> int:
        """Bound settled/failed audit rows; slot state preserves incarnation."""

        retain = max(0, int(keep))
        with self._transaction() as conn:
            cur = conn.execute(
                """
                DELETE FROM provider_operations
                WHERE operation_id IN (
                    SELECT operation_id FROM provider_operations
                    WHERE state IN ('settled', 'failed')
                    ORDER BY updated_at_us DESC, operation_id DESC
                    OFFSET %s
                )
                """,
                (retain,),
            )
            return max(0, int(cur.rowcount or 0))

    def _transition(self, operation_id: str, expected: str, state: str, now: datetime | None, *,
                    response=None, target_job_ids=None, last_error=None) -> ProviderOperation:
        """Compare and advance the operation and its planning slot in one transaction."""
        payload = _json_dump(_json_object("response", response)) if response is not None else None
        jobs = _json_dump(list(_job_ids(target_job_ids))) if target_job_ids is not None else None
        stamp = _datetime_to_us(_normalized_now(now))
        with self._transaction() as conn:
            row = conn.execute(
                "UPDATE provider_operations SET state = %s, response_json = COALESCE(%s, response_json), "
                "target_job_ids_json = COALESCE(%s, target_job_ids_json), updated_at_us = %s, "
                "last_error = COALESCE(%s, last_error) WHERE operation_id = %s AND state = %s RETURNING *",
                (state, payload, jobs, stamp, last_error, operation_id, expected),
            ).fetchone()
            if row is None:
                current = self._operation_row(conn, operation_id)
                if current is None:
                    raise KeyError(f"provider operation not found: {operation_id}")
                raise OperationStateError(f"operation {operation_id} is {current['state']}; expected {expected}")
            return self._record_slot(conn, row)

    @staticmethod
    def _record_slot(conn, row) -> ProviderOperation:
        operation = _operation_from_row(row)
        base_key, incarnation = _split_intent_key(operation.intent_key)
        conn.execute(
            """
            INSERT INTO operation_slots (
                deployment_id, kind, base_key, incarnation, state, updated_at_us
            ) VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT(deployment_id, kind, base_key) DO UPDATE SET
                incarnation = EXCLUDED.incarnation,
                state = EXCLUDED.state,
                updated_at_us = EXCLUDED.updated_at_us
            WHERE operation_slots.incarnation <= EXCLUDED.incarnation
            """,
            (operation.deployment_id, operation.kind, base_key, incarnation, operation.state, row["updated_at_us"]),
        )
        return operation

    @staticmethod
    def _operation_row(conn, operation_id):
        return conn.execute("SELECT * FROM provider_operations WHERE operation_id = %s", (str(operation_id),)).fetchone()

    @staticmethod
    def _drain_row(conn, deployment_id, job_id):
        return conn.execute("SELECT * FROM drain_intents WHERE deployment_id = %s AND job_id = %s",
                            (deployment_id, job_id)).fetchone()

    def _connect(self):
        return self._routing.read_connection()

    def _transaction(self):
        return self._routing.advisory_transaction("autoscaler_state")


def _operation_from_row(row: Mapping[str, Any]) -> ProviderOperation:
    state = str(row["state"])
    if state not in OPERATION_STATES:
        raise AutoscalerStateError(f"invalid provider operation state: {state}")
    return ProviderOperation(
        operation_id=str(row["operation_id"]),
        intent_key=str(row["intent_key"]),
        kind=_operation_kind(row["kind"]),
        deployment_id=str(row["deployment_id"]),
        role=_provider_role(row["role"]),
        state=state,
        request=_json_load_object(str(row["request_json"])),
        response=_json_load_object(str(row["response_json"])),
        target_job_ids=tuple(_json_load_list(str(row["target_job_ids_json"]))),
        created_at=_us_to_datetime(int(row["created_at_us"])),
        updated_at=_us_to_datetime(int(row["updated_at_us"])),
        last_error=str(row["last_error"]),
    )


def _drain_key(deployment_id, job_id):
    return _required("deployment_id", deployment_id), _required("job_id", job_id)


def _drain_from_row(row: Mapping[str, Any]) -> DrainIntent:
    state = str(row["state"])
    if state not in DRAIN_INTENT_STATES:
        raise AutoscalerStateError(f"invalid drain state: {state}")
    return DrainIntent(
        deployment_id=str(row["deployment_id"]),
        job_id=str(row["job_id"]),
        role=str(row["role"]),
        token=str(row["token"]),
        state=state,
        created_at=_us_to_datetime(int(row["created_at_us"])),
        updated_at=_us_to_datetime(int(row["updated_at_us"])),
    )


def _split_intent_key(intent_key: str) -> tuple[str, int]:
    base, marker, raw_incarnation = intent_key.rpartition("#")
    if marker and raw_incarnation.isdigit() and int(raw_incarnation) >= 2:
        return base, int(raw_incarnation)
    return intent_key, 1


def _normalized_now(value: datetime | None) -> datetime:
    current = value or datetime.now(timezone.utc)
    if current.tzinfo is None:
        return current.replace(tzinfo=timezone.utc)
    return current.astimezone(timezone.utc)


def _datetime_to_us(value: datetime) -> int:
    return int(value.timestamp() * 1_000_000)


def _us_to_datetime(value: int) -> datetime:
    return datetime.fromtimestamp(value / 1_000_000, tz=timezone.utc)


def _required(label: str, value: object) -> str:
    cleaned = str(value or "").strip()
    if not cleaned:
        raise ValueError(f"{label} is required")
    return cleaned


def _operation_kind(value: object) -> str:
    kind = str(value).strip()
    if kind not in OPERATION_KINDS:
        raise ValueError(f"invalid provider operation kind: {kind}")
    return kind


def _provider_role(value: object) -> str:
    role = str(value).strip()
    if role not in PROVIDER_ROLES:
        raise ValueError(f"invalid provider operation role: {role}")
    return role


def _job_ids(values: Iterable[str]) -> tuple[str, ...]:
    return tuple(
        dict.fromkeys(value for item in values if (value := str(item).strip()))
    )


def _json_object(label: str, value: object) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be a JSON object")
    _json_dump(value)
    return dict(value)


def _json_dump(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _json_load_object(value: str) -> dict[str, Any]:
    raw = json.loads(value)
    if not isinstance(raw, dict):
        raise AutoscalerStateError("journal JSON is not an object")
    return raw


def _json_load_list(value: str) -> list[str]:
    raw = json.loads(value)
    if not isinstance(raw, list):
        raise AutoscalerStateError("journal JSON is not a list")
    return [str(item) for item in raw]
