"""Single PostgreSQL RoutingStore: routes, lifecycle, reconciliation, programs, and managed processes."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
import json
from typing import Any, Iterable
from uuid import uuid4

from .. import routing as _routing
from ..managed_process import ManagedProcessRecord
from ..models import SandboxInventoryEntry, parse_iso_datetime
from ..routing_transitions import (
    PROGRAM_REQUEST_STATES,
    classify_absent_node_routes,
    plan_node_epoch_retirement,
    plan_observed_route_updates,
    plan_sandbox_state_transition,
    project_program_request_transition,
    validate_program_transition_args,
    validate_sandbox_state_transition_args,
)
from .routing_demand import RoutingDemandMixin
from .routing_groups import RoutingGroupsMixin
from .routing_tx import RoutingTxBase, TableSpec, transactional


SANDBOXES_TABLE: TableSpec[_routing.SandboxRoute] = TableSpec(
    table="sandboxes",
    pk="sandbox_id",
    columns=(
        "sandbox_id", "node_id", "job_id", "node_url", "resources_json", "spec_json", "state",
        "generation", "create_operation_id", "spec_hash", "delete_operation_id", "node_epoch",
        "activity_epoch", "route_epoch", "worker_state", "storage_schema",
        "snapshot_manifest_digest", "snapshot_repository", "snapshot_tag",
        "storage_snapshot_json", "created_at", "updated_at",
    ),
    from_row=lambda row: _routing._sandbox_route_from_row(row),
    encoders={
        "resources_json": lambda route: _routing._resources_json(route.resources),
        "spec_json": lambda route: _routing._object_json(route.spec),
        "activity_epoch": lambda route: max(0, route.activity_epoch),
        "route_epoch": lambda route: max(1, route.route_epoch),
        "storage_snapshot_json": lambda route: _routing._object_json(route.storage_snapshot),
    },
)

PROGRAM_REQUESTS_TABLE: TableSpec[_routing.ProgramRequestState] = TableSpec(
    table="program_requests",
    pk="request_id",
    columns=(
        "request_id", "rollout_id", "sandbox_id", "sandbox_generation",
        "state", "resources_json", "accepted_at", "parked_at",
        "response_ready_at", "wake_started_at", "wake_completed_at",
        "updated_at", "last_error",
    ),
    from_row=lambda row: _routing._program_request_from_row(row),
    encoders={"resources_json": lambda item: _routing._resources_json(item.resources)},
    conflict_update_columns=(
        "state", "resources_json", "accepted_at", "parked_at",
        "response_ready_at", "wake_started_at", "wake_completed_at",
        "updated_at", "last_error",
    ),
)


class RoutingStore(RoutingDemandMixin, RoutingGroupsMixin, RoutingTxBase):
    """Single PostgreSQL-backed routing authority: routes, demand, groups, and programs."""

    # Replaced (never mutated) by placement_routes_readonly.
    _placement_route_memo: dict[str, tuple[tuple[Any, ...], _routing.SandboxRoute]] = {}

    def get_sandbox(self, sandbox_id: str) -> _routing.SandboxRoute | None:
        # A single-row read is one autocommit statement's snapshot. Mutations
        # still revalidate their generation in a write transaction.
        return self.get_sandbox_readonly(sandbox_id)

    def get_sandbox_readonly(self, sandbox_id: str) -> _routing.SandboxRoute | None:
        row = self._fetchone_readonly(SANDBOXES_TABLE.by_pk_sql, (sandbox_id,))
        return _routing._sandbox_route_from_row(row) if row is not None else None

    def get_sandbox_loss(self, sandbox_id: str) -> dict[str, Any] | None:
        """Return terminal loss only for the latest, still-absent incarnation."""
        cutoff = (
            _routing.utc_now() - timedelta(seconds=_routing.PROGRAM_TERMINAL_RETENTION_SECONDS)
        ).isoformat()
        with self._read() as conn:
            row = conn.execute(
                """
                SELECT loss.sandbox_id, loss.generation, loss.job_id,
                       loss.reason, loss.lost_at
                FROM sandbox_losses AS loss
                JOIN sandbox_generation_hwm AS hwm USING (sandbox_id)
                WHERE loss.sandbox_id = %s AND loss.generation = hwm.generation
                  AND loss.lost_at > %s
                  AND NOT EXISTS (
                      SELECT 1 FROM sandboxes WHERE sandbox_id = loss.sandbox_id
                  )
                """,
                (sandbox_id, cutoff),
            ).fetchone()
        return dict(row) if row is not None else None

    def terminal_sandbox_incarnations(
        self, candidates: set[tuple[str, int]] | None = None,
    ) -> dict[tuple[str, int], str]:
        """Batch proven worker losses and explicit deletions for relay cleanup."""
        if candidates is not None and not candidates:
            return {}
        cutoff = (
            _routing.utc_now() - timedelta(seconds=_routing.PROGRAM_TERMINAL_RETENTION_SECONDS)
        ).isoformat()
        with self._connect() as conn:
            if candidates is not None:
                # Probe current callers through their incarnation indexes. A
                # long-lived deployment's terminal history is not relay work.
                terminal: dict[tuple[str, int], str] = {}
                keys = sorted(candidates)
                for start in range(0, len(keys), 200):
                    batch = keys[start : start + 200]
                    values = ",".join("(%s,%s)" for _ in batch)
                    args = tuple(value for key in batch for value in key) + (cutoff,)
                    prefix = f"WITH candidates(sandbox_id,generation) AS (VALUES {values}) "
                    for reason, predicate in (
                        (
                            "sandbox_deleted",
                            "SELECT 1 FROM program_requests p "
                            "WHERE p.sandbox_id=c.sandbox_id AND p.sandbox_generation=c.generation "
                            "AND p.state='terminal' AND p.last_error='sandbox deletion requested' "
                            "AND p.updated_at > %s",
                        ),
                        (
                            "node_lost",
                            "SELECT 1 FROM sandbox_losses l "
                            "WHERE l.sandbox_id=c.sandbox_id AND l.generation=c.generation "
                            "AND l.lost_at > %s",
                        ),
                    ):
                        terminal.update(
                            ((str(row[0]), int(row[1])), reason)
                            for row in conn.execute(
                                prefix
                                + "SELECT c.sandbox_id,c.generation FROM candidates c "
                                f"WHERE EXISTS ({predicate})",
                                args,
                            )
                        )
                return terminal
            terminal = {
                (str(row[0]), int(row[1])): "sandbox_deleted"
                for row in conn.execute(
                    "SELECT DISTINCT sandbox_id, sandbox_generation FROM program_requests "
                    "WHERE state = 'terminal' AND last_error = 'sandbox deletion requested' "
                    "AND updated_at > %s",
                    (cutoff,),
                )
            }
            terminal.update(
                ((str(row[0]), int(row[1])), "node_lost")
                for row in conn.execute(
                    "SELECT sandbox_id, generation FROM sandbox_losses WHERE lost_at > %s",
                    (cutoff,),
                )
            )
            return terminal

    def get_managed_process(
        self,
        sandbox_id: str,
        job_id: str = "",
        *,
        sandbox_generation: int | None = None,
    ) -> ManagedProcessRecord | None:
        with self._read() as conn:
            row = conn.execute(
                "SELECT sandbox_generation, record_json FROM managed_processes WHERE sandbox_id = %s",
                (sandbox_id,),
            ).fetchone()
        if row is None:
            return None
        if sandbox_generation is not None and int(row["sandbox_generation"]) != sandbox_generation:
            return None
        try:
            record = ManagedProcessRecord.from_dict(json.loads(row["record_json"]))
        except (TypeError, ValueError, json.JSONDecodeError):
            return None
        if job_id and record.job_id != job_id:
            return None
        return record

    def managed_processes_readonly(
        self, sandbox_ids: Iterable[str],
    ) -> dict[str, ManagedProcessRecord]:
        """Cached job records by sandbox, in one statement (any generation)."""
        with self._read() as conn:
            rows = conn.execute(
                "SELECT sandbox_id, record_json FROM managed_processes WHERE sandbox_id = ANY(%s)",
                (sorted(set(sandbox_ids)),),
            ).fetchall()
        records = {}
        for row in rows:
            try:
                records[row["sandbox_id"]] = ManagedProcessRecord.from_dict(
                    json.loads(row["record_json"])
                )
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
        return records

    @transactional
    def upsert_managed_process(
        self,
        route: _routing.SandboxRoute,
        record: ManagedProcessRecord,
    ) -> ManagedProcessRecord:
        if (
            record.sandbox_id != route.sandbox_id
            or record.sandbox_generation != route.generation
        ):
            raise _routing.SandboxRouteConflictError(
                "managed process does not belong to the routed sandbox generation"
            )
        record.validate()
        with self._transaction() as conn:
            row = conn.execute(
                """
                SELECT s.generation, m.record_json FROM sandboxes AS s
                LEFT JOIN managed_processes AS m USING (sandbox_id)
                WHERE s.sandbox_id = %s
                """,
                (route.sandbox_id,),
            ).fetchone()
            if row is None or int(row["generation"]) != route.generation:
                raise _routing.SandboxRouteConflictError(
                    "managed process route generation is no longer current"
                )
            if row["record_json"] is not None:
                existing = ManagedProcessRecord.from_dict(json.loads(row["record_json"]))
                if replace(existing, updated_at=record.updated_at) == record:
                    return existing
                if existing.sandbox_generation > record.sandbox_generation:
                    raise _routing.SandboxRouteConflictError(
                        "managed process generation is fenced by newer state"
                    )
                if existing.sandbox_generation == record.sandbox_generation and (
                    existing.job_id != record.job_id
                    or existing.spec_sha256 != record.spec_sha256
                ):
                    raise _routing.SandboxRouteConflictError(
                        "sandbox generation already owns another managed process"
                    )
                if existing.sandbox_generation == record.sandbox_generation and (
                    existing.sequence > record.sequence
                    or (existing.terminal and not record.terminal)
                    or (
                        existing.sequence == record.sequence
                        and (
                            existing.stdout_bytes > record.stdout_bytes
                            or existing.stderr_bytes > record.stderr_bytes
                        )
                    )
                ):
                    return existing
            conn.execute(
                """
                INSERT INTO managed_processes (
                    sandbox_id, sandbox_generation, job_id,
                    spec_sha256, record_json, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT(sandbox_id) DO UPDATE SET
                    sandbox_generation = excluded.sandbox_generation,
                    job_id = excluded.job_id,
                    spec_sha256 = excluded.spec_sha256,
                    record_json = excluded.record_json,
                    updated_at = excluded.updated_at
                """,
                (
                    record.sandbox_id,
                    record.sandbox_generation,
                    record.job_id,
                    record.spec_sha256,
                    _routing._object_json(record.to_dict()),
                    record.updated_at or _routing.utc_now().isoformat(),
                ),
            )
        return record

    def storage_snapshot_dependencies_readonly(
        self, *, require_complete: bool = False
    ) -> list[dict[str, Any]]:
        """GC roots, including live remote layers after restore authority expires."""
        with self._connect() as conn:
            if (
                require_complete
                and conn.execute(
                    """
                SELECT 1 FROM sandboxes s
                LEFT JOIN sandbox_storage_dependencies d
                  ON s.sandbox_id = d.sandbox_id AND s.generation = d.generation
                WHERE d.sandbox_id IS NULL LIMIT 1
                """
                ).fetchone()
                is not None
            ):
                raise ValueError(
                    "cannot GC before every sandbox reports its storage dependencies; "
                    "wait for current worker heartbeats or republish its parked snapshot"
                )
            rows = conn.execute(
                """
                SELECT d.storage_snapshot_json
                FROM sandbox_storage_dependencies d JOIN sandboxes s
                  ON s.sandbox_id = d.sandbox_id AND s.generation = d.generation
                WHERE d.storage_snapshot_json != '{}'
                UNION
                SELECT storage_snapshot_json FROM sandboxes
                  WHERE storage_snapshot_json != '{}'
                """
            ).fetchall()
        return [_routing._object(json.loads(row[0])) for row in rows]

    def sandbox_route_rows_readonly(self, *, node_identity=None):
        """Fresh rows for readers that memoize validation of identical rows."""
        where = (
            "WHERE node_id=%s OR job_id=%s OR node_url IN (%s,%s)" if node_identity else ""
        )
        with self._connect() as conn:
            return conn.execute(
                "SELECT * FROM sandboxes " + where + " ORDER BY sandbox_id",
                node_identity or (),
            ).fetchall()

    def sandbox_routes_readonly(self) -> list[_routing.SandboxRoute]:
        return [
            _routing._sandbox_route_from_row(row)
            for row in self.sandbox_route_rows_readonly()
        ]

    def sandbox_status_rows_readonly(self, sandbox_ids=()) -> list[Any]:
        """Read lifecycle identity without transferring full user specifications."""
        where = (
            " WHERE sandbox_id IN (" + ",".join("%s" for _ in sandbox_ids) + ")"
            if sandbox_ids
            else ""
        )
        with self._connect() as conn:
            return conn.execute(
                """SELECT sandbox_id, node_id, job_id, node_url, state, generation,
                          create_operation_id, spec_hash, delete_operation_id,
                          node_epoch, activity_epoch, route_epoch, worker_state, storage_schema,
                          snapshot_manifest_digest, snapshot_repository, snapshot_tag,
                          CASE WHEN worker_state = 'attached' THEN '{}'
                               ELSE storage_snapshot_json END AS storage_snapshot_json,
                          created_at, updated_at
                   FROM sandboxes"""
                + where
                + " ORDER BY sandbox_id",
                tuple(sandbox_ids),
            ).fetchall()

    def _memoized_routes(
        self, rows: Iterable[Any], *, replace_all: bool
    ) -> list[_routing.SandboxRoute]:
        previous = self._placement_route_memo
        fresh: dict[str, tuple[tuple[Any, ...], _routing.SandboxRoute]] = {}
        routes: list[_routing.SandboxRoute] = []
        for row in rows:
            key = tuple(row.values())
            sandbox_id = row["sandbox_id"]
            cached = previous.get(sandbox_id)
            if cached is not None and cached[0] == key:
                route = cached[1]
                if replace_all:
                    fresh[sandbox_id] = cached
            else:
                route = _routing._sandbox_route_from_row(row)
                fresh[sandbox_id] = (key, route)
            routes.append(route)
        if replace_all:
            self._placement_route_memo = fresh
        elif fresh:
            self._placement_route_memo = {**self._placement_route_memo, **fresh}
        return routes

    def placement_routes_readonly(self) -> list[_routing.SandboxRoute]:
        """Fresh fleet routes for placement, reusing decodes of unchanged rows."""
        return self._memoized_routes(self.sandbox_route_rows_readonly(), replace_all=True)

    def assigned_node_identities(
        self, *, node_id: str, job_id: str, node_url: str,
    ) -> list[tuple[str, str, str]]:
        """Read exact ownership tuples without decoding specs or checkpoints."""
        cleaned_url = node_url.strip().rstrip("/")
        with self._read() as conn:
            return [
                tuple(row)
                for row in conn.execute(
                    """SELECT DISTINCT node_id, job_id, node_url FROM sandboxes
                       WHERE node_id = %s OR job_id = %s OR node_url IN (%s, %s)
                       ORDER BY node_id, job_id, node_url""",
                    (
                        node_id.strip(),
                        job_id.strip(),
                        cleaned_url,
                        cleaned_url + "/" if cleaned_url else "",
                    ),
                )
            ]

    def sandbox_routes_matching_node_identity(
        self, *, node_id: str, job_id: str, node_url: str,
    ) -> list[_routing.SandboxRoute]:
        """One node's routes for placement accounting, sharing the unchanged-row memo."""
        cleaned_url = node_url.strip().rstrip("/")
        rows = self.sandbox_route_rows_readonly(
            node_identity=(
                node_id.strip(),
                job_id.strip(),
                cleaned_url,
                f"{cleaned_url}/" if cleaned_url else "",
            )
        )
        return self._memoized_routes(rows, replace_all=False)

    def _lock_creates(self, conn, sandbox_ids: list[str]) -> dict[str, _routing.SandboxRoute]:
        # Lock missing IDs too. All creates acquire keys and rows in the same
        # order, in two round trips regardless of the number of members.
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(key,0)) FROM unnest(%s::text[]) AS key",
            ([self.schema + "/create/" + sid for sid in sorted(sandbox_ids)],),
        )
        return self._lock_sandbox_rows(conn, sandbox_ids)

    def _lock_sandbox_rows(self, conn, sandbox_ids: list[str]) -> dict[str, _routing.SandboxRoute]:
        rows = conn.execute(
            f'{SANDBOXES_TABLE.select_sql} WHERE sandbox_id = ANY(%s) ORDER BY sandbox_id COLLATE "C" FOR UPDATE',
            (sandbox_ids,),
        )
        return {row["sandbox_id"]: _routing._sandbox_route_from_row(row) for row in rows}

    def sandbox_routes_by_id_readonly(
        self, sandbox_ids: list[str]
    ) -> dict[str, _routing.SandboxRoute]:
        with self._read() as conn:
            rows = conn.execute(
                f"{SANDBOXES_TABLE.select_sql} WHERE sandbox_id = ANY(%s)",
                (list(sandbox_ids),),
            ).fetchall()
        return {row["sandbox_id"]: _routing._sandbox_route_from_row(row) for row in rows}

    @transactional
    def upsert_program_request_transition_with_change(
        self,
        route: _routing.SandboxRoute,
        *,
        request_id: str,
        rollout_id: str,
        state: str,
        transition_at: str | None = None,
        accepted_at: str | None = None,
        parked_at: str | None = None,
        response_ready_at: str | None = None,
        wake_started_at: str | None = None,
        last_error: str = "",
        clear_error: bool = False,
    ) -> tuple[_routing.ProgramRequestState, bool]:
        request_id, rollout_id = validate_program_transition_args(
            request_id=request_id, rollout_id=rollout_id, state=state
        )
        transition_at = transition_at or _routing.utc_now().isoformat()
        with self._transaction() as conn:
            snapshot = conn.execute(
                """SELECT s.generation AS current_generation, p.*
                FROM sandboxes s LEFT JOIN program_requests p ON p.request_id = %s
                WHERE s.sandbox_id = %s""",
                (request_id, route.sandbox_id),
            ).fetchone()
            if snapshot is None or snapshot["current_generation"] != route.generation:
                raise _routing.SandboxRouteConflictError(
                    "program transition does not own the current sandbox generation"
                )
            existing = (
                _routing._program_request_from_row(snapshot)
                if snapshot["request_id"] is not None
                else None
            )
            outcome = project_program_request_transition(
                existing,
                route,
                request_id=request_id,
                rollout_id=rollout_id,
                state=state,
                transition_at=transition_at,
                accepted_at=accepted_at,
                parked_at=parked_at,
                response_ready_at=response_ready_at,
                wake_started_at=wake_started_at,
                last_error=last_error,
                clear_error=clear_error,
                state_cls=_routing.ProgramRequestState,
                conflict_error_cls=_routing.SandboxRouteConflictError,
            )
            if not outcome.changed:
                return existing, False
            projected = replace(outcome.state, resources=route.resources)
            PROGRAM_REQUESTS_TABLE.upsert(conn, projected)
            # Live admission reads only nonterminal program membership in the
            # cold-detach predicate. Fence the current owner only when active
            # membership flips.
            was_active = existing is not None and existing.state != "terminal"
            is_active = projected.state != "terminal"
            if was_active != is_active:
                owner = self._get_sandbox_unlocked(conn, route.sandbox_id)
                self._fence_route(conn, owner)
            return outcome.state, True

    def program_request_readonly(self, request_id: str) -> _routing.ProgramRequestState | None:
        with self._read() as conn:
            return PROGRAM_REQUESTS_TABLE.get(conn, request_id)

    def program_requests_readonly(
        self,
        *,
        include_terminal: bool = False,
        limit: int = 100_000,
    ) -> list[_routing.ProgramRequestState]:
        # Name the open states: `state != 'terminal'` cannot use the state
        # index and scanned a week of terminal history on every snapshot.
        open_states = ", ".join(
            f"'{state}'" for state in PROGRAM_REQUEST_STATES if state != "terminal"
        )
        clauses = "" if include_terminal else f"WHERE state IN ({open_states})"
        bounded_limit = max(1, min(1_000_000, int(limit)))
        with self._read() as conn:
            return [
                _routing._program_request_from_row(row)
                for row in conn.execute(
                    f"{PROGRAM_REQUESTS_TABLE.select_sql} {clauses} ORDER BY updated_at DESC, request_id LIMIT %s",
                    (bounded_limit,),
                )
            ]

    @transactional
    def set_sandbox_state_if_current(
        self,
        route: _routing.SandboxRoute,
        *,
        expected_states: Iterable[str],
        state: str,
        node_epoch: str | None = None,
        activity_epoch: int | None = None,
        storage_schema: str | None = None,
        snapshot_manifest_digest: str | None = None,
        snapshot_repository: str | None = None,
        snapshot_tag: str | None = None,
        storage_snapshot: dict[str, Any] | None = None,
    ) -> _routing.SandboxRoute | None:
        """Change only the state of the exact routed sandbox incarnation."""
        proof = validate_sandbox_state_transition_args(
            expected_states=expected_states,
            state=state,
            node_epoch=node_epoch,
            activity_epoch=activity_epoch,
        )
        with self._transaction() as conn:
            current = self._get_sandbox_unlocked(conn, route.sandbox_id)
            stored = plan_sandbox_state_transition(
                current,
                route,
                proof,
                same_incarnation=_routing._same_sandbox_route_incarnation,
                updated_at=_routing.utc_now().isoformat(),
                storage_schema=storage_schema,
                snapshot_manifest_digest=snapshot_manifest_digest,
                snapshot_repository=snapshot_repository,
                snapshot_tag=snapshot_tag,
                storage_snapshot=storage_snapshot,
            )
            if stored is None:
                return None
            self._write_sandbox_lifecycle(conn, stored)
        return stored

    @transactional
    def confirm_sandbox_wake(
        self,
        route: _routing.SandboxRoute,
        *,
        node_epoch: str,
        activity_epoch: int,
        program_transition: dict[str, Any] | None = None,
    ):
        """Confirm ownership and its program outcome in one FULL commit."""
        program = (None, False)
        with self._transaction():
            updated = self.set_sandbox_state_if_current(
                route,
                expected_states={"parked", "waking", "running"},
                state="running",
                node_epoch=node_epoch,
                activity_epoch=activity_epoch,
                storage_schema=route.storage_schema,
                snapshot_manifest_digest="",
                snapshot_repository="",
                snapshot_tag="",
                storage_snapshot={},
            )
            if updated is not None and program_transition is not None:
                program = self.upsert_program_request_transition_with_change(
                    updated, **program_transition,
                )
        return updated, program

    @transactional
    def reserve_sandbox_wake(
        self, route: _routing.SandboxRoute, *, pending_id: str
    ) -> _routing.SandboxRoute | None:
        """Atomically reserve an exact owner and remove its wake demand."""
        return self.reserve_sandbox_wakes([(route, pending_id)])[route.sandbox_id]

    @transactional
    def reserve_sandbox_wakes(
        self, requests: list[tuple[_routing.SandboxRoute, str]],
    ) -> dict[str, _routing.SandboxRoute | None]:
        """Commit a placement batch once, rechecking every owner in one transaction."""
        result: dict[str, _routing.SandboxRoute | None] = {}
        if not requests:
            return result
        with self._transaction() as conn:
            self._capacity_fence(
                conn, *((r.node_id, r.job_id, r.node_url) for r, _ in requests)
            )
            for route, pending_id in requests:
                current = self._get_sandbox_unlocked(conn, route.sandbox_id)
                if (
                    current is None
                    or current.state.lower() != "parked"
                    or not _routing._same_sandbox_route_incarnation(current, route)
                    or current.worker_state != route.worker_state
                    or current.delete_operation_id
                ):
                    result[route.sandbox_id] = None
                    continue
                stored = replace(
                    current,
                    state="waking",
                    route_epoch=current.route_epoch + 1,
                    updated_at=_routing.utc_now().isoformat(),
                )
                conn.execute(
                    "UPDATE sandboxes SET state = %s, route_epoch = %s, updated_at = %s WHERE sandbox_id = %s",
                    (stored.state, stored.route_epoch, stored.updated_at, stored.sandbox_id),
                )
                conn.execute("DELETE FROM pending WHERE sandbox_id = %s", (pending_id,))
                result[route.sandbox_id] = stored
        return result

    @transactional
    def begin_sandbox_detach(
        self,
        route: _routing.SandboxRoute,
        *,
        require_cold: bool = False,
    ) -> _routing.SandboxRoute | None:
        """Fence a portable park before removing its worker-local incarnation."""
        with self._transaction() as conn:
            current = self._get_sandbox_unlocked(conn, route.sandbox_id)
            if current is None or not _routing._same_sandbox_route_incarnation(current, route):
                return None
            if require_cold:
                if _routing.cold_offload_fence(current) != _routing.cold_offload_fence(route):
                    return None
                if current.worker_state == "attached" and conn.execute(
                    "SELECT 1 FROM pending WHERE sandbox_id = %s LIMIT 1",
                    (_routing.wake_pending_demand_id(current.sandbox_id),),
                ).fetchone() is not None:
                    return None
                if current.worker_state == "attached" and conn.execute(
                    "SELECT 1 FROM program_requests WHERE sandbox_id = %s "
                    "AND sandbox_generation = %s AND state != 'terminal' LIMIT 1",
                    (current.sandbox_id, current.generation),
                ).fetchone() is not None:
                    return None
            if current.worker_state in {"detaching", "detached"}:
                return current
            if (
                current.worker_state != "attached"
                or not _routing.is_portable_parked_route(current)
                or bool(current.delete_operation_id)
            ):
                return None
            stored = replace(
                current,
                worker_state="detaching",
                route_epoch=current.route_epoch + 1,
                updated_at=_routing.utc_now().isoformat(),
            )
            self._write_sandbox(conn, stored)
        return stored

    @transactional
    def complete_sandbox_detach(
        self, route: _routing.SandboxRoute,
    ) -> _routing.SandboxRoute | None:
        """Commit that a published park no longer occupies its last worker."""
        with self._transaction() as conn:
            current = self._get_sandbox_unlocked(conn, route.sandbox_id)
            if current is None or not _routing._same_sandbox_route_incarnation(current, route):
                return None
            if current.worker_state == "detached":
                return current
            if (
                current.worker_state != "detaching"
                or not _routing.is_portable_parked_route(current)
                or bool(current.delete_operation_id)
            ):
                return None
            stored = self._detach_owner_lost_route_unlocked(
                conn, current, updated_at=_routing.utc_now().isoformat(),
            )
        return stored

    @transactional
    def confirm_sandbox_observation(
        self, route: _routing.SandboxRoute, *, allow_node_epoch_adoption: bool = True
    ) -> _routing.SandboxRoute | None:
        """Apply a worker receipt only to the still-owned, non-deleting route."""
        with self._transaction() as conn:
            current = self._get_sandbox_unlocked(conn, route.sandbox_id)
            return self._confirm_observation(conn, current, route, allow_node_epoch_adoption)

    def _confirm_observation(
        self, conn: Any, current: _routing.SandboxRoute | None,
        route: _routing.SandboxRoute, allow_node_epoch_adoption: bool = True,
    ) -> _routing.SandboxRoute | None:
        if (
            current is None
            or current.delete_operation_id
            or not _routing._same_sandbox_route_incarnation(current, route)
        ):
            return None
        return self._upsert_sandbox(conn, current, route, allow_node_epoch_adoption)

    @transactional
    def upsert_sandbox(
        self,
        route: _routing.SandboxRoute,
        *,
        allow_node_epoch_adoption: bool = True,
    ) -> _routing.SandboxRoute:
        with self._transaction() as conn:
            existing = self._get_sandbox_unlocked(conn, route.sandbox_id)
            return self._upsert_sandbox(conn, existing, route, allow_node_epoch_adoption)

    def _upsert_sandbox(
        self, conn: Any, existing: _routing.SandboxRoute | None,
        route: _routing.SandboxRoute, allow_node_epoch_adoption: bool,
    ) -> _routing.SandboxRoute:
        now = _routing.utc_now().isoformat()
        if existing is not None and not _routing.route_update_is_current(
            existing,
            route,
            allow_node_epoch_adoption=allow_node_epoch_adoption,
        ):
            return existing
        activity_epoch = route.activity_epoch
        if existing is not None and route.node_epoch == existing.node_epoch:
            activity_epoch = max(activity_epoch, existing.activity_epoch)
        route_epoch = max(1, route.route_epoch)
        if existing is not None and route.generation == existing.generation:
            route_epoch = max(route_epoch, existing.route_epoch)
        stored = replace(
            route,
            activity_epoch=max(0, activity_epoch),
            route_epoch=route_epoch,
            created_at=(
                route.created_at
                or (existing.created_at if existing is not None else now)
            ),
            updated_at=now,
        )
        self._write_sandbox_change(conn, existing, stored)
        conn.execute(
            "DELETE FROM pending WHERE sandbox_id = %s", (route.sandbox_id,)
        )
        return stored

    @transactional
    def prepare_sandbox_delete(self, sandbox_id: str) -> _routing.SandboxRoute | None:
        """Persist and reuse one delete operation for the current generation."""
        with self._transaction() as conn:
            existing = self._get_sandbox_unlocked(conn, sandbox_id)
            if existing is None:
                return None
            if existing.delete_operation_id:
                stored = existing
            else:
                stored = replace(
                    existing,
                    delete_operation_id=f"delete-{uuid4().hex}",
                    route_epoch=existing.route_epoch + 1,
                    updated_at=_routing.utc_now().isoformat(),
                )
                self._write_sandbox(conn, stored)
            self._terminalize_program_requests_unlocked(
                conn,
                sandbox_id,
                generation=stored.generation,
                last_error="sandbox deletion requested",
            )
        return stored

    @transactional
    def claim_detached_sandbox(
        self,
        route: _routing.SandboxRoute,
        *,
        destination_node_id: str,
        destination_job_id: str,
        destination_node_url: str,
        storage_schema: str = "",
        storage_snapshot: dict[str, Any] | None = None,
        wake_destination: bool = False,
    ) -> _routing.SandboxRoute | None:
        """Atomically claim a detached portable parked sandbox onto a destination worker."""
        dest_node_id = destination_node_id.strip()
        dest_job_id = destination_job_id.strip()
        dest_node_url = destination_node_url.strip().rstrip("/")
        if not dest_node_id or not dest_job_id or not dest_node_url:
            raise ValueError("destination node identity is required")
        with self._transaction() as conn:
            current = self._get_sandbox_unlocked(conn, route.sandbox_id)
            if (
                current is None
                or current.generation != route.generation
                or current.create_operation_id != route.create_operation_id
                or current.spec_hash != route.spec_hash
                or current.worker_state != "detached"
                or bool(current.delete_operation_id)
                or not _routing.is_portable_parked_route(current)
            ):
                return None
            schema = storage_schema or current.storage_schema
            snapshot = (
                dict(storage_snapshot)
                if storage_snapshot is not None
                else dict(current.storage_snapshot)
            )
            manifest_digest = current.snapshot_manifest_digest
            repository = current.snapshot_repository
            tag = current.snapshot_tag
            if snapshot:
                from ..storage_native_migration import (
                    SPLIT_MIGRATION_SCHEMA,
                    StorageNativeMigration,
                )

                if schema == SPLIT_MIGRATION_SCHEMA:
                    try:
                        descriptor = StorageNativeMigration.from_dict(snapshot)
                    except ValueError:
                        return None
                    if descriptor.schema != schema:
                        return None
                    publication = descriptor.reference.to_dict()
                else:
                    publication = snapshot.get("publication")
                if not isinstance(publication, dict):
                    return None
                manifest_digest = str(publication.get("manifest_digest") or "")
                repository = str(publication.get("repository") or "")
                tag = str(publication.get("tag") or "")
                if not manifest_digest or not repository or not tag:
                    return None
            now = _routing.utc_now().isoformat()
            claimed = replace(
                current,
                node_id=dest_node_id,
                job_id=dest_job_id,
                node_url=dest_node_url,
                state="waking" if wake_destination else "parked",
                node_epoch="",
                activity_epoch=0,
                route_epoch=current.route_epoch + 1,
                worker_state="attached",
                storage_schema=schema,
                snapshot_manifest_digest=manifest_digest,
                snapshot_repository=repository,
                snapshot_tag=tag,
                storage_snapshot=snapshot,
                updated_at=now,
            )
            self._write_sandbox(conn, claimed)
            conn.execute(
                "DELETE FROM pending WHERE sandbox_id = %s",
                (_routing.wake_pending_demand_id(claimed.sandbox_id),),
            )
        return claimed

    @transactional
    def delete_sandbox_if_current(
        self,
        sandbox_id: str,
        *,
        generation: int,
        create_operation_id: str = "",
        delete_operation_id: str = "",
    ) -> _routing.SandboxRoute | None:
        """Delete only the exact route incarnation observed by the caller."""
        with self._transaction() as conn:
            command = self._command_row(conn) if self._command.get() is not None else None
            existing = self._get_sandbox_unlocked(conn, sandbox_id)
            if existing is None or existing.generation != generation:
                return None
            if create_operation_id and existing.create_operation_id != create_operation_id:
                return None
            if delete_operation_id and existing.delete_operation_id != delete_operation_id:
                return None
            self._delete_sandbox_unlocked(conn, existing)
            self._release_create_command(conn, command, sandbox_id)
        return existing

    def _release_create_command(self, conn, command, sandbox_id: str) -> None:
        if command is not None and command["kind"] != "group":
            if command["kind"] != "create" or command["sandbox_id"] != sandbox_id:
                raise _routing.PlacementCommandRejected(
                    "placement command cannot release this route"
                )
            # Canonical create releases a provisional route only after a
            # proven rejection/absence so this command may re-place it.
            conn.execute(
                "UPDATE gateway_commands SET generation=NULL WHERE command_id=%s",
                (command["command_id"],),
            )

    @transactional
    def reconcile_sandboxes_for_node(
        self,
        node_url: str,
        observations: Iterable[SandboxInventoryEntry],
        *,
        node_id: str,
        job_id: str,
        reported_sandbox_ids: Iterable[str],
        observed_at: str,
        node_epoch: str = "",
        activity_epoch: int = 0,
        inventory_complete: bool = True,
    ) -> tuple[list[_routing.SandboxRoute], list[_routing.SandboxRoute]]:
        """Reconcile inventory and return removed routes and stale snapshots."""
        node_url = node_url.strip()
        node_id = node_id.strip()
        job_id = job_id.strip()
        if not node_url or not node_id or not job_id:
            raise ValueError("sandbox inventory requires exact node identity")
        observed = tuple(observations)
        reported_ids = {
            sandbox_id
            for raw_sandbox_id in reported_sandbox_ids
            if (sandbox_id := str(raw_sandbox_id).strip())
        }
        reported_ids.update(item.sandbox_id for item in observed)
        observed_at_dt = parse_iso_datetime(observed_at)
        removed_routes: list[_routing.SandboxRoute] = []
        with self._transaction() as conn:
            existing_by_id = {
                route.sandbox_id: route
                for row in conn.execute(
                    "SELECT * FROM sandboxes WHERE sandbox_id = ANY(%s)",
                    ([item.sandbox_id for item in observed],),
                )
                if (route := _routing._sandbox_route_from_row(row)) is not None
            }
            updates = plan_observed_route_updates(
                existing_by_id,
                observed,
                node_id=node_id,
                job_id=job_id,
                node_url=node_url,
                observed_at=observed_at,
                node_epoch=node_epoch,
                activity_epoch=activity_epoch,
                route_with_inventory_snapshot=_routing.route_with_inventory_snapshot,
                route_update_is_current=_routing.route_update_is_current,
            )
            for candidate in updates.writes:
                self._write_sandbox(conn, candidate)
            if updates.storage_dependencies:
                dep_rows = [
                    [
                        dep.sandbox_id,
                        dep.generation,
                        _routing._object_json({"publication": dep.publication}) if dep.publication else "{}",
                    ]
                    for dep in updates.storage_dependencies
                ]
                if updates.unique_observations:
                    self._write_storage_dependencies(conn, dep_rows)
                else:
                    for row in dep_rows:
                        self._write_storage_dependencies(conn, [row])
            if updates.accepted_ids:
                conn.execute(
                    "DELETE FROM pending WHERE sandbox_id = ANY(%s)",
                    (sorted(updates.accepted_ids),),
                )
            current_routes = self._sandbox_routes_for_node_url_unlocked(
                conn, node_url, excluded_ids=reported_ids,
            )
            absences = classify_absent_node_routes(
                current_routes,
                reported_ids=reported_ids,
                inventory_complete=inventory_complete,
                node_epoch=node_epoch,
                activity_epoch=activity_epoch,
                observed_at_dt=observed_at_dt,
                owner_loss_disposition=_routing.sandbox_owner_loss_disposition,
                recover_detached_value=_routing.SandboxOwnerLossDisposition.RECOVER_DETACHED,
            )
            for route in absences.detach:
                self._detach_owner_lost_route_unlocked(conn, route, updated_at=observed_at)
            for route in absences.delete:
                if self._delete_sandbox_unlocked(conn, route):
                    removed_routes.append(route)
            if updates.touched_ids:
                conn.execute(
                    "UPDATE sandboxes SET activity_epoch = %s, updated_at = %s WHERE sandbox_id = ANY(%s)",
                    (max(0, activity_epoch), observed_at, sorted(updates.touched_ids)),
                )
            # Advance worker revision last so an overlapping placement waits
            # only for this commit instead of the full reconcile body.
            self._capacity_fence(conn, (node_id, job_id, node_url))
        return removed_routes, list(updates.stale_snapshot_routes)

    @transactional
    def delete_sandbox(self, sandbox_id: str) -> None:
        with self._transaction() as conn:
            self._delete_sandbox_unlocked(conn, sandbox_id)

    @transactional
    def retire_node_epochs(
        self,
        job_id: str,
        retired_node_epochs: Iterable[str],
        *,
        node_epoch: str,
        activity_epoch: int,
        inventory: Iterable[SandboxInventoryEntry] | None,
        observed_at: str,
    ) -> _routing.NodeEpochRetirement:
        """Settle every route of ``job_id`` that a retired boot owned; idempotent."""
        retired = {str(epoch) for epoch in retired_node_epochs} - {"", node_epoch}
        if not job_id or not node_epoch or not retired:
            return _routing.NodeEpochRetirement((), ())
        lost: list[_routing.SandboxRoute] = []
        with self._transaction() as conn:
            routes = [
                _routing._sandbox_route_from_row(row)
                for row in conn.execute(
                    "SELECT * FROM sandboxes WHERE job_id = %s ORDER BY sandbox_id",
                    (job_id,),
                ).fetchall()
            ]
            plan = plan_node_epoch_retirement(
                routes,
                retired,
                node_epoch=node_epoch,
                activity_epoch=activity_epoch,
                inventory=inventory,
                observed_at=observed_at,
                owner_loss_disposition=_routing.sandbox_owner_loss_disposition,
                terminal_delete_value=_routing.SandboxOwnerLossDisposition.TERMINAL_DELETE,
                recover_detached_value=_routing.SandboxOwnerLossDisposition.RECOVER_DETACHED,
            )
            for route in plan.readopted_routes:
                self._write_sandbox(conn, route)
            for route in plan.detach_routes:
                self._detach_owner_lost_route_unlocked(conn, route, updated_at=observed_at)
            for route in plan.lost_routes:
                if self._delete_sandbox_unlocked(
                    conn,
                    route,
                    terminal_error="node_lost",
                    loss_reason=_routing.REBOOTED_LOSS_REASON,
                ):
                    lost.append(route)
        return _routing.NodeEpochRetirement(tuple(lost), plan.pending_deletes)

    def reboot_lost_incarnations(
        self, job_id: str, incarnations: Iterable[tuple[str, int]],
    ) -> set[tuple[str, int]]:
        """The (sandbox_id, generation) pairs a reboot of ``job_id`` lost."""
        wanted = set(incarnations)
        if not job_id or not wanted:
            return set()
        with self._read() as conn:
            rows = conn.execute(
                "SELECT sandbox_id, generation FROM sandbox_losses "
                "WHERE job_id = %s AND reason = %s AND sandbox_id = ANY(%s)",
                (job_id, _routing.REBOOTED_LOSS_REASON, sorted({item[0] for item in wanted})),
            ).fetchall()
        return wanted & {(str(row[0]), int(row[1])) for row in rows}

    def _retire_lost_routes_unlocked(
        self, conn: Any, routes: Iterable[_routing.SandboxRoute], *, terminal_error: str,
    ) -> list[_routing.SandboxRoute]:
        removed: list[_routing.SandboxRoute] = []
        preserved: list[_routing.SandboxRoute] = []
        for route in routes:
            if (
                _routing.sandbox_owner_loss_disposition(route)
                is _routing.SandboxOwnerLossDisposition.RECOVER_DETACHED
            ):
                preserved.append(route)
            else:
                removed.append(route)
        detached_at = _routing.utc_now().isoformat()
        for route in preserved:
            self._detach_owner_lost_route_unlocked(conn, route, updated_at=detached_at)
        for route in removed:
            self._delete_sandbox_unlocked(conn, route, terminal_error=terminal_error)
        return removed

    @transactional
    def delete_sandboxes_for_jobs_with_error(
        self,
        job_ids: Iterable[str],
        *,
        terminal_error: str = "",
    ) -> list[_routing.SandboxRoute]:
        """Forget non-portable sandboxes owned by terminated VM jobs."""
        target_ids = tuple(sorted({str(job_id) for job_id in job_ids if str(job_id)}))
        if not target_ids:
            return []
        with self._transaction() as conn:
            routes = [
                route
                for job_id in target_ids
                for row in conn.execute(
                    "SELECT * FROM sandboxes WHERE job_id = %s ORDER BY sandbox_id",
                    (job_id,),
                ).fetchall()
                if (route := _routing._sandbox_route_from_row(row)) is not None
            ]
            return self._retire_lost_routes_unlocked(conn, routes, terminal_error=terminal_error)

    @transactional
    def delete_stale_sandboxes(
        self,
        *,
        active_job_ids: Iterable[str],
        active_node_ids: Iterable[str] = (),
        older_than: datetime,
    ) -> list[_routing.SandboxRoute]:
        keep_jobs = {str(job_id) for job_id in active_job_ids if str(job_id)}
        keep_nodes = {str(node_id) for node_id in active_node_ids if str(node_id)}
        with self._transaction() as conn:
            stale: list[_routing.SandboxRoute] = []
            for route in self._select_all_sandboxes_unlocked(conn):
                if route.job_id in keep_jobs or route.node_id in keep_nodes:
                    continue
                reference = parse_iso_datetime(route.updated_at) or parse_iso_datetime(route.created_at)
                if reference is not None and reference <= older_than:
                    stale.append(route)
            # The owner job is gone from the provider: clients see 410 node_lost, never 404.
            return self._retire_lost_routes_unlocked(conn, stale, terminal_error="node_lost")

    def _detach_owner_lost_route_unlocked(
        self, conn: Any, route: _routing.SandboxRoute, *, updated_at: str,
    ) -> _routing.SandboxRoute:
        detached = replace(
            route,
            worker_state="detached",
            node_epoch="",
            activity_epoch=0,
            route_epoch=route.route_epoch + 1,
            updated_at=updated_at,
        )
        self._write_sandbox(conn, detached)
        return detached

    def _delete_sandbox_unlocked(
        self,
        conn: Any,
        route: _routing.SandboxRoute | str,
        *,
        terminal_error: str = "",
        loss_reason: str = "",
    ) -> bool:
        existing = route if isinstance(route, _routing.SandboxRoute) else self._get_sandbox_unlocked(conn, route)
        if existing is not None:
            self._fence_route(conn, existing)
        sandbox_id = route.sandbox_id if isinstance(route, _routing.SandboxRoute) else route
        if isinstance(route, _routing.SandboxRoute):
            removed = conn.execute(
                """
                DELETE FROM sandboxes
                WHERE sandbox_id = %s AND generation = %s
                  AND create_operation_id = %s AND spec_hash = %s
                """,
                (
                    sandbox_id,
                    route.generation,
                    route.create_operation_id,
                    route.spec_hash,
                ),
            ).rowcount
            if not removed:
                return False
        else:
            removed = conn.execute(
                "DELETE FROM sandboxes WHERE sandbox_id = %s", (sandbox_id,)
            ).rowcount
        if removed and terminal_error and isinstance(route, _routing.SandboxRoute):
            conn.execute(
                """
                INSERT INTO sandbox_losses VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT(sandbox_id) DO UPDATE SET
                    generation = excluded.generation, job_id = excluded.job_id,
                    reason = excluded.reason, lost_at = excluded.lost_at
                WHERE excluded.generation >= sandbox_losses.generation
                """,
                (
                    sandbox_id,
                    route.generation,
                    route.job_id,
                    loss_reason or terminal_error,
                    _routing.utc_now().isoformat(),
                ),
            )
        conn.execute("DELETE FROM sandbox_storage_dependencies WHERE sandbox_id = %s", (sandbox_id,))
        conn.execute("DELETE FROM pending WHERE sandbox_id = %s", (sandbox_id,))
        conn.execute("DELETE FROM managed_processes WHERE sandbox_id = %s", (sandbox_id,))
        self._terminalize_program_requests_unlocked(
            conn,
            sandbox_id,
            generation=route.generation if isinstance(route, _routing.SandboxRoute) else None,
            last_error=terminal_error,
        )
        return bool(removed)

    @staticmethod
    def _terminalize_program_requests_unlocked(
        conn: Any,
        sandbox_id: str,
        *,
        generation: int | None = None,
        last_error: str = "",
    ) -> int:
        generation_clause = ""
        parameters: list[object] = [
            _routing.utc_now().isoformat(),
            last_error,
            last_error,
            sandbox_id,
        ]
        if generation is not None:
            generation_clause = " AND sandbox_generation = %s"
            parameters.append(generation)
        return conn.execute(
            f"""
            UPDATE program_requests
            SET state = 'terminal', updated_at = %s,
                last_error = CASE WHEN %s != '' THEN %s ELSE last_error END
            WHERE sandbox_id = %s AND state != 'terminal'
            {generation_clause}
            """,
            parameters,
        ).rowcount

    def _select_all_sandboxes_unlocked(self, conn: Any) -> list[_routing.SandboxRoute]:
        return SANDBOXES_TABLE.select_all(conn)

    def _sandbox_routes_for_node_url_unlocked(
        self,
        conn: Any,
        node_url: str,
        *,
        excluded_ids: Iterable[str] = (),
    ) -> list[_routing.SandboxRoute]:
        return [
            route
            for row in conn.execute(
                f"{SANDBOXES_TABLE.select_sql} WHERE node_url = %s AND NOT (sandbox_id = ANY(%s)) ORDER BY sandbox_id",
                (node_url, sorted(excluded_ids)),
            )
            if (route := _routing._sandbox_route_from_row(row)) is not None
        ]

    def _get_sandbox_unlocked(
        self, conn: Any, sandbox_id: str
    ) -> _routing.SandboxRoute | None:
        return SANDBOXES_TABLE.get(conn, sandbox_id)

    def _write_sandbox_lifecycle(self, conn, route: _routing.SandboxRoute) -> None:
        previous = self._get_sandbox_unlocked(conn, route.sandbox_id)
        if not self._same_capacity_projection(previous, route):
            self._fence_route(conn, route)
        conn.execute(
            """UPDATE sandboxes SET state=%s, node_epoch=%s, activity_epoch=%s, route_epoch=%s,
                   storage_schema=%s, snapshot_manifest_digest=%s, snapshot_repository=%s,
                   snapshot_tag=%s, storage_snapshot_json=%s, updated_at=%s
               WHERE sandbox_id=%s""",
            (
                route.state,
                route.node_epoch,
                route.activity_epoch,
                max(1, route.route_epoch),
                route.storage_schema,
                route.snapshot_manifest_digest,
                route.snapshot_repository,
                route.snapshot_tag,
                _routing._object_json(route.storage_snapshot),
                route.updated_at,
                route.sandbox_id,
            ),
        )
        self._upsert_storage_dependency(conn, route)

    def _upsert_storage_dependency(self, conn: Any, route: _routing.SandboxRoute) -> None:
        if route.storage_snapshot:
            conn.execute(
                """INSERT INTO sandbox_storage_dependencies VALUES (%s, %s, %s)
                ON CONFLICT(sandbox_id) DO UPDATE SET generation=excluded.generation,
                    storage_snapshot_json=excluded.storage_snapshot_json""",
                (route.sandbox_id, route.generation, _routing._object_json(route.storage_snapshot)),
            )

    def _write_storage_dependencies(self, conn: Any, dependencies) -> None:
        conn.execute(
            """INSERT INTO sandbox_storage_dependencies
            SELECT value->>0,(value->>1)::bigint,value->>2
            FROM jsonb_array_elements(%s::jsonb)
            ON CONFLICT(sandbox_id) DO UPDATE SET generation=excluded.generation,
                storage_snapshot_json=excluded.storage_snapshot_json
            WHERE excluded.storage_snapshot_json!='{}' """,
            (json.dumps(dependencies),),
        )

    def _write_sandbox(self, conn: Any, route: _routing.SandboxRoute) -> None:
        self._write_sandbox_change(conn, self._get_sandbox_unlocked(conn, route.sandbox_id), route)

    def _write_sandbox_change(
        self, conn: Any, previous: _routing.SandboxRoute | None, route: _routing.SandboxRoute,
    ) -> None:
        identities = [(route.node_id, route.job_id, route.node_url)]
        if previous is not None:
            identities.append((previous.node_id, previous.job_id, previous.node_url))
        if not self._same_capacity_projection(previous, route):
            self._capacity_fence(conn, *identities)
        SANDBOXES_TABLE.upsert(conn, route)
        self._upsert_storage_dependency(conn, route)
        # Assignment already advanced the high-water mark and cleared older
        # storage dependencies. Receipts for that generation do neither.
        if previous is not None and previous.generation == route.generation:
            return
        conn.execute(
            "DELETE FROM sandbox_storage_dependencies WHERE sandbox_id = %s AND generation != %s",
            (route.sandbox_id, route.generation),
        )
        conn.execute(
            """INSERT INTO sandbox_generation_hwm (sandbox_id, generation) VALUES (%s, %s)
            ON CONFLICT(sandbox_id) DO UPDATE SET generation =
                GREATEST(sandbox_generation_hwm.generation, excluded.generation)""",
            (route.sandbox_id, route.generation),
        )
