"""Create intents, batch sandbox groups, and create command queries for RoutingStore."""

from __future__ import annotations

from dataclasses import replace
import json
from uuid import uuid4

from .. import routing as _routing
from .routing_demand import DEMAND_TABLES
from .routing_tx import transactional


class RoutingGroupsMixin:
    """Create-intent allocation, retargeting, confirmation, and sandbox group lifecycle."""

    @transactional
    def cancel_create_commands(self, sandbox_id: str) -> int:
        with self._transaction() as conn:
            rows = conn.execute(
                """UPDATE gateway_commands SET state='done',claim_token=NULL,claim_until=NULL,
                result_status=410,result_headers=%s::jsonb,result_body=%s,completed_at=clock_timestamp()
                WHERE sandbox_id=%s AND kind='create' AND state!='done' RETURNING command_id""",
                (
                    json.dumps({"Content-Type": "application/json"}),
                    b'{"error":"sandbox creation was cancelled by deletion","error_code":"sandbox_create_cancelled","retryable":false}',
                    sandbox_id,
                ),
            ).fetchall()
            if rows:
                conn.execute(
                    "DELETE FROM pending WHERE sandbox_id=%s AND operation_id=ANY(%s) AND failure_reason='queued_create'",
                    (sandbox_id, [str(row["command_id"]) for row in rows]),
                )
            return len(rows)

    def open_create_commands_readonly(self, limit: int = 1000) -> list[dict]:
        """Queued and running creates, oldest first."""
        with self._read() as conn:
            return [
                dict(row)
                for row in conn.execute(
                    """SELECT sandbox_id, state, attempts, created_at, deadline, next_attempt_at
                    FROM gateway_commands WHERE kind='create' AND state!='done'
                    ORDER BY created_at LIMIT %s""",
                    (max(1, int(limit)),),
                )
            ]

    @transactional
    def allocate_sandbox_create_with_pending(
        self,
        allocation: _routing.SandboxRouteAllocation,
        *,
        spec_hash: str,
        create_operation_id: str | None = None,
    ) -> tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None]:
        """Allocate a route, bind any active placement command, and return consumed demand."""
        operation_id = (
            f"create-{uuid4().hex}"
            if create_operation_id is None
            else create_operation_id.strip()
        )
        if not operation_id or not spec_hash.strip():
            raise ValueError("create operation id and spec hash are required")
        with self._transaction() as conn:
            command = self._command_row(conn)
            result = self._allocate_create_unlocked(conn, allocation, spec_hash, operation_id)
            self._bind_command(conn, command, result[0])
            return result

    def _allocate_create_unlocked(
        self,
        conn,
        allocation: _routing.SandboxRouteAllocation,
        spec_hash: str,
        operation_id: str,
    ) -> tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None]:
        now = _routing.utc_now().isoformat()
        pending = DEMAND_TABLES["pending"].get(conn, allocation.sandbox_id)
        existing = self._get_sandbox_unlocked(conn, allocation.sandbox_id)
        if existing is not None:
            if (existing.spec_hash and existing.spec_hash != spec_hash) or (
                existing.spec
                and allocation.spec
                and existing.spec != allocation.spec
            ):
                raise _routing.SandboxRouteConflictError(
                    f"sandbox route already exists with a different spec: "
                    f"{allocation.sandbox_id}"
                )
            return existing, pending
        row = conn.execute(
            "SELECT generation FROM sandbox_generation_hwm WHERE sandbox_id = %s",
            (allocation.sandbox_id,),
        ).fetchone()
        high_water = int(row["generation"]) if row is not None else 0
        stored = _routing.SandboxRoute(
            sandbox_id=allocation.sandbox_id,
            node_id=allocation.node_id,
            job_id=allocation.job_id,
            node_url=allocation.node_url,
            resources=allocation.resources,
            spec=dict(allocation.spec),
            state="creating",
            generation=high_water + 1,
            create_operation_id=operation_id,
            spec_hash=spec_hash.strip(),
            node_epoch=allocation.node_epoch,
            activity_epoch=max(0, allocation.activity_epoch),
            created_at=now,
            updated_at=now,
        )
        self._write_sandbox(conn, stored)
        conn.execute(
            "DELETE FROM pending WHERE sandbox_id = %s",
            (allocation.sandbox_id,),
        )
        self._claim_prepared_capacity_unlocked(conn, stored)
        return stored, pending

    # C4.3 power-of-k creates (docs/architecture.md): READ COMMITTED with
    # explicit row locks makes each read-check-write atomic without fleet-wide
    # SSI conflicts; writes still fence worker revisions for wake snapshots.
    @transactional("READ COMMITTED")
    def reserve_create_intent(
        self,
        allocation: _routing.SandboxRouteAllocation,
        *,
        spec_hash: str,
        create_operation_id: str,
    ) -> tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None]:
        """The route intent, or the route another create already holds."""
        with self._transaction() as conn:
            self._lock_create(conn, allocation.sandbox_id)
            # A claim rewrites prepared counts it read.
            conn.execute("SELECT 1 FROM prepared_capacity ORDER BY prepare_id FOR UPDATE")
            return self.allocate_sandbox_create_with_pending(
                allocation, spec_hash=spec_hash, create_operation_id=create_operation_id,
            )

    @transactional("READ COMMITTED")
    def retarget_create_intent(
        self,
        route: _routing.SandboxRoute,
        allocation: _routing.SandboxRouteAllocation,
        *,
        create_operation_id: str,
    ) -> _routing.SandboxRoute | None:
        """Move a create its worker definitively rejected to ``allocation``'s worker."""
        with self._transaction() as conn:
            self._lock_create(conn, route.sandbox_id)
            command = self._command_row(conn)
            moved = self._retarget_create_unlocked(conn, route, allocation, create_operation_id)
            if moved is not None:
                self._bind_command(conn, command, moved)
            return moved

    def _retarget_create_unlocked(
        self,
        conn,
        route: _routing.SandboxRoute,
        allocation: _routing.SandboxRouteAllocation,
        operation_id: str,
    ) -> _routing.SandboxRoute | None:
        current = self._get_sandbox_unlocked(conn, route.sandbox_id)
        if (
            current is None
            or current.delete_operation_id
            or current.state.lower() not in {"creating", "unknown"}
            or not _routing._same_sandbox_route_incarnation(current, route)
        ):
            return None
        row = conn.execute(
            "SELECT generation FROM sandbox_generation_hwm WHERE sandbox_id = %s",
            (route.sandbox_id,),
        ).fetchone()
        now = _routing.utc_now().isoformat()
        stored = replace(
            current,
            node_id=allocation.node_id,
            job_id=allocation.job_id,
            node_url=allocation.node_url,
            node_epoch=allocation.node_epoch,
            activity_epoch=max(0, allocation.activity_epoch),
            generation=max(current.generation, int(row["generation"]) if row else 0) + 1,
            create_operation_id=operation_id,
            created_at=now,
            updated_at=now,
        )
        self._write_sandbox(conn, stored)
        return stored

    @transactional("READ COMMITTED")
    def confirm_create(self, route: _routing.SandboxRoute) -> _routing.SandboxRoute | None:
        """A worker's create receipt, applied only to the exact incarnation."""
        with self._transaction() as conn:
            conn.execute(
                "SELECT 1 FROM sandboxes WHERE sandbox_id=%s FOR UPDATE", (route.sandbox_id,)
            )
            return self.confirm_sandbox_observation(route)

    # C3.2 group create: one transaction per worker for a group's members. A
    # deleted group refuses new intents, and members the group confirmed are
    # recorded so that replaying the group never recreates one deleted since.
    def _require_active_group(self, conn, group_id: str) -> None:
        if not group_id:
            return
        row = conn.execute(
            "SELECT state FROM sandbox_groups WHERE group_id = %s FOR SHARE",
            (group_id,),
        ).fetchone()
        if row is None or row["state"] != "active":
            raise _routing.SandboxGroupDeletedError(group_id)

    @transactional("READ COMMITTED")
    def reserve_create_intents(
        self,
        allocations: list[_routing.SandboxRouteAllocation],
        *,
        spec_hashes: list[str],
        operation_ids: list[str],
        group_id: str = "",
    ) -> list[tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None] | None]:
        """Each member's intent, or the route it already has; None on spec conflict."""
        with self._transaction() as conn:
            for sandbox_id in sorted(item.sandbox_id for item in allocations):
                self._lock_create(conn, sandbox_id)
            conn.execute("SELECT 1 FROM prepared_capacity ORDER BY prepare_id FOR UPDATE")
            self._command_row(conn)
            self._require_active_group(conn, group_id)
            reserved: list[tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None] | None] = []
            for allocation, spec_hash, operation_id in zip(allocations, spec_hashes, operation_ids):
                try:
                    reserved.append(self._allocate_create_unlocked(conn, allocation, spec_hash, operation_id))
                except _routing.SandboxRouteConflictError:
                    reserved.append(None)  # Raised before any write for this member.
            return reserved

    @transactional("READ COMMITTED")
    def retarget_create_intents(
        self,
        moves: list[tuple[_routing.SandboxRoute, _routing.SandboxRouteAllocation, str]],
        *,
        group_id: str = "",
    ) -> list[_routing.SandboxRoute | None]:
        with self._transaction() as conn:
            for sandbox_id in sorted(route.sandbox_id for route, _allocation, _operation in moves):
                self._lock_create(conn, sandbox_id)
            self._command_row(conn)
            self._require_active_group(conn, group_id)
            return [self._retarget_create_unlocked(conn, *move) for move in moves]

    @transactional("READ COMMITTED")
    def confirm_creates(
        self,
        routes: list[_routing.SandboxRoute],
        *,
        group_id: str = "",
    ) -> list[_routing.SandboxRoute | None]:
        with self._transaction() as conn:
            for sandbox_id in sorted(route.sandbox_id for route in routes):
                conn.execute("SELECT 1 FROM sandboxes WHERE sandbox_id=%s FOR UPDATE", (sandbox_id,))
            confirmed: list[_routing.SandboxRoute | None] = []
            for route in routes:
                current = self._get_sandbox_unlocked(conn, route.sandbox_id)
                if (
                    current is None
                    or current.delete_operation_id
                    or not _routing._same_sandbox_route_incarnation(current, route)
                ):
                    confirmed.append(None)
                    continue
                confirmed.append(self.upsert_sandbox(route))
                if group_id:
                    conn.execute(
                        """INSERT INTO sandbox_group_members(sandbox_id, group_id, generation)
                        VALUES (%s, %s, %s) ON CONFLICT(sandbox_id) DO UPDATE SET
                        group_id = excluded.group_id, generation = excluded.generation""",
                        (route.sandbox_id, group_id, route.generation),
                    )
            return confirmed

    @transactional("READ COMMITTED")
    def ensure_sandbox_group(self, group: _routing.SandboxGroup) -> _routing.SandboxGroup:
        """Record a group once; every retry gets the stored one."""
        now = _routing.utc_now().isoformat()
        with self._transaction() as conn:
            conn.execute(
                """INSERT INTO sandbox_groups(group_id, request_hash, spec_json, member_count,
                state, created_at, updated_at) VALUES (%s, %s, %s, %s, 'active', %s, %s)
                ON CONFLICT(group_id) DO NOTHING""",
                (
                    group.group_id,
                    group.request_hash,
                    _routing._object_json(group.spec),
                    group.count,
                    now,
                    now,
                ),
            )
            stored = self._sandbox_group_unlocked(conn, group.group_id)
        assert stored is not None
        return stored

    def sandbox_group(self, group_id: str) -> _routing.SandboxGroup | None:
        with self._connect() as conn:
            return self._sandbox_group_unlocked(conn, group_id)

    @transactional("READ COMMITTED")
    def delete_sandbox_group(self, group_id: str) -> _routing.SandboxGroup | None:
        now = _routing.utc_now().isoformat()
        with self._transaction() as conn:
            canceled = conn.execute(
                """UPDATE gateway_commands
                SET state = 'done',
                    claim_token = NULL,
                    claim_until = NULL,
                    result_status = 409,
                    result_headers = '{"Content-Type": "application/json"}'::jsonb,
                    result_body = %s,
                    completed_at = clock_timestamp()
                WHERE kind = 'group' AND sandbox_id = %s AND state = 'queued'
                RETURNING body""",
                (
                    b'{"error":"sandbox group was deleted","error_code":"sandbox_group_deleted","retryable":false}',
                    group_id,
                ),
            ).fetchall()
            running = conn.execute(
                """SELECT body FROM gateway_commands
                WHERE kind = 'group' AND sandbox_id = %s AND state = 'running' LIMIT 1""",
                (group_id,),
            ).fetchone()
            updated = conn.execute(
                "UPDATE sandbox_groups SET state = 'deleted', updated_at = %s WHERE group_id = %s RETURNING group_id",
                (now, group_id),
            ).fetchone()
            if updated is None and (canceled or running is not None):
                # Tombstone an in-flight/queued group that has not reached
                # ensure_sandbox_group yet so a racing placement worker sees
                # state='deleted' and refuses to place orphaned members.
                raw_body = (
                    canceled[0]["body"] if canceled else running["body"]
                )
                member_count = 1
                try:
                    decoded = json.loads(bytes(raw_body))
                    parsed_count = decoded.get("count") if isinstance(decoded, dict) else None
                    if isinstance(parsed_count, int) and not isinstance(parsed_count, bool) and parsed_count >= 1:
                        member_count = parsed_count
                except (TypeError, ValueError):
                    pass
                conn.execute(
                    """INSERT INTO sandbox_groups(
                        group_id, request_hash, spec_json, member_count,
                        state, created_at, updated_at
                    ) VALUES (%s, '', '{}', %s, 'deleted', %s, %s)
                    ON CONFLICT(group_id) DO UPDATE
                    SET state = 'deleted', updated_at = EXCLUDED.updated_at""",
                    (group_id, member_count, now, now),
                )
            return self._sandbox_group_unlocked(conn, group_id)

    def _sandbox_group_unlocked(self, conn, group_id: str) -> _routing.SandboxGroup | None:
        row = conn.execute(
            "SELECT request_hash, spec_json, member_count, state FROM sandbox_groups WHERE group_id = %s",
            (group_id,),
        ).fetchone()
        if row is None:
            return None
        placed = conn.execute(
            "SELECT sandbox_id FROM sandbox_group_members WHERE group_id = %s", (group_id,),
        ).fetchall()
        return _routing.SandboxGroup(
            group_id,
            row["request_hash"],
            _routing._object(json.loads(row["spec_json"])),
            int(row["member_count"]),
            row["state"],
            frozenset(item["sandbox_id"] for item in placed),
        )
