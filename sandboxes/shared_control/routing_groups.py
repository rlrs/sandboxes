"""Create intents, batch sandbox groups, and create command queries for RoutingStore."""

from __future__ import annotations

from dataclasses import replace
import json
from uuid import uuid4

from .. import routing as _routing
from ..models import GpuSpec, ResourceQuantity, SandboxDemand
from .routing_demand import DEMAND_TABLES
from .routing_tx import transactional


def _can_reassign_create(
    current: _routing.SandboxRoute | None, expected: _routing.SandboxRoute,
) -> bool:
    return (
        current is not None
        and not current.delete_operation_id
        and current.state.lower() in {"creating", "unknown"}
        and _routing._same_sandbox_route_incarnation(current, expected)
    )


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

    def reserve_create_intent(
        self, allocation: _routing.SandboxRouteAllocation, *, spec_hash: str, create_operation_id: str,
    ) -> tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None]:
        result, = self.assign_creates([_routing.CreateIntent(allocation, spec_hash, create_operation_id)])
        if result is None:
            raise _routing.SandboxRouteConflictError(
                f"sandbox route already exists with a different spec: {allocation.sandbox_id}"
            )
        return result

    def allocate_sandbox_create_with_pending(
        self, allocation: _routing.SandboxRouteAllocation, *, spec_hash: str, create_operation_id: str | None = None,
    ) -> tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None]:
        return self.reserve_create_intent(
            allocation, spec_hash=spec_hash,
            create_operation_id=f"create-{uuid4().hex}" if create_operation_id is None else create_operation_id.strip(),
        )

    def retarget_create_intent(
        self, route: _routing.SandboxRoute, allocation: _routing.SandboxRouteAllocation, *, create_operation_id: str,
    ) -> _routing.SandboxRoute | None:
        result, = self.assign_creates([_routing.CreateIntent(allocation, route.spec_hash, create_operation_id, route)])
        return result[0] if result else None

    @transactional("READ COMMITTED")
    def assign_creates(
        self, intents: list[_routing.CreateIntent], *, group_id: str = "",
    ) -> list[tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None] | None]:
        """Reserve new and move rejected creates in one worker transaction.

        An existing same-spec route wins a race. A spec conflict or a move
        that lost ownership returns None without affecting the other members.
        """
        with self._transaction() as conn:
            ids = [item.allocation.sandbox_id for item in intents]
            if len(set(ids)) != len(ids):
                raise ValueError("duplicate create intent")
            current = self._lock_creates(conn, ids)
            if any(item.previous is None for item in intents):
                conn.execute("SELECT 1 FROM prepared_capacity ORDER BY prepare_id FOR UPDATE")
            command = self._command_row(conn)
            self._require_active_group(conn, group_id)
            results = []
            for item in intents:
                result = self._assign_create(conn, item, current.get(item.allocation.sandbox_id))
                if result is not None:
                    self._bind_command(conn, command, result[0])
                results.append(result)
            return results

    def _assign_create(
        self, conn, intent: _routing.CreateIntent, current: _routing.SandboxRoute | None,
    ) -> tuple[_routing.SandboxRoute, _routing.PendingSandboxDemand | None] | None:
        allocation = intent.allocation
        sid = allocation.sandbox_id
        if not intent.operation_id.strip() or not intent.spec_hash.strip():
            raise ValueError("create operation id and spec hash are required")
        pending = None
        if intent.previous is not None:
            if not _can_reassign_create(current, intent.previous) or current.spec_hash != intent.spec_hash:
                return None
        else:
            pending = DEMAND_TABLES["pending"].get(conn, sid)
            if current is not None:
                if ((current.spec_hash and current.spec_hash != intent.spec_hash)
                        or (current.spec and current.spec != allocation.spec)):
                    return None
                return current, pending

        row = conn.execute(
            "SELECT generation FROM sandbox_generation_hwm WHERE sandbox_id = %s", (sid,),
        ).fetchone()
        now = _routing.utc_now().isoformat()
        assignment = dict(
            node_id=allocation.node_id, job_id=allocation.job_id, node_url=allocation.node_url,
            node_epoch=allocation.node_epoch, activity_epoch=max(0, allocation.activity_epoch),
            generation=max(current.generation if current else 0, int(row["generation"]) if row else 0) + 1,
            create_operation_id=intent.operation_id, created_at=now, updated_at=now,
        )
        stored = replace(current, **assignment) if current else _routing.SandboxRoute(
            sandbox_id=sid, resources=allocation.resources, spec=dict(allocation.spec),
            state="creating", spec_hash=intent.spec_hash.strip(), **assignment,
        )
        self._write_sandbox_change(conn, current, stored)
        if current is None:
            conn.execute("DELETE FROM pending WHERE sandbox_id = %s", (sid,))
            self._claim_prepared_capacity_unlocked(conn, stored)
        return stored, pending

    def confirm_create(self, route: _routing.SandboxRoute) -> _routing.SandboxRoute | None:
        return self.confirm_creates([route])[0]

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
    def release_create_intents(
        self, group_id: str, members: dict[str, _routing.SandboxRoute | None],
        resources: ResourceQuantity, *, failure_reason: str | None, resource_class: str, gpu: GpuSpec | None,
    ) -> tuple[dict[str, _routing.SandboxRoute | None], SandboxDemand | None]:
        """Release unconfirmed intents and optionally replace them with demand.

        A terminal worker refusal (failure_reason=None) creates no demand.

        Return removed routes for lease cleanup and aggregate demand for single requests.
        A concurrent placement or deletion must not be undone by this attempt.
        """
        with self._transaction() as conn:
            ids = sorted(members)
            current = self._lock_creates(conn, ids)
            command = self._command_row(conn)
            # Terminal refusals add no demand. Mixed batches must still process
            # successful receipts when a group delete races their POSTs.
            if failure_reason is not None:
                self._require_active_group(conn, group_id)
            placed = {row["sandbox_id"] for row in conn.execute(
                "SELECT sandbox_id FROM sandbox_group_members WHERE group_id = %s", (group_id,),
            )} if group_id else set()
            deferred = {}
            for sandbox_id in ids:
                previous, route = members[sandbox_id], current.get(sandbox_id)
                if sandbox_id in placed:
                    continue
                if previous is not None:
                    if not _can_reassign_create(route, previous):
                        continue
                    self._delete_sandbox_unlocked(conn, route)
                    self._release_create_command(conn, command, sandbox_id)
                elif route is not None:
                    continue
                deferred[sandbox_id] = route
            if failure_reason is None:
                return deferred, None
            if deferred:
                self._upsert_create_demand(
                    conn, deferred, resources, failure_reason=failure_reason, resource_class=resource_class, gpu=gpu,
                )
            # The demand projection skips expired rows. Leave physical pruning to load().
            return deferred, None if group_id else self._sandbox_demand_unlocked(conn, _routing.utc_now())

    @transactional("READ COMMITTED")
    def confirm_creates(
        self, routes: list[_routing.SandboxRoute], *, group_id: str = "",
    ) -> list[_routing.SandboxRoute | None]:
        """Lock in the same order as assignment, then apply exact-incarnation receipts."""
        with self._transaction() as conn:
            current = self._lock_sandbox_rows(conn, [route.sandbox_id for route in routes])
            confirmed = [self._confirm_observation(conn, current.get(route.sandbox_id), route) for route in routes]
            if group_id:
                with conn.cursor() as cursor:
                    cursor.executemany(
                        """INSERT INTO sandbox_group_members(sandbox_id, group_id, generation)
                        VALUES (%s, %s, %s) ON CONFLICT(sandbox_id) DO UPDATE SET
                        group_id = excluded.group_id, generation = excluded.generation""",
                        ((route.sandbox_id, group_id, route.generation) for route in confirmed if route),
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
            group = self._sandbox_group_unlocked(conn, group_id)
            if group is not None:
                # The tombstone and cleanup commit together. Routed members go
                # through the ordinary generation-fenced sandbox delete.
                conn.execute(
                    """DELETE FROM pending p WHERE p.sandbox_id = ANY(%s)
                    AND NOT EXISTS (SELECT 1 FROM sandboxes s WHERE s.sandbox_id = p.sandbox_id)""",
                    (group.member_ids(),),
                )
            return group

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
