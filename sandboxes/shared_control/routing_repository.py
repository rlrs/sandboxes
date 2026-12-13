"""PostgreSQL persistence for the routing domain operations in routing.py.

All routing domains live here: lifecycle, migrations, generations,
program observations, demand and snapshot liveness. The domain methods are
RoutingStore's; this boundary supplies serializable transactions, connection
pooling, schema migration and bulk queries, never a process lock.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from functools import wraps
from importlib.resources import files
import json
import os
from pathlib import Path
import random
import re
from threading import Lock
import time

import psycopg
from psycopg import sql
from psycopg.errors import DeadlockDetected, SerializationFailure
from psycopg_pool import ConnectionPool

from .database import process_pool_share
from ..routing import ROUTING_DESCRIPTOR_FORMAT, PlacementCommandRejected, RoutingStore, RoutingUnavailable
from ..models import utc_now
from uuid import UUID, uuid4
from ..telemetry import Telemetry


class _Row(dict):
    """Named domain rows, also allowing the count/projection queries' offsets."""

    def __getitem__(self, key):
        if isinstance(key, int):
            return tuple(self.values())[key]
        return super().__getitem__(key)

    def __iter__(self):
        return iter(self.values())


@contextmanager
def _begun(conn, statement):
    """Open a transaction in one round trip; commit on success, else roll back.

    psycopg's transaction() followed by SET TRANSACTION costs two round trips
    before the first query, on every routed request.
    """
    conn.execute(statement)
    try:
        yield
    except BaseException:
        conn.rollback()
        raise
    conn.commit()


def _row_factory(cursor):
    names = [column.name for column in cursor.description] if cursor.description else []
    return lambda values: _Row(zip(names, values))


def _transactional(method, isolation=None):
    @wraps(method)
    def call(self, *args, **kwargs):
        if self._current.get() is not None:
            return method(self, *args, **kwargs)
        # A transaction retry must not reuse an exhausted inventory iterator.
        args = tuple(tuple(x) if isinstance(x, Iterator) else x for x in args)
        kwargs = {
            k: tuple(v) if isinstance(v, Iterator) else v for k, v in kwargs.items()
        }
        deadline = time.monotonic() + self.timeout
        delay = 0.001
        while True:
            try:
                with self._transaction(isolation):
                    return method(self, *args, **kwargs)
            except (SerializationFailure, DeadlockDetected):
                self.serialization_retries += 1
                # These SQLSTATEs prove rollback. Connection/COMMIT failures do
                # not, and must propagate without replaying a mutation.
                if time.monotonic() >= deadline:
                    raise RoutingUnavailable(
                        "routing transaction could not acquire a stable snapshot"
                    ) from None
                time.sleep(random.uniform(0, delay))
                delay = min(delay * 2, 0.05)
            except psycopg.Error as exc:
                # Preserve the current domain's availability exception contract.
                # Never expose DSNs or driver diagnostics to API clients.
                raise RoutingUnavailable(
                    "PostgreSQL routing operation failed"
                ) from exc

    return call


_AUTHORITY_RECHECK_SECONDS = 1.0


class PostgresRoutingStore(RoutingStore):
    def __init__(
        self,
        path: Path,
        *,
        dsn: str,
        schema: str,
        timeout_seconds=30,
        max_connections=None,
    ):
        if max_connections is None:
            max_connections = process_pool_share(16)
        if (
            not re.fullmatch(r"ucloud_routing(?:_[a-z0-9_]+)?", schema)
            or len(schema) > 63
        ):
            raise ValueError("invalid PostgreSQL routing schema")
        self.path = Path(path)
        self.schema = schema
        self.timeout = timeout_seconds
        self.serialization_retries = 0
        self.telemetry = Telemetry.disabled("routing-authority")
        self._pid = os.getpid()
        self._authority_identity = None
        self._authority_checked_at = float("-inf")
        self._current = ContextVar("routing_connection", default=None)
        self._placement_snapshot = ContextVar("placement_snapshot", default=False)
        self._placement_worker = ContextVar("placement_worker", default=None)
        self._worker_turns = {}
        self._worker_turns_guard = Lock()
        self._capacity_touched = ContextVar("capacity_touched", default=None)
        self._command = ContextVar("placement_command", default=None)
        self.pool = ConnectionPool(
            dsn,
            min_size=1,
            max_size=max_connections,
            timeout=timeout_seconds,
            kwargs={"autocommit": True, "row_factory": _row_factory},
            configure=self._configure,
            open=True,
        )
        self.pool.wait(timeout=timeout_seconds)

    def _configure(self, conn):
        conn.execute(
            sql.SQL("SET search_path TO {}, pg_catalog").format(
                sql.Identifier(self.schema)
            )
        )
        conn.execute("SET synchronous_commit=on")
        conn.execute(
            "SELECT set_config('statement_timeout',%s,false)",
            (str(int(self.timeout * 1000)),),
        )
        # A transaction abandoned between statements must not keep holding
        # row locks and old snapshots that every placement then waits behind.
        conn.execute(
            "SELECT set_config('idle_in_transaction_session_timeout',%s,false)",
            (str(int(max(60, 2 * self.timeout) * 1000)),),
        )

    def close(self):
        self.pool.close()

    def bind_authority(self):
        info = self.path.stat()
        self._authority_identity = (info.st_dev, info.st_ino)
        self._authority_checked_at = time.monotonic()

    def validate_authority(self):
        if os.getpid() != self._pid:
            raise RoutingUnavailable("reopen PostgreSQL routing store after fork")
        if self._authority_identity is not None:
            # A replaced descriptor means an operator cutover, which requires
            # stopped services. Re-stat at most once a second: a stat before
            # every routed query was ~7% of the gateway's CPU under load.
            now = time.monotonic()
            if now - self._authority_checked_at < _AUTHORITY_RECHECK_SECONDS:
                return
            info = self.path.stat()
            if (info.st_dev, info.st_ino) != self._authority_identity:
                raise RoutingUnavailable(
                    "routing authority descriptor was replaced; restart required"
                )
            self._authority_checked_at = now

    @_transactional
    def _placement_attempt(self, operation, outcomes):
        try:
            return True, operation()
        except outcomes as outcome:
            # A deferred admission may have recorded autoscaler demand. Commit
            # that domain result before returning it to the caller; exceptions
            # indicating broken invariants or database failures still roll back.
            return False, outcome

    def run_placement(self, operation, *, outcomes=(), worker_id=None):
        # Worker revision writes turn capacity predicates into exact write/write
        # conflicts. Snapshot isolation avoids SSI's fleet-wide index-page false
        # conflicts without admitting against mixed snapshots. Non-placement
        # domain operations retain SERIALIZABLE until separately qualified.
        token = self._placement_snapshot.set(True)
        worker_token = self._placement_worker.set(worker_id)
        try:
            succeeded, result = self._placement_attempt(operation, outcomes)
            if not succeeded:
                raise result
            return result
        finally:
            self._placement_snapshot.reset(token)
            self._placement_worker.reset(worker_token)

    def _capacity_fence(self, conn, *identities):
        touched = self._capacity_touched.get()
        if touched is None:
            raise RuntimeError("capacity mutation outside routing transaction")
        keys = set()
        for node_id, job_id, node_url in identities:
            keys.update(
                prefix + value
                for prefix, value in (
                    ("node:", node_id),
                    ("job:", job_id),
                    ("url:", node_url.rstrip("/")),
                )
                if value
            )
        for key in sorted(keys - touched):
            conn.execute(
                """INSERT INTO worker_capacity_revisions(identity,revision) VALUES (%s,1)
                ON CONFLICT(identity) DO UPDATE SET revision=worker_capacity_revisions.revision+1""",
                (key,),
            )
            touched.add(key)

    def _fence_route(self, conn, route):
        self._capacity_fence(conn, (route.node_id, route.job_id, route.node_url))

    @staticmethod
    def _same_capacity_projection(previous, route):
        if previous is None:
            return False
        # Running receipts refresh one row's inventory proof. No aggregate
        # admission or cold-detach predicate consumes that activity epoch.
        # Parked proofs still fence because cold offload observes their epoch.
        activity_epoch = (
            route.activity_epoch
            if previous.state == route.state == "running"
            else previous.activity_epoch
        )
        return (
            replace(
                previous, updated_at=route.updated_at, activity_epoch=activity_epoch
            )
            == route
        )

    def _write_sandbox(self, conn, route):
        previous = self._get_sandbox_unlocked(conn, route.sandbox_id)
        identities = [(route.node_id, route.job_id, route.node_url)]
        if previous is not None:
            identities.append((previous.node_id, previous.job_id, previous.node_url))
        if not self._same_capacity_projection(previous, route):
            self._capacity_fence(conn, *identities)
        return super()._write_sandbox(conn, route)

    def _write_sandbox_lifecycle(self, conn, route):
        previous = self._get_sandbox_unlocked(conn, route.sandbox_id)
        # Persist freshness without serializing an unchanged running owner with
        # all other sandboxes. New domain fields remain fenced by default.
        if not self._same_capacity_projection(previous, route):
            self._fence_route(conn, route)
        return super()._write_sandbox_lifecycle(conn, route)

    def reserve_sandbox_wakes(self, requests):
        with self._transaction() as conn:
            self._capacity_fence(
                conn, *((r.node_id, r.job_id, r.node_url) for r, _ in requests)
            )
            return super().reserve_sandbox_wakes(requests)

    def reconcile_sandboxes_for_node(
        self, node_url, observations, *, node_id, job_id, **kwargs
    ):
        with self._transaction() as conn:
            result = super().reconcile_sandboxes_for_node(
                node_url, observations, node_id=node_id, job_id=job_id, **kwargs
            )
            # An accepted inventory changes admission inputs, so it still
            # advances the worker revision. Do it last: an overlapping
            # placement conflicts either way (first updater wins), but it now
            # waits only for this commit instead of the whole reconcile body.
            self._capacity_fence(conn, (node_id, job_id, node_url))
            return result

    def _delete_sandbox_unlocked(self, conn, route, **kwargs):
        existing = (
            route
            if hasattr(route, "job_id")
            else self._get_sandbox_unlocked(conn, route)
        )
        if existing is not None:
            self._fence_route(conn, existing)
        return super()._delete_sandbox_unlocked(conn, route, **kwargs)

    def upsert_program_request_transition_with_change(self, route, **kwargs):
        with self._transaction() as conn:
            previous = self.program_request_readonly(kwargs["request_id"].strip())
            kwargs["_connection"] = conn
            current, changed = super().upsert_program_request_transition_with_change(
                route, **kwargs
            )
            # Live admission reads only nonterminal program membership, in the
            # cold-detach predicate. Wake shadow plans are observational. State
            # progress, timestamps and retries within that membership cannot
            # invalidate another sandbox's capacity decision on this worker.
            was_active = previous is not None and previous.state != "terminal"
            is_active = current.state != "terminal"
            if was_active != is_active:
                # A program receipt may name the source owner after migration;
                # the generation check is canonical, so fence its current owner.
                owner = self._get_sandbox_unlocked(conn, route.sandbox_id)
                self._fence_route(conn, owner)
            return current, changed

    @contextmanager
    def command_execution(self, command_id, claim_token, path, body):
        try:
            identity = (UUID(command_id), UUID(claim_token))
        except (ValueError, TypeError, AttributeError):
            raise PlacementCommandRejected("invalid placement claim") from None
        token = self._command.set(identity)
        try:
            self._check_command_request(path, body)
            yield
        finally:
            self._command.reset(token)

    def _command_row(self, conn):
        identity = self._command.get()
        if identity is None:
            return None
        row = conn.execute(
            """SELECT * FROM gateway_commands WHERE command_id=%s
            AND claim_token=%s AND state='running' AND claim_until>clock_timestamp()
            FOR UPDATE""",
            identity,
        ).fetchone()
        if row is None:
            raise PlacementCommandRejected("placement claim expired or was replaced")
        route = self._get_sandbox_unlocked(conn, row["sandbox_id"])
        if row["generation"] is not None:
            if route is None or route.generation != row["generation"]:
                raise PlacementCommandRejected(
                    "placement command incarnation no longer exists"
                )
        elif row["deadline"] <= utc_now():
            raise PlacementCommandRejected(
                "placement command expired before allocation"
            )
        return row

    @_transactional
    def _check_command_request(self, path, body):
        with self._transaction() as conn:
            row = self._command_row(conn)
            if row["path"] != path or bytes(row["body"]) != body:
                raise PlacementCommandRejected(
                    "placement request differs from durable command"
                )
            route = self._get_sandbox_unlocked(conn, row["sandbox_id"])
            if (
                row["kind"] == "create"
                and route is not None
                and row["generation"] is None
            ):
                conn.execute(
                    "UPDATE gateway_commands SET generation=%s WHERE command_id=%s",
                    (route.generation, row["command_id"]),
                )

    def delete_sandbox_if_current(self, sandbox_id, **kwargs):
        with self._transaction() as conn:
            command = (
                self._command_row(conn) if self._command.get() is not None else None
            )
            removed = super().delete_sandbox_if_current(sandbox_id, **kwargs)
            if removed is not None and command is not None and command["kind"] != "group":
                if command["kind"] != "create" or command["sandbox_id"] != sandbox_id:
                    raise PlacementCommandRejected(
                        "placement command cannot release this route"
                    )
                # Canonical create releases a provisional route only after a
                # proven rejection/absence. This command may then re-place it;
                # an external DELETE has no command context and cannot grant
                # that permission. Release and permission commit together.
                conn.execute(
                    "UPDATE gateway_commands SET generation=NULL WHERE command_id=%s",
                    (command["command_id"],),
                )
            return removed

    @_transactional
    def cancel_create_commands(self, sandbox_id):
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

    def open_create_commands_readonly(self, limit=1000):
        """Queued and running creates, oldest first."""
        with self._read() as conn:
            return [dict(row) for row in conn.execute(
                """SELECT sandbox_id, state, attempts, created_at, deadline, next_attempt_at
                FROM gateway_commands WHERE kind='create' AND state!='done'
                ORDER BY created_at LIMIT %s""", (max(1, int(limit)),))]

    def allocate_sandbox_create_with_pending(self, allocation, **kwargs):
        with self._transaction() as conn:
            command = self._command_row(conn)
            result = super().allocate_sandbox_create_with_pending(allocation, **kwargs)
            self._bind_command(conn, command, result[0])
            return result

    def _bind_command(self, conn, command, route):
        # A group command binds no generation: sandbox_groups fences its replay.
        if command is None or command["kind"] == "group":
            return
        if command["kind"] != "create" or command["sandbox_id"] != route.sandbox_id:
            raise PlacementCommandRejected("placement command allocation differs")
        conn.execute(
            "UPDATE gateway_commands SET generation=%s WHERE command_id=%s",
            (route.generation, command["command_id"]),
        )

    # C4.3 creates run under READ COMMITTED: row locks, not a snapshot, make
    # each read-check-write atomic, so no fleet-wide write can abort them. The
    # writes still fence worker revisions, so wake snapshots see these routes.
    def _lock_create(self, conn, sandbox_id):
        # These creates of one sandbox queue on the key (a first create has no
        # row to lock); its route row then orders every other writer, and each
        # later statement reads the newest commit.
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
            (self.schema + "/create/" + sandbox_id,),
        )
        conn.execute("SELECT 1 FROM sandboxes WHERE sandbox_id=%s FOR UPDATE", (sandbox_id,))

    def reserve_create_intent(self, allocation, **kwargs):
        with self._transaction() as conn:
            self._lock_create(conn, allocation.sandbox_id)
            # A claim rewrites prepared counts it read.
            conn.execute("SELECT 1 FROM prepared_capacity ORDER BY prepare_id FOR UPDATE")
            return super().reserve_create_intent(allocation, **kwargs)

    def retarget_create_intent(self, route, allocation, **kwargs):
        with self._transaction() as conn:
            self._lock_create(conn, route.sandbox_id)
            command = self._command_row(conn)
            moved = super().retarget_create_intent(route, allocation, **kwargs)
            if moved is not None:
                self._bind_command(conn, command, moved)
            return moved

    def confirm_create(self, route):
        with self._transaction() as conn:
            conn.execute(
                "SELECT 1 FROM sandboxes WHERE sandbox_id=%s FOR UPDATE", (route.sandbox_id,)
            )
            return super().confirm_create(route)

    # A group's intents hold the group row FOR SHARE (_require_active_group),
    # so a group delete (which updates it) either precedes them and refuses
    # them, or waits and then sees their routes. Members lock in id order: no
    # deadlock between two transactions of one group.
    def reserve_create_intents(self, allocations, **kwargs):
        with self._transaction() as conn:
            for sandbox_id in sorted(item.sandbox_id for item in allocations):
                self._lock_create(conn, sandbox_id)
            conn.execute("SELECT 1 FROM prepared_capacity ORDER BY prepare_id FOR UPDATE")
            self._command_row(conn)
            return super().reserve_create_intents(allocations, **kwargs)

    def retarget_create_intents(self, moves, **kwargs):
        with self._transaction() as conn:
            for sandbox_id in sorted(route.sandbox_id for route, _allocation, _operation in moves):
                self._lock_create(conn, sandbox_id)
            self._command_row(conn)
            return super().retarget_create_intents(moves, **kwargs)

    def confirm_creates(self, routes, **kwargs):
        with self._transaction() as conn:
            for sandbox_id in sorted(route.sandbox_id for route in routes):
                conn.execute("SELECT 1 FROM sandboxes WHERE sandbox_id=%s FOR UPDATE", (sandbox_id,))
            return super().confirm_creates(routes, **kwargs)

    def migrate(self):
        """Explicit offline initialization; constructing the store never runs DDL."""
        with self.pool.connection() as conn, conn.transaction():
            conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (self.schema,)
            )
            conn.execute(
                sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                    sql.Identifier(self.schema)
                )
            )
            if (
                conn.execute(
                    "SELECT to_regclass(%s)", (self.schema + ".routing_schema_version",)
                ).fetchone()[0]
                is None
            ):
                conn.execute(
                    files(__package__).joinpath("routing_schema.sql").read_text()
                )
            else:
                conn.execute(
                    "ALTER TABLE sandboxes ADD COLUMN IF NOT EXISTS "
                    "route_epoch BIGINT NOT NULL DEFAULT 1 CHECK (route_epoch >= 1)"
                )
                conn.execute(
                    "ALTER TABLE pending ADD COLUMN IF NOT EXISTS "
                    "resource_class TEXT NOT NULL DEFAULT 'shared'"
                )
                conn.execute(
                    "ALTER TABLE pending ADD COLUMN IF NOT EXISTS "
                    "gpu_json TEXT NOT NULL DEFAULT ''"
                )
            conn.execute(
                files(__package__).joinpath("control_state_schema.sql").read_text()
            )
            _import_legacy_gateway_sqlite(conn, self.path.parent)
        self.check_schema()

    def check_schema(self):
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT version FROM routing_schema_version WHERE singleton"
            ).fetchone()
            if row is None or row["version"] != 1:
                raise ValueError("unsupported PostgreSQL routing schema")

    def _fetchone_readonly(self, query, parameters=()):
        current = self._current.get()
        if current is not None:
            # Placement must keep its exact snapshot and uncommitted writes.
            return current.execute(query, parameters).fetchone()
        self.validate_authority()
        try:
            # One SQL statement has one coherent snapshot under autocommit;
            # do not pay BEGIN/SET/COMMIT for each exact-owner lookup.
            with self.pool.connection() as conn:
                return conn.execute(query, parameters).fetchone()
        except psycopg.Error as exc:
            raise RoutingUnavailable("PostgreSQL routing read failed") from exc

    @contextmanager
    def _read(self):
        current = self._current.get()
        if current is not None:
            yield current
            return
        self.validate_authority()
        try:
            # One statement under autocommit has one coherent snapshot.
            with self.pool.connection() as conn:
                yield conn
        except psycopg.Error as exc:
            raise RoutingUnavailable("PostgreSQL routing read failed") from exc

    @contextmanager
    def read_connection(self):
        """Autocommit pooled connection for sibling tables in this schema."""
        with self._read() as conn:
            yield conn

    @contextmanager
    def advisory_transaction(self, lock_name: str):
        """Serialized READ COMMITTED transaction fenced by a schema-scoped advisory lock."""
        self.validate_authority()
        key = f"{self.schema}/{lock_name}"
        try:
            with self.pool.connection() as conn, _begun(
                conn, "BEGIN ISOLATION LEVEL READ COMMITTED"
            ):
                conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,))
                yield conn
                self.validate_authority()
        except psycopg.Error as exc:
            raise RoutingUnavailable("PostgreSQL control-state transaction failed") from exc

    @contextmanager
    def _connect(self):
        current = self._current.get()
        if current is not None:
            yield current
            return
        self.validate_authority()
        try:
            with self.pool.connection() as conn, _begun(
                conn, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
            ):
                # One snapshot across every query: GC's completeness check and
                # all other multi-query domain reads rely on it.
                yield conn
        except psycopg.Error as exc:
            raise RoutingUnavailable("PostgreSQL routing read failed") from exc

    @contextmanager
    def _local_worker_turn(self, span):
        """Queue same-worker placements in-process before borrowing a connection.

        A session blocked in pg_advisory_lock still owns its pooled connection.
        Waiting here instead keeps a hot worker's queue from exhausting the pool
        and stalling unrelated routing transactions. The advisory lock remains
        the cross-process turn; revision fences remain the correctness check.
        """
        worker = self._placement_worker.get()
        if worker is None:
            yield
            return
        with self._worker_turns_guard:
            turn = self._worker_turns.get(worker)
            if turn is None:
                turn = self._worker_turns[worker] = [Lock(), 0]
            turn[1] += 1
        started = time.monotonic()
        try:
            with turn[0]:
                span.set_attribute(
                    "routing.worker_local_wait_seconds", time.monotonic() - started
                )
                yield
        finally:
            with self._worker_turns_guard:
                turn[1] -= 1
                if not turn[1]:
                    self._worker_turns.pop(worker, None)

    @contextmanager
    def _worker_turn(self, conn, span):
        worker = self._placement_worker.get()
        if worker is None:
            yield
            return
        # Optional contention suppression, not the correctness fence. Take the
        # turn BEFORE opening the snapshot, and release it before returning the
        # pooled connection. Unrelated workers never share this lock.
        key = self.schema + "/placement/" + worker
        started = time.monotonic()
        try:
            conn.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (key,))
            span.set_attribute(
                "routing.worker_wait_seconds", time.monotonic() - started
            )
            yield
        finally:
            try:
                conn.execute(
                    "SELECT pg_advisory_unlock(hashtextextended(%s,0))", (key,)
                )
            except BaseException:
                conn.close()  # Never return a session carrying a lock to the pool.
                raise

    @contextmanager
    def _transaction(self, isolation=None):
        current = self._current.get()
        if current is not None:
            yield current
            return
        self.validate_authority()
        with self.telemetry.span(
            "routing.transaction", attributes={"routing.backend": "postgres"}
        ) as span, self._local_worker_turn(span):
            started = time.monotonic()
            acquired = body_done = committed = None
            try:
                with self.pool.connection() as conn:
                    acquired = time.monotonic()
                    with self._worker_turn(conn, span), _begun(
                        conn,
                        "BEGIN ISOLATION LEVEL " + (isolation or (
                            "REPEATABLE READ" if self._placement_snapshot.get()
                            else "SERIALIZABLE"
                        )),
                    ):
                        token = self._current.set(conn)
                        capacity_token = self._capacity_touched.set(set())
                        try:
                            yield conn
                            self.validate_authority()
                            body_done = time.monotonic()
                        finally:
                            self._current.reset(token)
                            self._capacity_touched.reset(capacity_token)
                    committed = time.monotonic()
            except (SerializationFailure, DeadlockDetected):
                span.status = "conflict"  # Rolled back; _transactional retries it.
                raise
            finally:
                ended = time.monotonic()
                span.set_attribute(
                    "routing.pool_wait_seconds", (acquired or ended) - started
                )
                span.set_attribute(
                    "routing.transaction_seconds",
                    (body_done or ended) - (acquired or ended),
                )
                span.set_attribute(
                    "routing.commit_seconds",
                    (committed or ended) - body_done if body_done else 0,
                )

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

    def _write_storage_dependencies(self, conn, dependencies):
        conn.execute(
            """INSERT INTO sandbox_storage_dependencies
            SELECT value->>0,(value->>1)::bigint,value->>2
            FROM jsonb_array_elements(%s::jsonb)
            ON CONFLICT(sandbox_id) DO UPDATE SET generation=excluded.generation,
                storage_snapshot_json=excluded.storage_snapshot_json
            WHERE excluded.storage_snapshot_json!='{}' """,
            (json.dumps(dependencies),),
        )


_LEGACY_SQLITE_COPIES = (
    ("registry-usage.sqlite", (
        ("registry_images", "registry_images",
         ("image_ref", "repository", "tag", "last_used_at")),
        ("registry_leases", "registry_leases",
         ("repository", "tag", "owner", "acquired_at", "renewed_at", "expires_at", "digest")),
    )),
    ("image-roots.sqlite3", (
        ("image_roots", "image_roots",
         ("repository", "manifest_digest", "config_digest", "old_root", "new_root", "wave", "state", "build_input", "updated")),
        ("image_tags", "image_tags", ("repository", "tag", "manifest_digest", "recorded")),
        ("image_oci_releases", "image_oci_releases", ("repository", "manifest_digest", "layer_bytes", "released")),
    )),
    ("toolkits.sqlite3", (
        ("toolkits", "toolkits", ("name", "tag", "root", "recorded")),
        ("toolkit_roots", "toolkit_roots", ("name", "root", "recorded")),
        ("toolkit_compositions", "toolkit_compositions", ("image_root", "toolkits", "root", "recorded")),
    )),
    ("image-recipes.sqlite3", (
        ("recipes", "recipes", ("name", "image_id", "retention", "registered", "environment", "source")),
        ("recipe_images", "recipe_images",
         ("image_id", "recipe_sha256", "recipe", "state", "build_id", "error", "attempts", "changed", "oci", "kind", "base")),
        ("name_tasks", "name_tasks", ("environment", "task_id", "name")),
    )),
    ("images.sqlite", (
        ("image_state_v1_images", "gateway_images", ("record_id", "record_json")),
    )),
)


def _import_legacy_gateway_sqlite(conn, state_dir: Path) -> None:
    """Idempotently copy rows from legacy sibling SQLite files during upgrade."""
    import sqlite3

    for filename, copies in _LEGACY_SQLITE_COPIES:
        path = state_dir / filename
        if not path.is_file():
            continue
        try:
            with path.open("rb") as stream:
                if not stream.read(16).startswith(b"SQLite format 3\x00"):
                    continue
        except OSError:
            continue
        db = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=5)
        try:
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
            if filename == "registry-usage.sqlite" and "registry_meta" in tables:
                row = db.execute("SELECT generation FROM registry_meta LIMIT 1").fetchone()
                if row is not None and isinstance(row[0], int) and row[0] > 0:
                    conn.execute(
                        "UPDATE registry_meta SET generation = GREATEST(generation, %s) WHERE singleton",
                        (row[0],),
                    )
            for src_table, dst_table, cols in copies:
                if src_table not in tables:
                    continue
                src_cols = {row[1] for row in db.execute(f"PRAGMA table_info({src_table})")}
                if not set(cols).issubset(src_cols):
                    continue
                col_list = ", ".join(cols)
                rows = db.execute(f"SELECT {col_list} FROM {src_table}").fetchall()
                if rows:
                    placeholders = ", ".join(["%s"] * len(cols))
                    with conn.cursor() as cur:
                        cur.executemany(
                            f"INSERT INTO {dst_table} ({col_list}) VALUES ({placeholders}) ON CONFLICT DO NOTHING",
                            rows,
                        )
            if filename == "image-roots.sqlite3" and "image_roots_journal" in tables:
                existing = conn.execute("SELECT 1 FROM image_roots_journal LIMIT 1").fetchone()
                if existing is None:
                    jcols = ("at", "repository", "manifest_digest", "from_state", "to_state", "new_root", "detail")
                    rows = db.execute(f"SELECT {', '.join(jcols)} FROM image_roots_journal ORDER BY seq").fetchall()
                    if rows:
                        with conn.cursor() as cur:
                            cur.executemany(
                                f"INSERT INTO image_roots_journal ({', '.join(jcols)}) "
                                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                                rows,
                            )
        finally:
            db.close()


def init_routing_authority(path: Path, *, dsn_file: Path, schema: str) -> dict:
    """Create the PostgreSQL routing schema and the descriptor every reader opens.

    Idempotent for the same schema and DSN file. Refuses to replace anything
    else at ``path``: a SQLite routing database, another descriptor or an
    unreadable file. The gateway does not start until this has run.
    """
    path = Path(path).resolve()
    dsn_file = Path(dsn_file).resolve()
    descriptor = {
        "format": ROUTING_DESCRIPTOR_FORMAT,
        "schema": schema,
        "dsn_file": str(dsn_file),
    }
    if path.exists():
        try:
            existing = json.loads(path.read_text())
        except (UnicodeDecodeError, ValueError):
            existing = None
        if existing != descriptor:
            raise ValueError(
                "routing file already holds other state; refusing to replace it"
            )
    store = PostgresRoutingStore(path, dsn=dsn_file.read_text().strip(), schema=schema)
    try:
        store.migrate()
    finally:
        store.close()
    if path.exists():
        return {"routing_schema": schema, "created": False}
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.with_name(path.name + ".init-" + uuid4().hex)
    try:
        staged.write_text(json.dumps(descriptor, sort_keys=True) + "\n")
        os.chmod(staged, 0o600)
        with staged.open("rb") as stream:
            os.fsync(stream.fileno())
        os.replace(staged, path)
    finally:
        staged.unlink(missing_ok=True)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return {"routing_schema": schema, "created": True}


# These methods own complete database-only operations. Nested calls participate
# in the caller's transaction; serialization retries never repeat external I/O.
TRANSACTIONAL_METHODS = (
    "load",
    "upsert_managed_process",
    "upsert_program_request_transition_with_change",
    "set_sandbox_state_if_current",
    "confirm_sandbox_wake",
    "confirm_sandbox_observation",
    "reserve_sandbox_wake",
    "reserve_sandbox_wakes",
    "begin_sandbox_detach",
    "complete_sandbox_detach",
    "upsert_sandbox",
    "allocate_sandbox_create_with_pending",
    "prepare_sandbox_delete",
    "claim_detached_sandbox",
    "delete_sandbox_if_current",
    "reconcile_sandboxes_for_node",
    "delete_sandbox",
    "delete_sandboxes_for_jobs_with_error",
    "retire_node_epochs",
    "delete_stale_sandboxes",
    "upsert_pending",
    "upsert_pending_with_demand",
    "clear_pending",
    "consume_pending_demand",
    "upsert_pending_image_build",
    "clear_pending_image_build",
    "consume_pending_image_builds",
    "upsert_prepared_capacity",
    "delete_prepared_capacity",
    "upsert_prepared_builder",
    "delete_prepared_builder",
    "consume_prepared_builders",
    "pending_sandboxes",
    "prepared_capacity",
    "prepared_builders",
    "prepared_builder_count",
    "pending_image_build_count",
    "pending_demand",
)
for _name in TRANSACTIONAL_METHODS:
    setattr(
        PostgresRoutingStore,
        _name,
        _transactional(getattr(PostgresRoutingStore, _name)),
    )

for _name in ("reserve_create_intent", "retarget_create_intent", "confirm_create",
              "reserve_create_intents", "retarget_create_intents", "confirm_creates",
              "ensure_sandbox_group", "delete_sandbox_group"):
    setattr(PostgresRoutingStore, _name, _transactional(
        getattr(PostgresRoutingStore, _name), isolation="READ COMMITTED"))
