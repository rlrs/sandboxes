"""Shared PostgreSQL work-queue, lease, and LISTEN/NOTIFY primitives.

Used by ``placement_queue``, ``relay``, and ``gpu_jobs`` so each domain defines
its own schema and business transitions while sharing:
- ``wait_cancellable``: cancel-safe bounded await (avoids Python 3.10+ races).
- ``LeaseRenewal`` / ``lease_renewal``: 1/3-lease renewal cadence.
- ``PgNotifier`` / ``PgHintWaiter``: dedicated autocommit LISTEN connection
  with reconnect + 2ms coalesced batch ``pg_notify`` publisher + optional
  self-PID deduplication + keyed ``asyncio.Event`` watchers.
- ``pg_prune_batches``: bounded-batch retention delete helper.
- ``SyncSchemaPool``: schema-scoped sync ``psycopg_pool.ConnectionPool`` with
  per-connection ``search_path`` configuration (lazy ``psycopg`` import).
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterable, Iterator, NamedTuple
import logging
from weakref import WeakValueDictionary

from .model import cancel_until_done

LOGGER = logging.getLogger(__name__)


class LeaseRenewal(NamedTuple):
    interval: float  # seconds between an owner's renewal passes
    extension: float  # seconds each pass moves claim_until past its commit


def lease_renewal(lease_seconds: float) -> LeaseRenewal:
    """Renew every third of a lease so one failed pass keeps 1/3 margin."""
    return LeaseRenewal(interval=lease_seconds / 3, extension=lease_seconds)


async def wait_cancellable(awaitable: Awaitable[Any], timeout: float) -> Any:
    """Bound a wait without losing cancellation when its result becomes ready.

    ``asyncio.wait`` keeps cancellation with the calling task and always retires
    the child future in ``finally``.
    """
    future = asyncio.ensure_future(awaitable)
    try:
        done, _ = await asyncio.wait({future}, timeout=timeout)
        if not done:
            raise asyncio.TimeoutError
        return future.result()
    finally:
        future.cancel()
        await asyncio.gather(future, return_exceptions=True)


class PgNotifier:
    """Shared async PostgreSQL LISTEN/NOTIFY hub with coalesced batch publishing.

    Notifications are best-effort wakeup hints, never authoritative state.
    NOTIFY runs outside the data transaction in 2ms coalesced batches so it
    never serializes concurrent WAL commits on PG's shared notify queue lock.
    """

    def __init__(
        self,
        store: Any,
        *,
        channel: str,
        label: str = "pg",
        on_notification: Callable[[str], None] | None = None,
        on_reconnect: Callable[[], None] | None = None,
        normalize_outbound: Callable[[Iterable[str]], list[str]] | None = None,
        deduplicate_self: bool = False,
        use_statement: bool = True,
        notify_operation: str = "pg_notify",
        coalesce_seconds: float = 0.002,
        reconnect_seconds: float = 0.5,
        on_batch_sent: Callable[[int], None] | None = None,
        on_self_ignored: Callable[[], None] | None = None,
        on_peer_received: Callable[[], None] | None = None,
        connect: Callable[..., Awaitable[Any]] | None = None,
    ) -> None:
        self.store = store
        self.channel = channel[:63]
        self._label = label
        self._on_notification = on_notification
        self._on_reconnect = on_reconnect
        self._normalize_outbound = normalize_outbound
        self._deduplicate_self = deduplicate_self
        self._use_statement = use_statement
        self._notify_operation = notify_operation
        self._coalesce_seconds = coalesce_seconds
        self._reconnect_seconds = reconnect_seconds
        self._on_batch_sent = on_batch_sent
        self._on_self_ignored = on_self_ignored
        self._on_peer_received = on_peer_received
        self._connect = connect
        self._closing = False
        self._send = asyncio.Event()
        self._pending: set[str] = set()
        self._waiters: dict[str, set[asyncio.Event]] = {}
        self._publishers: WeakValueDictionary[int, Any] = WeakValueDictionary()
        self._tasks: tuple[asyncio.Task[Any], ...] = ()

    @property
    def waiter_keys(self) -> tuple[str, ...]:
        return tuple(self._waiters)

    @property
    def running(self) -> bool:
        return any(not task.done() for task in self._tasks)

    def start(self) -> None:
        if not self._tasks:
            self._closing = False
            self._tasks = (
                asyncio.create_task(self._listen()),
                asyncio.create_task(self._notify_loop()),
            )

    async def close(self) -> None:
        self._closing = True
        tasks, self._tasks = self._tasks, ()
        if tasks:
            await cancel_until_done(*tasks)

    def publish(self, *keys: str) -> None:
        if keys:
            self._pending.update(keys)
            self._send.set()

    def signal(self, key: str) -> None:
        for event in tuple(self._waiters.get(key, ())):
            event.set()

    @asynccontextmanager
    async def watch(self, key: str):
        event = asyncio.Event()
        self._waiters.setdefault(key, set()).add(event)
        try:
            yield event
        finally:
            bucket = self._waiters.get(key)
            if bucket is not None:
                bucket.discard(event)
                if not bucket:
                    self._waiters.pop(key, None)

    def _handle_notification(self, notification: Any) -> None:
        if self._deduplicate_self:
            publisher = self._publishers.get(notification.pid)
            if (
                publisher is not None
                and not publisher.closed
                and publisher.info.backend_pid == notification.pid
            ):
                if self._on_self_ignored is not None:
                    self._on_self_ignored()
                return
            if self._on_peer_received is not None:
                self._on_peer_received()
        if self._on_notification is not None:
            self._on_notification(notification.payload)
        else:
            self.signal(notification.payload)

    async def _notify_loop(self) -> None:
        while not self._closing:
            await self._send.wait()
            self._send.clear()
            await asyncio.sleep(self._coalesce_seconds)
            batch = set(self._pending)
            self._pending.difference_update(batch)
            if not batch:
                continue
            keys = (
                self._normalize_outbound(batch)
                if self._normalize_outbound is not None
                else sorted(batch)
            )
            try:
                ctx = (
                    self.store.statement(self._notify_operation)
                    if self._use_statement
                    else self.store.transaction(self._notify_operation)
                )
                async with ctx as conn:
                    if self._deduplicate_self and keys:
                        self._publishers[conn.info.backend_pid] = conn
                    await conn.execute(
                        "SELECT pg_notify(%s,key) FROM unnest(%s::text[]) AS key",
                        (self.channel, keys),
                    )
                if self._on_batch_sent is not None:
                    self._on_batch_sent(len(keys))
            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.warning("%s notification failed; fallback polling continues", self._label)

    async def _listen(self) -> None:
        from psycopg import AsyncConnection, sql

        connect = self._connect or AsyncConnection.connect
        while not self._closing:
            try:
                async with await connect(self.store.pool.conninfo, autocommit=True) as conn:
                    await conn.execute(
                        sql.SQL("LISTEN {}").format(sql.Identifier(self.channel))
                    )
                    if self._on_reconnect is not None:
                        self._on_reconnect()
                    else:
                        for key in tuple(self._waiters):
                            self.signal(key)
                    async for notification in conn.notifies():
                        if self._closing:
                            return
                        self._handle_notification(notification)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.warning("%s notification connection lost; reconnecting", self._label)
                await asyncio.sleep(self._reconnect_seconds)


class PgHintWaiter:
    """Wake-on-set + bounded-fallback wrapper around ``PgNotifier``."""

    def __init__(
        self,
        store: Any,
        *,
        channel: str,
        wake_on: Iterable[str],
        fallback_seconds: float,
        label: str = "pg",
        notify_operation: str = "pg_notify",
        connect: Callable[..., Awaitable[Any]] | None = None,
    ) -> None:
        self.store = store
        self.channel = channel[:63]
        self.wake_on = frozenset(wake_on)
        self.fallback = fallback_seconds
        self._wake = asyncio.Event()
        self._notifier = PgNotifier(
            store,
            channel=self.channel,
            label=label,
            on_notification=self._on_payload,
            on_reconnect=self._wake.set,
            use_statement=True,
            notify_operation=notify_operation,
            connect=connect,
        )

    @property
    def _tasks(self) -> tuple[asyncio.Task[Any], ...]:
        return self._notifier._tasks

    def _on_payload(self, payload: str) -> None:
        if payload in self.wake_on:
            self._wake.set()

    def start(self) -> None:
        self._notifier.start()

    def notify(self, key: str) -> None:
        self._notifier.publish(key)

    def poke(self) -> None:
        self._wake.set()

    async def wait(self) -> None:
        try:
            await wait_cancellable(self._wake.wait(), self.fallback)
        except asyncio.TimeoutError:
            pass
        # No await since wait returned: hints arriving during the caller's next
        # DB read re-set the event instead of being lost.
        self._wake.clear()

    async def close(self) -> None:
        await self._notifier.close()


async def pg_prune_batches(
    tx_factory: Callable[[], Any],
    delete_sql: str,
    *,
    batch: int = 1000,
    max_batches: int = 20,
) -> int:
    """Delete expired queue rows in bounded transactions until caught up."""
    deleted = 0
    for _ in range(max_batches):
        async with tx_factory() as conn:
            cursor = await conn.execute(delete_sql, (batch,))
        deleted += cursor.rowcount
        if cursor.rowcount < batch:
            break
    return deleted


class SyncSchemaPool:
    """Synchronous schema-scoped ``psycopg_pool.ConnectionPool`` with lazy imports.

    Sets ``search_path`` once per connection via ``configure`` rather than
    issuing an extra ``SET search_path`` round-trip on every query.
    """

    def __init__(
        self,
        conninfo: str,
        *,
        schema: str = "public",
        max_connections: int = 8,
    ) -> None:
        from psycopg import sql
        from psycopg.rows import dict_row
        from psycopg_pool import ConnectionPool

        self.schema = schema
        self._sql = sql

        def _configure(conn: Any) -> None:
            conn.execute(
                sql.SQL("SET search_path TO {}, pg_catalog").format(sql.Identifier(schema))
            )
            conn.commit()

        self._pool = ConnectionPool(
            conninfo,
            min_size=1,
            max_size=max(2, int(max_connections)),
            kwargs={"row_factory": dict_row},
            configure=_configure,
            open=True,
        )

    def ensure_schema(self, schema_path: Path) -> None:
        schema_sql = schema_path.read_text(encoding="utf-8")
        with self._pool.connection() as conn:
            with conn.transaction():
                conn.execute(
                    self._sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                        self._sql.Identifier(self.schema)
                    )
                )
                conn.execute(
                    self._sql.SQL("SET search_path TO {}, pg_catalog").format(
                        self._sql.Identifier(self.schema)
                    )
                )
                conn.execute(schema_sql)

    @contextmanager
    def read(self) -> Iterator[Any]:
        with self._pool.connection() as conn:
            yield conn

    @contextmanager
    def transaction(self) -> Iterator[Any]:
        with self._pool.connection() as conn:
            with conn.transaction():
                yield conn

    def close(self) -> None:
        self._pool.close()
