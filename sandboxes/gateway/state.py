"""Process-wide in-memory caches and singleflight coalescers for the gateway.

Replaces raw mutable class attributes (locks, futures, OrderedDicts) on
``ControlPlaneHandler`` with explicit per-server state owned by ``build_server``.
"""

from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import Future
from dataclasses import dataclass, field
from threading import RLock
import time
from typing import Callable, Generic, TypeVar

K = TypeVar("K")
V = TypeVar("V")

DEFAULT_BUILD_OWNER_CACHE_LIMIT = 4096


class SingleflightCoalescer(Generic[K, V]):
    """Coalesce concurrent in-flight computations sharing a key.

    Waiters share the leader's result or exception; once the leader completes,
    the slot clears immediately so no stale snapshot or failure is retained.
    """

    def __init__(self, *, future_factory: Callable[[], Future[V]] = Future) -> None:
        self._lock = RLock()
        self._futures: dict[K, Future[V]] = {}
        self._future_factory = future_factory

    @property
    def in_flight_count(self) -> int:
        with self._lock:
            return len(self._futures)

    def has_in_flight(self, key: K) -> bool:
        with self._lock:
            return key in self._futures

    def run(self, key: K, compute: Callable[[], V]) -> V:
        leader = False
        with self._lock:
            future = self._futures.get(key)
            if future is None:
                future = self._future_factory()
                self._futures[key] = future
                leader = True
        if not leader:
            return future.result()
        try:
            value = compute()
        except BaseException as exc:
            future.set_exception(exc)
            raise
        else:
            future.set_result(value)
            return value
        finally:
            with self._lock:
                if self._futures.get(key) is future:
                    del self._futures[key]


class MetricsResponseCache:
    """Thread-safe TTL cache for rendered metrics responses."""

    def __init__(self, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._lock = RLock()
        self._clock = clock
        self._cached: bytes | None = None
        self._cached_at: float = 0.0

    def get_or_compute(
        self,
        *,
        ttl_seconds: float,
        cacheable: bool,
        compute: Callable[[], bytes | tuple[bytes, bytes]],
    ) -> bytes:
        with self._lock:
            now = self._clock()
            if (
                cacheable
                and self._cached is not None
                and now - self._cached_at <= ttl_seconds
            ):
                return self._cached
            result = compute()
            if isinstance(result, tuple):
                fresh, cached = result
            else:
                fresh = cached = result
            if cacheable:
                self._cached = cached
                self._cached_at = self._clock()
            return fresh


class BuildOwnerCache:
    """Bounded-LRU cache of builder ownership and recorded terminal build metrics."""

    def __init__(self, *, max_entries: int = DEFAULT_BUILD_OWNER_CACHE_LIMIT) -> None:
        self._lock = RLock()
        self._max_entries = max(1, max_entries)
        self.owners: OrderedDict[str, tuple[str, str, str]] = OrderedDict()
        self.metrics_seen: OrderedDict[tuple[str, str], None] = OrderedDict()

    def get_owner(self, build_key: str) -> tuple[str, str, str] | None:
        with self._lock:
            return self.owners.get(build_key)

    def record_owner(self, build_key: str, identity: tuple[str, str, str]) -> None:
        with self._lock:
            self.owners[build_key] = identity
            self.owners.move_to_end(build_key)
            while len(self.owners) > self._max_entries:
                self.owners.popitem(last=False)

    def has_recorded_metric(self, key: tuple[str, str]) -> bool:
        with self._lock:
            return key in self.metrics_seen

    def mark_metric_recorded(self, key: tuple[str, str]) -> None:
        with self._lock:
            self.metrics_seen[key] = None
            while len(self.metrics_seen) > self._max_entries:
                self.metrics_seen.popitem(last=False)

    def record_metric_once(
        self,
        key: tuple[str, str],
        write: Callable[[], None],
    ) -> bool:
        """Run ``write`` at most once per key; a failing write is not marked seen."""
        with self._lock:
            if key in self.metrics_seen:
                return False
            write()
            self.metrics_seen[key] = None
            while len(self.metrics_seen) > self._max_entries:
                self.metrics_seen.popitem(last=False)
            return True


@dataclass
class GatewayRuntimeState:
    """All process-wide mutable caches and coalescers for one gateway server."""

    builds: BuildOwnerCache = field(default_factory=BuildOwnerCache)
    metrics_cache: MetricsResponseCache = field(default_factory=MetricsResponseCache)
    fleet_list: SingleflightCoalescer[None, bytes] = field(
        default_factory=SingleflightCoalescer
    )
    fleet_status: SingleflightCoalescer[tuple[str, ...], bytes] = field(
        default_factory=SingleflightCoalescer
    )
