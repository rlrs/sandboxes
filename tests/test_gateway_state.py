"""Unit tests for gateway in-memory runtime state (coalescers, TTL & LRU caches)."""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event, Lock
import unittest

from sandboxes.gateway.state import (
    BuildOwnerCache,
    GatewayRuntimeState,
    MetricsResponseCache,
    SingleflightCoalescer,
)

TEST_TIER = "unit"


class GatewayRuntimeStateTests(unittest.TestCase):
    def test_singleflight_shares_leader_result_and_clears_after_wave(self) -> None:
        entered, release, joined = Event(), Event(), Event()
        guard = Lock()
        waiters = 0
        calls = 0

        class ObservedFuture(Future):
            def result(self, *args, **kwargs):
                nonlocal waiters
                with guard:
                    waiters += 1
                    if waiters == 7:
                        joined.set()
                return super().result(*args, **kwargs)

        coalescer: SingleflightCoalescer[str, bytes] = SingleflightCoalescer(
            future_factory=ObservedFuture
        )

        def compute() -> bytes:
            nonlocal calls
            calls += 1
            entered.set()
            if not release.wait(3):
                raise TimeoutError("test did not release leader")
            return b"payload"

        with ThreadPoolExecutor(max_workers=8) as pool:
            first = pool.submit(coalescer.run, "k", compute)
            self.assertTrue(entered.wait(3))
            others = [pool.submit(coalescer.run, "k", compute) for _ in range(7)]
            try:
                self.assertTrue(joined.wait(3))
                self.assertEqual(calls, 1)
                self.assertTrue(coalescer.has_in_flight("k"))
            finally:
                release.set()
            for fut in (first, *others):
                self.assertEqual(fut.result(3), b"payload")

        self.assertEqual(coalescer.in_flight_count, 0)
        # Subsequent call runs fresh rather than serving a cached snapshot.
        self.assertEqual(coalescer.run("k", lambda: b"fresh"), b"fresh")

    def test_singleflight_failure_propagates_without_poisoning_next_call(self) -> None:
        coalescer: SingleflightCoalescer[str, bytes] = SingleflightCoalescer()

        def boom() -> bytes:
            raise ValueError("scan failed")

        with self.assertRaisesRegex(ValueError, "scan failed"):
            coalescer.run("k", boom)
        self.assertEqual(coalescer.in_flight_count, 0)
        self.assertEqual(coalescer.run("k", lambda: b"ok"), b"ok")

    def test_metrics_cache_respects_ttl_and_refresh(self) -> None:
        now = [100.0]
        cache = MetricsResponseCache(clock=lambda: now[0])
        calls = 0

        def compute() -> bytes:
            nonlocal calls
            calls += 1
            return f"v{calls}".encode()

        self.assertEqual(cache.get_or_compute(ttl_seconds=5.0, cacheable=True, compute=compute), b"v1")
        now[0] = 104.0
        self.assertEqual(cache.get_or_compute(ttl_seconds=5.0, cacheable=True, compute=compute), b"v1")
        # Non-cacheable (refresh/full) bypasses cache without overwriting it.
        self.assertEqual(cache.get_or_compute(ttl_seconds=5.0, cacheable=False, compute=compute), b"v2")
        self.assertEqual(cache.get_or_compute(ttl_seconds=5.0, cacheable=True, compute=compute), b"v1")
        # TTL expiry recomputes and stores fresh value.
        now[0] = 110.0
        self.assertEqual(cache.get_or_compute(ttl_seconds=5.0, cacheable=True, compute=compute), b"v3")

    def test_build_owner_cache_bounds_lru_and_retries_failed_metric_writes(self) -> None:
        cache = BuildOwnerCache(max_entries=2)
        cache.record_owner("b1", ("n1", "j1", "e1"))
        cache.record_owner("b2", ("n2", "j2", "e2"))
        cache.record_owner("b1", ("n1", "j1", "e1"))  # bump b1 to MRU
        cache.record_owner("b3", ("n3", "j3", "e3"))  # evicts b2
        self.assertIsNone(cache.get_owner("b2"))
        self.assertEqual(cache.get_owner("b1"), ("n1", "j1", "e1"))
        self.assertEqual(cache.get_owner("b3"), ("n3", "j3", "e3"))

        attempts = 0

        def flaky_write() -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise OSError("disk full")

        with self.assertRaises(OSError):
            cache.record_metric_once(("b1", "t1"), flaky_write)
        self.assertFalse(cache.has_recorded_metric(("b1", "t1")))
        self.assertTrue(cache.record_metric_once(("b1", "t1"), flaky_write))
        self.assertFalse(cache.record_metric_once(("b1", "t1"), flaky_write))
        self.assertEqual(attempts, 2)

    def test_runtime_state_creates_independent_instances(self) -> None:
        left, right = GatewayRuntimeState(), GatewayRuntimeState()
        left.builds.record_owner("b1", ("n1", "j1", "e1"))
        self.assertIsNone(right.builds.get_owner("b1"))


if __name__ == "__main__":
    unittest.main()
