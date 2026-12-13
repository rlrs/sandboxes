from __future__ import annotations

import functools
import math
import os
from pathlib import Path
import threading
import time
from typing import Callable

from .models import NodeRuntimeMetrics, utc_now
from .resource_evidence import (
    read_memory_pressure,
    cpu_percent_from_samples as cpu_percent_from_samples,
    read_proc_stat_cpu as read_proc_stat_cpu,
    read_proc_meminfo as read_proc_meminfo,
    read_proc_pressure as read_proc_pressure,
)
from .singleflight_cache import GenerationFencedSingleFlightCache


class _CpuPercentSampler:
    """Background 1 Hz /proc/stat delta sampler for builder node heartbeats."""

    def __init__(self, proc_root: Path = Path("/proc"), *, clock: Callable[[], float] = time.monotonic) -> None:
        self._stat_path = proc_root / "stat"
        self._clock = clock
        self._lock = threading.Lock()
        self._started = False
        self._at: float | None = None
        self._sample: tuple[int, int] | None = None
        self._percent: float | None = None

    def cached_cpu_percent(self) -> float | None:
        with self._lock:
            if not self._started:
                self._started = True
                threading.Thread(target=self._run, name="builder-cpu-sampler", daemon=True).start()
            if self._at is None or not 0 <= self._clock() - self._at <= 2.0:
                return None
            return self._percent

    def _run(self) -> None:
        while True:
            now = self._clock()
            sample = read_proc_stat_cpu(self._stat_path)
            with self._lock:
                interval = now - self._at if self._at is not None else None
                self._percent = (
                    cpu_percent_from_samples(self._sample, sample)
                    if interval is not None and 0 < interval <= 2.0
                    else None
                )
                self._sample = sample
                self._at = now
            time.sleep(1)


_CPU_SAMPLER = _CpuPercentSampler()

DEFAULT_RUNTIME_METRICS_FRESHNESS_SECONDS = 0.2
_CPU_CHECK_ITERATIONS = 1_000_000


@functools.cache
def cpu_check_ms() -> int:
    """A fixed CPU-bound loop, best of five, timed once per agent (at its first
    sample, before it hosts sandboxes). VMs of one product measured 1-3x apart
    with no steal reported (2026-10-06); the scale policy retires slow ones."""
    best = math.inf
    for _ in range(5):
        started, total = time.perf_counter(), 0
        for value in range(_CPU_CHECK_ITERATIONS):
            total += value * value
        best = min(best, time.perf_counter() - started)
    return max(1, round(best * 1000))


class SingleFlightRuntimeMetricsSampler:
    """Coalesce adjacent host samples without serving materially stale pressure.

    The first caller after the freshness window invokes ``provider``. Concurrent
    callers wait for that same sample instead of repeating its /proc reads.
    ``None`` is cached just like a metrics value so an unavailable collector
    remains fail-closed for the short freshness window. Exceptions are not
    cached: waiters are woken and one of them, or the next caller, retries.
    """

    def __init__(
        self,
        provider: Callable[[], NodeRuntimeMetrics | None],
        *,
        freshness_seconds: float = DEFAULT_RUNTIME_METRICS_FRESHNESS_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._provider = provider
        self._cache = GenerationFencedSingleFlightCache[NodeRuntimeMetrics | None](
            ttl_seconds=freshness_seconds,
            clock=clock,
        )

    def __call__(self) -> NodeRuntimeMetrics | None:
        return self._cache.get_or_load(self._provider)


def sample_node_runtime_metrics(
    *,
    proc_root: Path | str = "/proc",
) -> NodeRuntimeMetrics:
    proc_path = Path(proc_root)
    cpu_count = os.cpu_count() or 0
    cpu_percent = (
        _CPU_SAMPLER.cached_cpu_percent()
        if proc_path == Path("/proc") else None
    )
    pressure = read_memory_pressure(proc_path)
    memory = pressure.memory
    load = os.getloadavg() if hasattr(os, "getloadavg") else (None, None, None)
    cpu_vcpu = (
        (cpu_percent / 100.0) * cpu_count
        if cpu_percent is not None and cpu_count > 0
        else None
    )
    memory_total_mb = memory.get("MemTotal", 0) // 1024
    memory_available_mb = memory.get("MemAvailable", 0) // 1024
    memory_used_mb = max(0, memory_total_mb - memory_available_mb)
    # MemAvailable treats file-backed guest RAM as reclaimable cache. It can
    # report an almost empty worker while most RAM backs running sandboxes.
    # This estimate guides placement/scaling only; keep raw host admission
    # evidence unchanged. Shmem is already charged in used memory.
    mapped_file_mb = max(0, memory.get("Mapped", 0) - memory.get("Shmem", 0)) // 1024
    memory_working_set_mb = min(memory_total_mb, memory_used_mb + mapped_file_mb)
    swap_total_mb = memory.get("SwapTotal", 0) // 1024
    swap_free_mb = memory.get("SwapFree", 0) // 1024
    swap_used_mb = max(0, swap_total_mb - swap_free_mb)
    memory_pressure = pressure.memory_psi
    io_pressure = pressure.io_psi
    memory_percent = (
        (memory_used_mb / memory_total_mb) * 100.0 if memory_total_mb > 0 else None
    )
    return NodeRuntimeMetrics(
        collected_at=utc_now(),
        cpu_percent=cpu_percent,
        cpu_vcpu=cpu_vcpu,
        cpu_count=cpu_count,
        memory_total_mb=memory_total_mb,
        memory_used_mb=memory_used_mb,
        memory_available_mb=memory_available_mb,
        memory_percent=memory_percent,
        memory_working_set_mb=memory_working_set_mb,
        swap_total_mb=swap_total_mb,
        swap_used_mb=swap_used_mb,
        swap_free_mb=swap_free_mb,
        memory_psi_some_avg10=memory_pressure.get("some"),
        memory_psi_full_avg10=memory_pressure.get("full"),
        io_psi_some_avg10=io_pressure.get("some"),
        io_psi_full_avg10=io_pressure.get("full"),
        load_average_1m=load[0],
        load_average_5m=load[1],
        load_average_15m=load[2],
        cpu_check_ms=cpu_check_ms() if proc_path == Path("/proc") else 0,
    )
