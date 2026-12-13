"""Low-frequency Linux resource evidence; never a sandbox ownership authority.

Disk counters describe guest-visible leaf whole devices, not the provider's
physical disks. They are deliberately not aggregated with partitions, ublk,
loop or device-mapper devices. Cgroup evidence describes this agent's cgroup
only; it must not be labelled as the fleet's or each sandbox's resource usage.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, fields
from datetime import datetime
import math
from pathlib import Path
import time


@dataclass(frozen=True)
class MemoryBackingCapacity:
    """Configured RAM backing; absent counters mean unknown, never disabled."""

    total_bytes: int | None = None
    available_bytes: int | None = None
    identity: str | None = None

    @classmethod
    def from_dict(cls, raw):
        if not isinstance(raw, dict) or set(raw) != {"total_bytes", "available_bytes", "identity"}:
            return None
        if all(value is None for value in raw.values()):
            return cls()
        total, available, identity = raw["total_bytes"], raw["available_bytes"], raw["identity"]
        if (type(total) is not int or type(available) is not int
                or not 0 <= available <= total <= 2**63 - 1 or total == 0
                or not isinstance(identity, str) or not 0 < len(identity) <= 256):
            return None
        return cls(total, available, identity)


@dataclass(frozen=True)
class DeviceIO:
    identity: str
    name: str
    read_bytes_per_second: float | None = None
    write_bytes_per_second: float | None = None
    read_iops: float | None = None
    write_iops: float | None = None
    read_await_ms: float | None = None
    write_await_ms: float | None = None
    average_queue_depth: float | None = None
    busy_percent: float | None = None
    read_bytes: int | None = None
    write_bytes: int | None = None


@dataclass(frozen=True)
class ResourceEvidence:
    collected_at: str
    interval_seconds: float | None = None
    memory_dirty_bytes: int | None = None
    memory_writeback_bytes: int | None = None
    memory_mapped_bytes: int | None = None
    memory_shared_bytes: int | None = None
    memory_cached_bytes: int | None = None
    host_cpu_usage_usec: int | None = None
    host_cpu_steal_usec: int | None = None
    host_major_faults: int | None = None
    host_refault_anon: int | None = None
    host_refault_file: int | None = None
    cgroup_path: str | None = None
    cgroup_cpu_usage_usec: int | None = None
    cgroup_cpu_throttled_usec: int | None = None
    cgroup_cpu_throttled_periods: int | None = None
    cgroup_memory_current_bytes: int | None = None
    cgroup_memory_anon_bytes: int | None = None
    cgroup_memory_file_bytes: int | None = None
    cgroup_memory_dirty_bytes: int | None = None
    cgroup_memory_writeback_bytes: int | None = None
    cgroup_major_faults: int | None = None
    cgroup_refault_anon: int | None = None
    cgroup_refault_file: int | None = None
    devices: tuple[DeviceIO, ...] | None = None

    def to_dict(self) -> dict:
        value = asdict(self)
        value["devices"] = (
            [asdict(device) for device in self.devices]
            if self.devices is not None
            else None
        )
        return value

    @classmethod
    def from_dict(cls, raw: object) -> ResourceEvidence | None:
        names = {f.name for f in fields(cls)}
        if not isinstance(raw, dict) or set(raw) != names:
            return None
        value = dict(raw)
        try:
            timestamp = datetime.fromisoformat(value["collected_at"])
            if timestamp.tzinfo is None:
                return None
        except (TypeError, ValueError):
            return None
        if value["cgroup_path"] is not None and not isinstance(
            value["cgroup_path"], str
        ):
            return None
        for key, number in value.items():
            if key in {"collected_at", "cgroup_path", "devices"}:
                continue
            if not _valid_number(number, integer=key != "interval_seconds"):
                return None
        devices = value["devices"]
        if devices is not None:
            if not isinstance(devices, (list, tuple)) or len(devices) > 256:
                return None
            decoded = []
            for device in devices:
                names = {f.name for f in fields(DeviceIO)}
                if not isinstance(device, dict) or set(device) != names:
                    return None
                if any(
                    not isinstance(device[k], str) or not device[k]
                    for k in ("identity", "name")
                ):
                    return None
                if any(
                    not _valid_number(v, integer=k in {"read_bytes", "write_bytes"})
                    for k, v in device.items()
                    if k not in {"identity", "name"}
                ):
                    return None
                decoded.append(DeviceIO(**device))
            value["devices"] = tuple(decoded)
        return cls(**value)


def _valid_number(value: object, *, integer: bool = False) -> bool:
    if value is None:
        return True
    if (
        isinstance(value, bool)
        or not isinstance(value, int if integer else (int, float))
        or value < 0
    ):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        # Untrusted JSON integers can exceed conversion to a finite float.
        # Reject malformed telemetry rather than failing heartbeat decoding.
        return False


def read_proc_meminfo(path: Path) -> dict[str, int]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return {}
    result: dict[str, int] = {}
    for line in lines:
        key, separator, value = line.partition(":")
        if not separator:
            continue
        parts = value.strip().split()
        if not parts:
            continue
        try:
            parsed = int(parts[0])
        except ValueError:
            continue
        if parsed >= 0:
            result[key] = parsed
    if "MemAvailable" not in result and "MemFree" in result:
        result["MemAvailable"] = result["MemFree"]
    return result


def read_proc_pressure(path: Path) -> dict[str, float]:
    """Read the 10-second Linux PSI averages for a pressure resource."""

    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return {}
    result: dict[str, float] = {}
    for line in lines:
        fields = line.split()
        if not fields:
            continue
        sample_type = fields[0]
        for field in fields[1:]:
            key, separator, value = field.partition("=")
            if key != "avg10" or not separator:
                continue
            try:
                parsed = float(value)
            except ValueError:
                pass
            else:
                if math.isfinite(parsed) and 0.0 <= parsed <= 100.0:
                    result[sample_type] = parsed
            break
    return result


@dataclass(frozen=True)
class MemoryPressure:
    sampled_monotonic: float
    memory: dict[str, int]  # /proc/meminfo values in KiB
    memory_psi: dict[str, float]  # ten-second stall percentages
    io_psi: dict[str, float]


def read_memory_pressure(proc: Path) -> MemoryPressure:
    return MemoryPressure(
        time.monotonic(),
        read_proc_meminfo(proc / "meminfo"),
        read_proc_pressure(proc / "pressure/memory"),
        read_proc_pressure(proc / "pressure/io"),
    )


def read_proc_cpu_fields(path: Path) -> tuple[int, ...] | None:
    try:
        first_line = path.read_text(encoding="utf-8").splitlines()[0]
    except (OSError, IndexError):
        return None
    fields = first_line.split()
    if not fields or fields[0] != "cpu":
        return None
    try:
        values = [int(value) for value in fields[1:]]
    except ValueError:
        return None
    if len(values) < 4 or any(value < 0 for value in values):
        return None
    return tuple(values)



def _cpu_totals(values: tuple[int, ...] | None) -> tuple[int, int] | None:
    if values is None:
        return None
    idle = values[3] + (values[4] if len(values) > 4 else 0)
    total = sum(values[:8])  # guest/guest_nice already appear in user/nice.
    return total, idle


def read_proc_stat_cpu(path: Path) -> tuple[int, int] | None:
    return _cpu_totals(read_proc_cpu_fields(path))


def cpu_percent_from_samples(
    first: tuple[int, int] | None,
    second: tuple[int, int] | None,
) -> float | None:
    if first is None or second is None:
        return None
    total_delta = second[0] - first[0]
    idle_delta = second[1] - first[1]
    if total_delta <= 0 or idle_delta < 0 or idle_delta > total_delta:
        return None
    return ((total_delta - idle_delta) / total_delta) * 100.0
