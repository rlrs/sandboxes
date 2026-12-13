from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from sandboxes.models import NodeRuntimeMetrics, utc_now
from sandboxes.resource_evidence import (
    DeviceIO,
    MemoryBackingCapacity,
    ResourceEvidence,
    read_memory_pressure,
)
from sandboxes.runtime_metrics import read_proc_stat_cpu


class ResourceEvidenceTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.proc = Path(temp.name) / "proc"
        self.proc.mkdir()

    def test_backing_capacity_wire_retains_unknown_and_requires_the_field(self):
        metrics = NodeRuntimeMetrics(collected_at=utc_now(), memory_backing=MemoryBackingCapacity())
        self.assertEqual(NodeRuntimeMetrics.from_dict(metrics.to_dict()), metrics)
        raw = metrics.to_dict()
        raw.pop("memory_backing")
        self.assertIsNone(NodeRuntimeMetrics.from_dict(raw))
        for invalid in (
            {"total_bytes": 1, "available_bytes": 2, "identity": "mount"},
            {"total_bytes": 10**1000, "available_bytes": 1, "identity": "mount"},
            {"total_bytes": True, "available_bytes": 1, "identity": "mount"},
            {"total_bytes": None, "available_bytes": 1, "identity": None},
        ):
            raw["memory_backing"] = invalid
            self.assertIsNone(NodeRuntimeMetrics.from_dict(raw))

    def test_wire_roundtrip_rejects_missing_or_invalid_evidence(self):
        sample = ResourceEvidence(
            collected_at=utc_now().isoformat(),
            host_cpu_usage_usec=1_630_000,
            host_cpu_steal_usec=80_000,
            cgroup_cpu_usage_usec=1000,
            devices=(DeviceIO(identity="boot:254:0:1:/dev/vda", name="vda", read_bytes=51200, write_bytes=102400),),
        )
        metrics = NodeRuntimeMetrics(collected_at=utc_now(), resource_evidence=sample)
        self.assertEqual(NodeRuntimeMetrics.from_dict(metrics.to_dict()), metrics)
        missing = metrics.to_dict()
        missing.pop("resource_evidence")
        self.assertIsNone(NodeRuntimeMetrics.from_dict(missing))
        for field in ("host_cpu_usage_usec", "host_cpu_steal_usec"):
            raw = metrics.to_dict()
            raw["resource_evidence"].pop(field)
            self.assertIsNone(NodeRuntimeMetrics.from_dict(raw))
        for invalid in (-1, True, float("nan"), "0", 10**1000):
            raw = metrics.to_dict()
            raw["resource_evidence"]["cgroup_cpu_usage_usec"] = invalid
            self.assertIsNone(NodeRuntimeMetrics.from_dict(raw))
        raw = metrics.to_dict()
        raw["resource_evidence"]["collected_at"] = "yesterday"
        self.assertIsNone(NodeRuntimeMetrics.from_dict(raw))
        for field in ("read_bytes", "write_bytes"):
            raw = metrics.to_dict()
            raw["resource_evidence"]["devices"][0].pop(field)
            self.assertIsNone(NodeRuntimeMetrics.from_dict(raw))
        for value in (-1, True, 1.5, "123"):
            raw = metrics.to_dict()
            raw["resource_evidence"]["devices"][0]["write_bytes"] = value
            self.assertIsNone(NodeRuntimeMetrics.from_dict(raw))

    def test_canonical_pressure_uses_named_some_field_not_line_order(self):
        (self.proc / "pressure").mkdir()
        (self.proc / "pressure/memory").write_text("full avg10=1.0\nsome avg10=3.0\n")
        evidence = read_memory_pressure(self.proc)
        self.assertEqual(evidence.memory_psi, {"full": 1, "some": 3})
        self.assertEqual(evidence.io_psi, {})

    def test_guest_cpu_time_is_not_counted_twice(self):
        (self.proc / "stat").write_text("cpu 100 20 30 40 0 0 0 0 10 5\n")
        self.assertEqual(read_proc_stat_cpu(self.proc / "stat"), (190, 40))
