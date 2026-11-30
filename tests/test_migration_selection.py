"""Pure decision tests for gateway migration destination selection."""

from __future__ import annotations

from datetime import datetime, timezone
import unittest

from sandboxes.capabilities import (
    DISK_QUOTA_CAPABILITY,
    HIBERNATE_LOCAL_CAPABILITY,
    RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX,
    RUNTIME_CPU_CAPABILITY_PREFIX,
    STORAGE_NATIVE_CAPABILITY,
    STORAGE_NATIVE_MIGRATION_CAPABILITY,
)
from sandboxes.gateway.migrations import (
    cold_offload_fence_matches,
    migration_pending_demand_id,
    parse_detach_request,
    parse_migration_request,
    select_migration_destination,
)
from sandboxes.models import (
    NodeHeartbeat,
    NodeRuntimeMetrics,
    ResourceQuantity,
    SOFT_DRAIN_LABEL,
)
from sandboxes.routing import SandboxRoute

TEST_TIER = "unit"

_NOW = datetime(2026, 10, 18, 0, 0, tzinfo=timezone.utc)
_RUNTIME_CAP = RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX + ("a" * 64)
_CPU_CAP_A = RUNTIME_CPU_CAPABILITY_PREFIX + ("1" * 64)
_CPU_CAP_B = RUNTIME_CPU_CAPABILITY_PREFIX + ("2" * 64)


def _heartbeat(
    node_id: str,
    *,
    disk_free_mb: int = 20_000,
    capabilities: tuple[str, ...] = (
        DISK_QUOTA_CAPABILITY,
        HIBERNATE_LOCAL_CAPABILITY,
        STORAGE_NATIVE_CAPABILITY,
        STORAGE_NATIVE_MIGRATION_CAPABILITY,
        _RUNTIME_CAP,
        _CPU_CAP_A,
    ),
    cached_images: tuple[str, ...] = (),
    soft_drained: bool = False,
) -> NodeHeartbeat:
    total = ResourceQuantity(vcpu=16.0, memory_mb=32_768, disk_mb=disk_free_mb)
    labels = {SOFT_DRAIN_LABEL: _NOW.isoformat()} if soft_drained else {}
    return NodeHeartbeat(
        node_id=node_id,
        job_id=f"job-{node_id}",
        updated_at=_NOW,
        active_sandboxes=0,
        node_url=f"http://{node_id}:8090",
        capabilities=capabilities,
        total_resources=total,
        resources_known=True,
        used_resources=ResourceQuantity(),
        runtime_metrics=NodeRuntimeMetrics(
            collected_at=_NOW,
            cpu_count=16,
            memory_total_mb=32_768,
            memory_available_mb=32_768,
            storage_hard_capacity_mb=disk_free_mb,
        ),
        cached_images=cached_images,
        cached_images_known=True,
        labels=labels,
        inventory_complete=True,
        admission_open=True,
    )


def _source_route(node_id: str = "node-src", *, image: str = "app:v1") -> SandboxRoute:
    return SandboxRoute(
        sandbox_id="sbx-1",
        node_id=node_id,
        job_id=f"job-{node_id}",
        node_url=f"http://{node_id}:8090",
        resources=ResourceQuantity(vcpu=2.0, memory_mb=2048, disk_mb=4096),
        spec={"id": "sbx-1", "image": image},
        state="parked",
        generation=1,
        create_operation_id="op-1",
        spec_hash="c" * 64,
        worker_state="attached",
        created_at=_NOW.isoformat(),
        updated_at=_NOW.isoformat(),
    )


class MigrationDestinationSelectionTests(unittest.TestCase):
    def test_prefers_image_resident_and_excludes_source_and_cpu_mismatch(self) -> None:
        src = _heartbeat("node-src")
        wrong_cpu = _heartbeat("node-bad-cpu", capabilities=(
            DISK_QUOTA_CAPABILITY,
            STORAGE_NATIVE_CAPABILITY,
            STORAGE_NATIVE_MIGRATION_CAPABILITY,
            _RUNTIME_CAP,
            _CPU_CAP_B,
        ))
        cold_big = _heartbeat("node-cold", disk_free_mb=80_000)
        warm_small = _heartbeat("node-warm", disk_free_mb=20_000, cached_images=("app:v1",))

        chosen = select_migration_destination(
            _source_route(),
            ready_heartbeats=[src, wrong_cpu, cold_big, warm_small],
            routes=[],
            active_migrations=[],
        )
        self.assertIsNotNone(chosen)
        assert chosen is not None
        self.assertEqual(chosen.node_id, "node-warm")

    def test_plain_move_rejects_soft_drained_but_wake_falls_back(self) -> None:
        src = _heartbeat("node-src")
        drained = _heartbeat("node-drained", soft_drained=True)

        self.assertIsNone(
            select_migration_destination(
                _source_route(),
                ready_heartbeats=[src, drained],
                routes=[],
                active_migrations=[],
                require_active_resources=False,
            )
        )
        wake_choice = select_migration_destination(
            _source_route(),
            ready_heartbeats=[src, drained],
            routes=[],
            active_migrations=[],
            require_active_resources=True,
        )
        self.assertIsNotNone(wake_choice)
        assert wake_choice is not None
        self.assertEqual(wake_choice.node_id, "node-drained")


class MigrationRequestParsingTests(unittest.TestCase):
    def test_parse_detach_request_accepts_empty_or_if_cold_dict(self) -> None:
        self.assertEqual(parse_detach_request({}), (False, None))
        fence = {"generation": 2, "state": "parked"}
        self.assertEqual(parse_detach_request({"if_cold": fence}), (True, fence))
        with self.assertRaises(ValueError):
            parse_detach_request(["not-a-dict"])
        with self.assertRaises(ValueError):
            parse_detach_request({"other": 1})
        with self.assertRaises(ValueError):
            parse_detach_request({"if_cold": "invalid"})

    def test_cold_offload_fence_matches_enforces_exact_types(self) -> None:
        expected = {"generation": 1, "active": False}
        self.assertTrue(cold_offload_fence_matches(expected, {"generation": 1, "active": False}))
        self.assertFalse(cold_offload_fence_matches(expected, {"generation": True, "active": False}))
        self.assertFalse(cold_offload_fence_matches(expected, {"generation": 2, "active": False}))

    def test_parse_migration_request_uses_default_id_and_strict_soft_drain(self) -> None:
        self.assertEqual(
            parse_migration_request({}, default_migration_id="mig-default"),
            ("mig-default", "", False),
        )
        self.assertEqual(
            parse_migration_request(
                {"migration_id": " mig-1 ", "destination_node_id": " n2 ", "soft_drain": True},
                default_migration_id="mig-default",
            ),
            ("mig-1", "n2", True),
        )
        self.assertEqual(
            parse_migration_request({"soft_drain": "true"}, default_migration_id="mig-default"),
            ("mig-default", "", False),
        )
        self.assertEqual(migration_pending_demand_id("sbx-1"), "__migration__:sbx-1")
        with self.assertRaises(ValueError):
            parse_migration_request("bad", default_migration_id="mig-default")


if __name__ == "__main__":
    unittest.main()
