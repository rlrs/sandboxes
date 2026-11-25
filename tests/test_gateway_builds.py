"""Pure decision tests for gateway build normalization and builder refresh logic."""

from __future__ import annotations

from datetime import datetime, timezone
import unittest

from sandboxes.build_admission import BUILD_ADMISSION_CAPACITY_LABEL
from sandboxes.gateway.builds import (
    builder_owns_active_build,
    image_build_response_is_terminal,
    is_builder_heartbeat,
    merge_refreshed_builder_heartbeat,
    normalize_build_spec,
    rank_image_cache_candidates,
)
from sandboxes.models import NodeHeartbeat, ResourceQuantity

TEST_TIER = "unit"

_NOW = datetime(2026, 10, 18, 0, 0, tzinfo=timezone.utc)


def _hb(
    node_id: str,
    *,
    capabilities: tuple[str, ...] = ("image-build",),
    active_image_builds: int = 0,
    physical_disk_free_mb: int = 10_000,
    disk_mb: int = 20_000,
    labels: dict[str, str] | None = None,
    draining: bool = False,
    admission_open: bool = True,
    node_epoch: str = "boot-1",
) -> NodeHeartbeat:
    return NodeHeartbeat(
        node_id=node_id,
        job_id=f"job-{node_id}",
        deployment_id="dep-1",
        updated_at=_NOW,
        active_sandboxes=0,
        active_image_builds=active_image_builds,
        node_url=f"http://{node_id}:8090",
        capabilities=capabilities,
        total_resources=ResourceQuantity(vcpu=8.0, memory_mb=16_384, disk_mb=disk_mb),
        resources_known=True,
        used_resources=ResourceQuantity(),
        labels=labels or {},
        draining=draining,
        admission_open=admission_open,
        node_epoch=node_epoch,
        physical_disk_free_mb=physical_disk_free_mb,
    )


class GatewayBuildsCoreTests(unittest.TestCase):
    def test_builder_heartbeat_classification_and_refresh_merge(self) -> None:
        builder = _hb(
            "b1",
            labels={"quarantine": "keep-me", BUILD_ADMISSION_CAPACITY_LABEL: "old"},
        )
        sandbox = _hb("s1", capabilities=("image-build", "sandbox"))
        self.assertTrue(is_builder_heartbeat(builder))
        self.assertFalse(is_builder_heartbeat(sandbox))

        # Draining or epoch-mismatched live sample is rejected.
        self.assertIsNone(
            merge_refreshed_builder_heartbeat(builder, _hb("b1", draining=True))
        )
        self.assertIsNone(
            merge_refreshed_builder_heartbeat(builder, _hb("b1", node_epoch="boot-2"))
        )

        # Live sample updates counts and admission hint while preserving gateway labels.
        live = _hb(
            "b1",
            active_image_builds=3,
            physical_disk_free_mb=42_000,
            labels={BUILD_ADMISSION_CAPACITY_LABEL: "new"},
        )
        merged = merge_refreshed_builder_heartbeat(builder, live)
        self.assertIsNotNone(merged)
        assert merged is not None
        self.assertEqual(merged.active_image_builds, 3)
        self.assertEqual(merged.physical_disk_free_mb, 42_000)
        self.assertEqual(merged.labels["quarantine"], "keep-me")
        self.assertEqual(merged.labels[BUILD_ADMISSION_CAPACITY_LABEL], "new")

        # Missing capacity hint in live sample clears stale cached hint.
        no_hint = merge_refreshed_builder_heartbeat(builder, _hb("b1", labels={}))
        assert no_hint is not None
        self.assertNotIn(BUILD_ADMISSION_CAPACITY_LABEL, no_hint.labels)

    def test_builder_ownership_and_terminal_response_rules(self) -> None:
        self.assertTrue(builder_owns_active_build({"status": "running"}))
        self.assertTrue(
            builder_owns_active_build(
                {"status": "succeeded", "admission_phase": "finishing"}
            )
        )
        self.assertFalse(builder_owns_active_build({"status": "succeeded"}))
        self.assertFalse(builder_owns_active_build({"status": "unknown"}))

        self.assertTrue(image_build_response_is_terminal(200, {}))
        self.assertTrue(image_build_response_is_terminal(400, {}))
        self.assertFalse(image_build_response_is_terminal(429, {}))
        self.assertFalse(image_build_response_is_terminal(503, {}))
        self.assertTrue(
            image_build_response_is_terminal(500, {"build": {"status": "failed"}})
        )

    def test_normalize_build_spec_strips_base_contexts_and_sets_managed_tag(self) -> None:
        raw, spec, push = normalize_build_spec(
            {
                "id": "img-1",
                "dockerfile": "Dockerfile",
                "context_archive_digest": "sha256:" + "a" * 64,
                "base_contexts": {"spoofed": "value"},
            },
            registry_url="http://127.0.0.1:5000",
            registry_worker_url="http://registry.internal:5000",
        )
        self.assertNotIn("base_contexts", raw)
        self.assertTrue(push)
        self.assertEqual(spec.id, "img-1")
        self.assertIn("registry.internal:5000", spec.tag)

    def test_rank_image_cache_candidates_prefers_sandbox_and_free_disk(self) -> None:
        builder_cache = _hb("b-cache", capabilities=("image-cache",), disk_mb=100_000)
        sbx_small = _hb("s-small", capabilities=("image-cache", "sandbox"), disk_mb=10_000)
        sbx_big = _hb("s-big", capabilities=("image-cache", "sandbox"), disk_mb=50_000)
        ranked = rank_image_cache_candidates(
            [builder_cache, sbx_small, sbx_big],
            [],
            resources=ResourceQuantity(),
            sandbox_nodes_only=False,
        )
        self.assertEqual([h.node_id for h in ranked], ["s-big", "s-small", "b-cache"])


if __name__ == "__main__":
    unittest.main()
