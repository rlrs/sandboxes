"""Pure decision tests for gateway build normalization and builder refresh logic."""

from __future__ import annotations

from datetime import datetime, timezone
import unittest

from sandboxes.build_admission import BUILD_ADMISSION_CAPACITY_LABEL
from sandboxes.gateway.builds import (
    build_terminal_metrics_summary,
    builder_owns_active_build,
    image_build_payload_is_terminal,
    image_build_response_is_terminal,
    image_record_cache_keys,
    is_builder_heartbeat,
    merge_refreshed_builder_heartbeat,
    normalize_build_spec,
    parse_image_pull_request,
    rank_image_cache_candidates,
    retryable_image_pull_payload,
    select_builder_candidate,
    select_latest_build_record,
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
                "direct_rafs": True,
            },
            registry_url="http://127.0.0.1:5000",
            registry_worker_url="http://registry.internal:5000",
        )
        self.assertNotIn("base_contexts", raw)
        self.assertNotIn("direct_rafs", raw)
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

    def test_select_builder_candidate_consolidates_up_to_two_then_spreads(self) -> None:
        b_idle = _hb("b-idle", active_image_builds=0, labels={BUILD_ADMISSION_CAPACITY_LABEL: "4"})
        b_one = _hb("b-one", active_image_builds=1, labels={BUILD_ADMISSION_CAPACITY_LABEL: "4"})
        b_two = _hb("b-two", active_image_builds=2, labels={BUILD_ADMISSION_CAPACITY_LABEL: "4"})
        b_full = _hb("b-full", active_image_builds=4, labels={BUILD_ADMISSION_CAPACITY_LABEL: "4"})

        # Consolidates onto builder with 1 active build before waking idle peer.
        chosen = select_builder_candidate(
            [b_idle, b_one, b_two, b_full],
            effective_load=lambda h: h.active_image_builds,
        )
        assert chosen is not None
        self.assertEqual(chosen.node_id, "b-one")

        # Once active peers are saturated (>= 2), prefers idle peer over saturated peer.
        chosen_spread = select_builder_candidate(
            [b_idle, b_two, b_full],
            effective_load=lambda h: h.active_image_builds,
        )
        assert chosen_spread is not None
        self.assertEqual(chosen_spread.node_id, "b-idle")

        # Full builders are excluded unless allow_full=True.
        self.assertIsNone(
            select_builder_candidate([b_full], effective_load=lambda h: h.active_image_builds)
        )
        forced = select_builder_candidate(
            [b_full], effective_load=lambda h: h.active_image_builds, allow_full=True
        )
        assert forced is not None
        self.assertEqual(forced.node_id, "b-full")

    def test_parse_image_pull_request_and_build_summary_helpers(self) -> None:
        image, count, resources, sandbox_only, image_id = parse_image_pull_request(
            {"image": "repo/app:v1", "count": 2, "cpus": 2, "memory_mb": 2048, "id": " app "}
        )
        self.assertEqual((image, count, sandbox_only, image_id), ("repo/app:v1", 2, True, "app"))
        self.assertEqual(resources.vcpu, 2.0)
        with self.assertRaises(ValueError):
            parse_image_pull_request({"image": "repo/app:v1", "bogus": 1})

        latest = select_latest_build_record(
            [
                {"build_id": "b1", "image_id": "img", "created_at": "2026-10-18T00:00:00Z"},
                {"build_id": "b2", "image_id": "img", "created_at": "2026-10-18T00:01:00Z"},
            ],
            "img",
        )
        assert latest is not None
        self.assertEqual(latest["build_id"], "b2")
        self.assertTrue(image_build_payload_is_terminal({"build": {"status": "succeeded"}}))
        self.assertFalse(image_build_payload_is_terminal({"build": {"status": "running"}}))

        parsed = build_terminal_metrics_summary(
            {
                "build_id": "b2",
                "image_id": "img",
                "status": "succeeded",
                "updated_at": "2026-10-18T00:02:00Z",
                "timings": {
                    "total_ms": 1200,
                    "queue_wait_ms": 50,
                    "phases": {"solve": 900, "bad": "ignored"},
                },
            }
        )
        assert parsed is not None
        key, summary = parsed
        self.assertEqual(key, ("b2", "2026-10-18T00:02:00Z"))
        self.assertEqual(summary["timings"]["phases"], {"solve": 900})

        self.assertTrue(
            retryable_image_pull_payload(
                503, {"retryable": True, "error_code": "image_pull_failed"}
            )
        )
        self.assertFalse(retryable_image_pull_payload(500, {"retryable": True}))
        keys = image_record_cache_keys({"id": "img", "tag": "reg/img:v1"})
        self.assertEqual(keys, {"img", "reg/img:v1"})


if __name__ == "__main__":
    unittest.main()
