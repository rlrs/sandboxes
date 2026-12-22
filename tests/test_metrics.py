from datetime import timedelta
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest
from unittest.mock import patch

from tests.support import postgres_routing_file
from sandboxes.agent import build_heartbeat as _build_heartbeat
from sandboxes.metrics import (
    GatewayBusySampler,
    MetricEvent,
    MetricsStore,
    build_live_scale_signals,
    build_metrics_snapshot,
    record_autoscaler_cycle,
)
from sandboxes.models import (
    ResourceQuantity,
    ScalePolicy,
    utc_now,
)
from sandboxes.routing import (
    PendingSandboxDemand,
    ProgramRequestState,
    RoutingState,
    SandboxRoute,
)

TEST_TIER = "contract"


def build_heartbeat(**kwargs):
    kwargs.setdefault("deployment_id", "test-deployment")
    return _build_heartbeat(**kwargs)


def sandbox_route(**values: object) -> SandboxRoute:
    values.setdefault("resources", ResourceQuantity())
    values.setdefault("spec", {"id": values.get("sandbox_id")})
    values.setdefault("state", "unknown")
    values.setdefault("generation", 1)
    values.setdefault("create_operation_id", "create-test-route")
    values.setdefault("spec_hash", "a" * 64)
    return SandboxRoute(**values)  # type: ignore[arg-type]


class MetricsTests(unittest.TestCase):
    def frozen_now(self):
        """Pin the snapshot clock to the fixture clock, so ages are exact."""
        now = utc_now()
        clock = patch("sandboxes.metrics.utc_now", return_value=now)
        clock.start()
        self.addCleanup(clock.stop)
        return now

    def test_kernel_io_stalls_trigger_headroom_without_cpu_or_queue_saturation(self):
        from tests.test_policy import node
        from sandboxes.models import SandboxDemand
        from sandboxes.policy import evaluate_scale
        now = self.frozen_now()
        events = [MetricEvent(
            timestamp=(now - timedelta(seconds=offset)).isoformat(), kind="node_heartbeat",
            data={"job_id": "worker", "capabilities": ["sandbox"], "active_workloads": 64,
                  "actual_usage": {"cpu_percent": 15, "memory_percent": 10,
                                   "io_psi_full_avg10": 35, "storage_waiting_operations": 0}},
        ) for offset in (20, 10, 1)]
        policy = ScalePolicy(max_nodes=4)
        signals = build_live_scale_signals(events, policy)
        self.assertEqual(signals.pressure_samples, 3)
        self.assertEqual(signals.io_psi_full_avg10, 35)
        decision = evaluate_scale([node("busy", active=64)], SandboxDemand(), policy=policy, live_signals=signals)
        self.assertEqual(decision.creates, min(policy.max_create_per_cycle, policy.max_nodes - 1))
        self.assertTrue(any("io-psi=35" in reason for reason in decision.reasons))
        decision = evaluate_scale([node("busy", active=64), node("idle")], SandboxDemand(), policy=policy, live_signals=signals)
        self.assertEqual(decision.creates, 0)
        for event in events:
            event.data["active_workloads"] = 0
        self.assertEqual(build_live_scale_signals(events, policy).pressure_samples, 0)
        for event in events:
            event.data["active_workloads"] = 64
            event.data["capabilities"] = ["builder"]
        self.assertEqual(build_live_scale_signals(events, policy).pressure_samples, 0)

    def test_file_backed_working_set_requests_capacity_before_reclaim_stalls(self):
        now = self.frozen_now()
        events = [MetricEvent(
            timestamp=(now - timedelta(seconds=offset)).isoformat(),
            kind="node_heartbeat",
            data={"job_id": "worker", "capabilities": ["sandbox"], "active_workloads": 128,
                  "actual_usage": {"cpu_percent": 20, "memory_percent": 10,
                                   "memory_total_mb": 90000, "memory_working_set_mb": 80000,
                                   "memory_psi_full_avg10": 0}},
        ) for offset in (20, 10, 1)]
        signals = build_live_scale_signals(events, ScalePolicy())
        self.assertEqual(signals.pressure_samples, 3)
        self.assertAlmostEqual(signals.memory_utilization, 8 / 9)
        for event in events:
            event.data["actual_usage"].pop("memory_working_set_mb")
        self.assertEqual(build_live_scale_signals(events, ScalePolicy()).pressure_samples, 0)

    def test_submitted_vm_role_follows_the_accepted_operation(self) -> None:
        with TemporaryDirectory() as root:
            store = MetricsStore(postgres_routing_file(self, Path(root) / "routes.sqlite"))
            record_autoscaler_cycle(store, cycle=2, result={
                "providerOperationResults": [
                    {"kind": "create", "role": "sandbox", "state": "failed", "jobIds": []},
                    {"kind": "create", "role": "builder", "state": "accepted", "jobIds": ["builder-1"]},
                    {"kind": "stop", "role": "sandbox", "state": "accepted", "jobIds": ["old"]},
                ],
            })
            events = store.load_events(max_events=10, kinds=("vm_submitted",))
        self.assertEqual([event.data for event in events], [{"cycle": 2, "job_id": "builder-1", "role": "builder"}])

    def test_metrics_store_filters_indexed_recent_events(self) -> None:
        with TemporaryDirectory() as raw_dir:
            path = postgres_routing_file(self, Path(raw_dir) / "routes.sqlite")
            store = MetricsStore(path)
            store.append("heartbeat", {"index": 1})
            store.append("trace", {"index": 2})
            store.append("heartbeat", {"index": 3})

            events = store.load_events(
                max_events=10,
                kinds=("heartbeat",),
                since_seconds=60,
            )

        self.assertEqual([event.data["index"] for event in events], [1, 3])

    def test_metrics_store_unavailable_write_does_not_fail_product_path(self) -> None:
        from sandboxes.routing import RoutingUnavailable, open_routing_store
        with TemporaryDirectory() as raw_dir:
            routing = open_routing_store(postgres_routing_file(self, Path(raw_dir) / "routes.sqlite"))
            store = MetricsStore(routing)
            with patch.object(routing, "read_connection", side_effect=RoutingUnavailable("busy")):
                store.append("heartbeat", {"index": 1})

            store.append("heartbeat", {"index": 2})
            events = store.load_events()

        self.assertEqual(
            [event.kind for event in events],
            ["metrics_dropped_events", "heartbeat"],
        )
        self.assertEqual(events[0].data["count"], 1)
        self.assertEqual(events[1].data["index"], 2)

    def test_metrics_store_enforces_event_limit(self) -> None:
        with TemporaryDirectory() as raw_dir:
            path = postgres_routing_file(self, Path(raw_dir) / "routes.sqlite")
            store = MetricsStore(path, max_event_bytes=8 * 1024, max_events=10)
            for index in range(30):
                store.append("bounded", {"index": index})
            events = store.load_events(max_events=100)

        self.assertEqual(len(events), 10)
        self.assertEqual(events[-1].data["index"], 29)

    def test_builder_pressure_does_not_drive_sandbox_scaling(self) -> None:
        now = self.frozen_now()
        for capabilities in (["sandbox"], ["sandbox", "image-build"], None):
            with self.subTest(capabilities=capabilities):
                worker = {
                    "active_workloads": 4,
                    "actual_usage": {"cpu_percent": 25, "memory_percent": 30},
                }
                if capabilities is not None:
                    worker["capabilities"] = capabilities
                events = [
                    MetricEvent(
                        timestamp=(now - timedelta(seconds=1)).isoformat(),
                        kind="node_heartbeat",
                        data=worker,
                    ),
                    MetricEvent(
                        timestamp=now.isoformat(),
                        kind="node_heartbeat",
                        data={
                            "capabilities": ["image-build"],
                            "active_workloads": 4,
                            "actual_usage": {
                                "cpu_percent": 99,
                                "memory_percent": 95,
                                "memory_psi_full_avg10": 30,
                                "image_materialization_waiting_operations": 8,
                                "image_materialization_max_concurrent_operations": 4,
                            },
                        },
                    ),
                ]
                signals = build_live_scale_signals(events, ScalePolicy())
                self.assertEqual(signals.observation_samples, 1)
                self.assertEqual(signals.pressure_samples, 0)
                self.assertEqual(signals.cpu_utilization, 0.25)
                self.assertEqual(signals.memory_utilization, 0.3)

                worker["actual_usage"]["cpu_percent"] = 99
                signals = build_live_scale_signals(events, ScalePolicy())
                self.assertEqual(signals.pressure_samples, 1)
                self.assertEqual(signals.cpu_utilization, 0.99)

    def test_image_materialization_queue_is_live_pressure(self) -> None:
        now = self.frozen_now()
        events = [
            MetricEvent(
                timestamp=(now - timedelta(seconds=offset)).isoformat(),
                kind="node_heartbeat",
                data={
                    "active_workloads": 4,
                    "actual_usage": {
                        "cpu_percent": 2,
                        "memory_percent": 3,
                        "image_materialization_active_operations": 4,
                        "image_materialization_waiting_operations": 8,
                        "image_materialization_max_concurrent_operations": 4,
                    },
                },
            )
            for offset in (20, 10, 1)
        ]

        signals = build_live_scale_signals(events, ScalePolicy())

        self.assertEqual(signals.pressure_samples, 3)
        self.assertEqual(signals.image_materialization_queue_utilization, 1.0)

    def test_snapshot_publication_queue_is_diagnostic_not_scale_pressure(
        self,
    ) -> None:
        now = self.frozen_now()
        events = [
            MetricEvent(
                timestamp=(now - timedelta(seconds=offset)).isoformat(),
                kind="node_heartbeat",
                data={
                    "active_workloads": 0,
                    "actual_usage": {
                        "storage_publication_active": 2,
                        "storage_publication_waiting": 20,
                        "storage_publication_limit": 2,
                    },
                },
            )
            for offset in (20, 10, 1)
        ]

        signals = build_live_scale_signals(events, ScalePolicy())

        self.assertEqual(signals.pressure_samples, 0)
        self.assertIsNone(signals.storage_queue_utilization)

    def test_healthy_live_observations_remain_visible_without_pressure(self) -> None:
        now = self.frozen_now()
        events = [
            MetricEvent(
                timestamp=(now - timedelta(seconds=offset)).isoformat(),
                kind="node_heartbeat",
                data={
                    "active_workloads": 2,
                    "actual_usage": {
                        "cpu_percent": 20,
                        "memory_percent": 30,
                        "storage_active_operations": 0,
                        "storage_waiting_operations": 0,
                    },
                },
            )
            for offset in (20, 10, 1)
        ]

        signals = build_live_scale_signals(events, ScalePolicy())

        self.assertEqual(signals.observation_samples, 3)
        self.assertEqual(signals.latest_observation_age_seconds, 1)
        self.assertEqual(signals.pressure_samples, 0)
        self.assertEqual(signals.cpu_utilization, 0.2)
        self.assertEqual(signals.memory_utilization, 0.3)

    def test_snapshot_summarizes_active_program_states(self) -> None:
        now = self.frozen_now()
        requests = [
            ProgramRequestState(
                request_id="newer",
                rollout_id="rollout-2",
                sandbox_id="sandbox-2",
                sandbox_generation=1,
                state="ready_to_wake",
                resources=ResourceQuantity(vcpu=2, memory_mb=2048, disk_mb=4096),
                accepted_at=(now - timedelta(seconds=30)).isoformat(),
                response_ready_at=(now - timedelta(seconds=5)).isoformat(),
                updated_at=(now - timedelta(seconds=5)).isoformat(),
            ),
            ProgramRequestState(
                request_id="older",
                rollout_id="rollout-1",
                sandbox_id="sandbox-1",
                sandbox_generation=1,
                state="ready_to_wake",
                resources=ResourceQuantity(vcpu=1, memory_mb=1024, disk_mb=2048),
                accepted_at=(now - timedelta(seconds=60)).isoformat(),
                response_ready_at=(now - timedelta(seconds=20)).isoformat(),
                wake_completed_at=(now - timedelta(seconds=10)).isoformat(),
                updated_at=(now - timedelta(seconds=10)).isoformat(),
            ),
            ProgramRequestState(
                request_id="waiting",
                rollout_id="rollout-3",
                sandbox_id="sandbox-3",
                sandbox_generation=1,
                state="model_wait",
                resources=ResourceQuantity(vcpu=4, memory_mb=8192, disk_mb=16384),
                accepted_at=(now - timedelta(seconds=40)).isoformat(),
                updated_at=(now - timedelta(seconds=40)).isoformat(),
            ),
        ]

        snapshot = build_metrics_snapshot(
            {},
            RoutingState({}, {}, {}),
            [],
            heartbeat_ttl_seconds=120,
            program_requests=requests,
        )

        programs = snapshot["programs"]
        self.assertEqual(programs["states"]["model_wait"], 1)
        self.assertEqual(programs["states"]["ready_to_wake"], 2)
        self.assertNotIn("shadow_wake_queue", programs)
        self.assertEqual(programs["oldest_ready_to_wake_seconds"], 20)
        self.assertEqual(
            programs["resources"]["ready_to_wake"]["memory_mb"],
            3072,
        )
        self.assertEqual(programs["response_to_wake_p95_ms"], 10_000)

    def test_gateway_busy_signals_are_aggregated_between_samples(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = MetricsStore(postgres_routing_file(self, Path(raw_dir) / "routes.sqlite"))
            ticks = iter([0.0, *([1.0] * 99), 61.0])
            sampler = GatewayBusySampler(store, min_interval_seconds=60, clock=lambda: next(ticks))

            emitted = [
                sampler.record(
                    max_concurrent_sandbox_creates=32,
                )
                for _index in range(100)
            ]
            emitted.append(sampler.record(max_concurrent_sandbox_creates=32))
            events = store.load_events()

        self.assertEqual(emitted.count(True), 2)
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0].kind, "sandbox_create_busy")
        self.assertEqual(events[0].data["outcome"], "gateway_busy")
        self.assertEqual(
            events[0].data["max_concurrent_sandbox_creates"],
            32,
        )
        self.assertEqual(events[0].data["aggregated_rejections"], 1)
        self.assertEqual(events[1].data["aggregated_rejections"], 100)

    def test_metrics_store_replaces_oversized_event_with_marker(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = MetricsStore(
                postgres_routing_file(self, Path(raw_dir) / "routes.sqlite"),
                max_bytes=64 * 1024,
                max_event_bytes=160,
            )

            event = store.append("oversized", {"payload": "x" * 1024})
            loaded = store.load_events()

            self.assertTrue(event.data["metrics_payload_truncated"])
            self.assertGreater(event.data["original_bytes"], 160)
            self.assertEqual(loaded, [event])

    def test_snapshot_aggregates_live_routes_and_schedulable_demand(self) -> None:
        now = self.frozen_now()
        heartbeat = build_heartbeat(
            job_id="job-1",
            node_id="node-1",
            active_sandboxes=1,
            node_url="http://node-1:8090",
            capabilities=("sandbox", "image-cache", "disk-quota"),
            total_resources=ResourceQuantity(vcpu=4, memory_mb=8192, disk_mb=100_000),
            used_resources=ResourceQuantity(vcpu=1, memory_mb=2048, disk_mb=10_000),
            now=now,
        )
        routing = RoutingState(
            sandboxes={
                "active": sandbox_route(
                    sandbox_id="active",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    created_at=now.isoformat(),
                )
            },
            pending={
                "schedulable": PendingSandboxDemand(
                    sandbox_id="schedulable",
                    resources=ResourceQuantity(vcpu=2, memory_mb=4096),
                    created_at=now.isoformat(),
                    updated_at=now.isoformat(),
                ),
                "suppressed": PendingSandboxDemand(
                    sandbox_id="suppressed",
                    resources=ResourceQuantity(vcpu=8, memory_mb=16_384),
                    created_at=now.isoformat(),
                    updated_at=now.isoformat(),
                    failure_reason="image_pull_http_503",
                ),
            },
            image_builds={},
            prepared={},
            prepared_builders={},
        )

        snapshot = build_metrics_snapshot(
            {"job-1": heartbeat},
            routing,
            [],
            heartbeat_ttl_seconds=120,
        )

        self.assertEqual(
            (
                snapshot["nodes"]["fresh"],
                snapshot["nodes"]["sandbox_ready"],
                snapshot["sandboxes"]["running"],
                snapshot["sandboxes"]["routes_on_fresh_nodes"],
            ),
            (1, 1, 1, 1),
        )
        self.assertEqual(snapshot["sandboxes"]["pending"], 1)
        self.assertEqual(snapshot["sandboxes"]["pending_resources"]["vcpu"], 2.0)
        self.assertEqual(snapshot["sandboxes"]["suppressed_pending"], 1)
        self.assertEqual(
            snapshot["sandboxes"]["suppressed_pending_resources"]["vcpu"],
            8.0,
        )

    def test_recent_route_on_fresh_node_counts_as_provisional_running(self) -> None:
        now = self.frozen_now()
        heartbeat = build_heartbeat(
            job_id="job-1",
            node_id="node-1",
            active_sandboxes=0,
            node_url="http://node-1:8090",
            capabilities=("sandbox", "image-cache", "disk-quota"),
            now=now,
        )
        routing = RoutingState(
            sandboxes={
                "new-one": sandbox_route(
                    sandbox_id="new-one",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    resources=ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024),
                    created_at=(now + timedelta(seconds=1)).isoformat(),
                )
            },
            pending={},
            image_builds={},
            prepared={},
            prepared_builders={},
        )

        snapshot = build_metrics_snapshot(
            {"job-1": heartbeat},
            routing,
            [],
            heartbeat_ttl_seconds=120,
        )

        self.assertEqual(snapshot["sandboxes"]["running"], 1)
        self.assertEqual(snapshot["sandboxes"]["provisional_running_routes"], 1)
        self.assertEqual(snapshot["sandboxes"]["stale_routes"], 0)

    def test_provisioning_p95_computed_from_submit_to_first_heartbeat(self) -> None:
        now = self.frozen_now()
        events = [
            MetricEvent(
                timestamp=(now - timedelta(seconds=120)).isoformat(),
                kind="vm_submitted",
                data={"job_id": "job-1", "role": "sandbox"},
            ),
            MetricEvent(
                timestamp=(now - timedelta(seconds=15)).isoformat(),
                kind="node_first_heartbeat",
                data={"job_id": "job-1", "heartbeat_updated_at": (now - timedelta(seconds=15)).isoformat()},
            ),
        ]
        signals = build_live_scale_signals(events, ScalePolicy())
        self.assertEqual(signals.provisioning_samples, 1)
        self.assertEqual(signals.provisioning_p95_seconds, 105.0)

    def test_metrics_snapshot_does_not_embed_trace_storage(self) -> None:
        snapshot = build_metrics_snapshot(
            {},
            None,
            [],
            heartbeat_ttl_seconds=120,
        )

        self.assertNotIn("traces", snapshot)


if __name__ == "__main__":
    unittest.main()
