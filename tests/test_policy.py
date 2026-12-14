from dataclasses import replace
from datetime import timedelta
from functools import cache
import unittest


from sandboxes.models import (
    InstancePhase,
    LiveScaleSignals,
    NodeHeartbeat,
    NodeRuntimeMetrics,
    ResourceQuantity,
    SandboxDemand,
    SandboxNode,
    SandboxPlacementRequest,
    ScalePolicy,
    ProviderInstance,
    utc_now,
)
from sandboxes.policy import evaluate_scale
from sandboxes.reconcile import evaluate_builder_scale


_UNSET = object()


def node(
    job_id: str,
    *,
    state: str = "RUNNING",
    active: int = 0,
    active_image_builds: int = 0,
    fresh: bool = True,
    created_at=_UNSET,
    started_at=None,
    total_resources: ResourceQuantity | None = None,
    used_resources: ResourceQuantity | None = None,
    capabilities: tuple[str, ...] = ("disk-quota",),
    idle_since=None,
    heartbeat_updated_at=None,
    heartbeat_present: bool = True,
    inventory_complete: bool = False,
    draining: bool = False,
    admission_open: bool = True,
    runtime_metrics: NodeRuntimeMetrics | None = None,
    job_cpu: int = 2,
    job_memory_gb: int = 6,
    job_disk_gb: int | None = None,
) -> SandboxNode:
    heartbeat = None
    if heartbeat_present:
        heartbeat = NodeHeartbeat(
            node_id=f"node-{job_id}",
            job_id=job_id,
            updated_at=heartbeat_updated_at or utc_now() - timedelta(seconds=5),
            active_sandboxes=active,
            active_image_builds=active_image_builds,
            idle_since=idle_since,
            total_resources=total_resources or ResourceQuantity(),
            resources_known=total_resources is not None,
            used_resources=used_resources or ResourceQuantity(),
            capabilities=capabilities,
            draining=draining,
            admission_open=admission_open,
            inventory_complete=inventory_complete,
            runtime_metrics=runtime_metrics,
        )
    return SandboxNode(
        job=ProviderInstance(
            id=job_id,
            name=f"ucloud-sandbox-node-{job_id}",
            application_name="vm-ubuntu",
            application_version="24.04",
            product_id="cpu-amd-zen5-2-vcpu",
            product_category="cpu-amd-zen5",
            state=state,
            phase=(
                InstancePhase.RUNNING
                if state == "RUNNING"
                else InstancePhase.LOST
                if state == "SUSPENDED" and started_at is not None
                else InstancePhase.TERMINAL
                if state in {"SUCCESS", "FAILURE", "EXPIRED"}
                else InstancePhase.PROVISIONING
            ),
            created_at=utc_now() if created_at is _UNSET else created_at,
            started_at=started_at,
            cpu=job_cpu,
            memory_gb=job_memory_gb,
            disk_gb=job_disk_gb,
        ),
        heartbeat=heartbeat,
        active_sandboxes=active,
        heartbeat_fresh=fresh,
    )


def demand(**kwargs) -> SandboxDemand:
    """Build the exact placement shapes emitted by the current routing store."""

    value = SandboxDemand(**kwargs)
    if value.placement_requests or value.pending_resources == ResourceQuantity():
        return value
    resources = value.pending_resources
    count = value.pending_count or max(
        1,
        int(resources.vcpu + 0.999999),
        (resources.memory_mb + 1023) // 1024,
        (resources.disk_mb + 10_239) // 10_240,
    )
    memory_base, memory_extra = divmod(resources.memory_mb, count)
    disk_base, disk_extra = divmod(resources.disk_mb, count)
    vcpu_base = int(resources.vcpu // count)
    vcpu_remainder = resources.vcpu - vcpu_base * count
    vcpu_extra = int(vcpu_remainder)
    vcpu_fraction = vcpu_remainder - vcpu_extra
    return replace(
        value,
        placement_requests=tuple(
            SandboxPlacementRequest(
                resources=ResourceQuantity(
                    vcpu=(
                        vcpu_base
                        + int(index < vcpu_extra)
                        + (vcpu_fraction if index == vcpu_extra else 0.0)
                    ),
                    memory_mb=memory_base + int(index < memory_extra),
                    disk_mb=disk_base + int(index < disk_extra),
                )
            )
            for index in range(count)
        ),
    )


def minimum_additional_disk_bins(
    free_disk: tuple[int, ...],
    requested_disk: tuple[int, ...],
    new_node_disk: int,
) -> int:
    """Return the exact minimum new nodes using exhaustive small-model search."""

    requests = tuple(sorted(requested_disk, reverse=True))

    def feasible(extra_nodes: int) -> bool:
        initial = tuple(sorted((*free_disk, *((new_node_disk,) * extra_nodes))))

        @cache
        def place(request_index: int, remaining: tuple[int, ...]) -> bool:
            if request_index == len(requests):
                return True
            requested = requests[request_index]
            for bin_index, available in enumerate(remaining):
                if requested > available:
                    continue
                after = list(remaining)
                after[bin_index] -= requested
                if place(request_index + 1, tuple(sorted(after))):
                    return True
            return False

        return place(0, initial)

    for extra_nodes in range(len(requests) + 1):
        if feasible(extra_nodes):
            return extra_nodes
    raise AssertionError("each generated request fits a fresh node")


class ScalePolicyTests(unittest.TestCase):
    def test_storage_error_capacity_cannot_suppress_replacement(self):
        broken = node(
            "broken",
            total_resources=ResourceQuantity(vcpu=32, memory_mb=98304, disk_mb=100000),
            capabilities=("disk-quota", "storage-native-v1"),
            runtime_metrics=NodeRuntimeMetrics(
                collected_at=utc_now(),
                storage_hard_capacity_mb=100000,
                storage_error_volumes=1,
            ),
        )
        decision = evaluate_scale(
            [broken],
            demand(
                pending_resources=ResourceQuantity(
                    vcpu=1, memory_mb=1024, disk_mb=4096
                ),
                pending_count=1,
            ),
            ScalePolicy(),
        )
        self.assertEqual(decision.projected_free_resources, ResourceQuantity())
        self.assertTrue(any(action.kind == "create" for action in decision.actions))

    def test_oversized_request_is_excluded_from_create_demand(self) -> None:
        oversized = ResourceQuantity(vcpu=33, memory_mb=4096, disk_mb=8192)

        decision = evaluate_scale(
            [],
            demand(
                pending_resources=oversized,
                pending_count=1,
                placement_requests=(SandboxPlacementRequest(resources=oversized),),
            ),
            ScalePolicy(max_nodes=5, max_create_per_cycle=5),
        )

        self.assertEqual(decision.creates, 0)
        self.assertEqual(decision.desired_resources, ResourceQuantity())

    def test_cold_start_forecast_sums_memory_but_keeps_cpu_shared(
        self,
    ) -> None:
        shape = ResourceQuantity(vcpu=4, memory_mb=8192, disk_mb=4096)
        requests = tuple(SandboxPlacementRequest(resources=shape) for _ in range(64))
        decision = evaluate_scale(
            [
                node(
                    "dynamic",
                    active=64,
                    runtime_metrics=NodeRuntimeMetrics(collected_at=utc_now(),
                        memory_total_mb=98304, memory_available_mb=98304),
                    total_resources=ResourceQuantity(
                        vcpu=32,
                        memory_mb=98304,
                        disk_mb=1_449_984,
                    ),
                    used_resources=ResourceQuantity(disk_mb=64 * shape.disk_mb),
                    capabilities=("disk-quota",),
                )
            ],
            demand(
                pending_resources=ResourceQuantity(
                    vcpu=64 * shape.vcpu,
                    memory_mb=64 * shape.memory_mb,
                    disk_mb=64 * shape.disk_mb,
                ),
                placement_requests=requests,
            ),
            ScalePolicy(
                max_nodes=8,
                max_create_per_cycle=8,
            ),
        )

        self.assertEqual(decision.creates, 6)
        self.assertEqual(decision.desired_resources.vcpu, shape.vcpu)
        self.assertEqual(decision.desired_resources.memory_mb, 64 * 10240)
        self.assertEqual(
            decision.desired_resources.disk_mb,
            64 * shape.disk_mb,
        )

    def test_real_pressure_turns_retry_backlog_into_create_pipeline_nodes(
        self,
    ) -> None:
        shape = ResourceQuantity(vcpu=4, memory_mb=8192, disk_mb=4096)
        pending = 45
        decision = evaluate_scale(
            [
                node(
                    "busy-1",
                    active=8,
                    total_resources=ResourceQuantity(
                        vcpu=32,
                        memory_mb=98304,
                        disk_mb=1_449_984,
                    ),
                ),
                node(
                    "busy-2",
                    active=8,
                    total_resources=ResourceQuantity(
                        vcpu=32,
                        memory_mb=98304,
                        disk_mb=1_449_984,
                    ),
                ),
            ],
            demand(
                pending_count=pending,
                placement_requests=(
                    SandboxPlacementRequest(resources=shape, count=pending),
                ),
            ),
            ScalePolicy(
                max_nodes=6,
                max_create_per_cycle=2,
                max_provisioning_nodes=2,
                create_target_concurrency_per_node=8,
            ),
            live_signals=LiveScaleSignals(
                pressure_samples=3,
                latest_pressure_age_seconds=1,
                cpu_utilization=0.85,
            ),
        )

        self.assertEqual(decision.creates, 2)
        self.assertTrue(any("projected free resources" in action.reason for action in decision.actions))

    def test_dynamic_cpu_and_memory_are_not_theoretical_reservations(self) -> None:
        requested = ResourceQuantity(vcpu=2, memory_mb=4096, disk_mb=8192)
        decision = evaluate_scale(
            [
                node(
                    "resident-limits",
                    total_resources=ResourceQuantity(
                        vcpu=4,
                        memory_mb=8192,
                        disk_mb=16384,
                    ),
                    used_resources=ResourceQuantity(
                        vcpu=4,
                        memory_mb=8192,
                        disk_mb=8192,
                    ),
                ),
            ],
            demand(
                pending_resources=requested,
                placement_requests=(SandboxPlacementRequest(resources=requested),),
            ),
            ScalePolicy(max_nodes=3, max_create_per_cycle=1),
        )

        self.assertEqual(decision.resource_deficit, ResourceQuantity())
        self.assertEqual(decision.creates, 0)

    def test_prepared_cold_burst_forecasts_memory_before_pressure_exists(self) -> None:
        for cpus in (1, 32):
            with self.subTest(cpus=cpus):
                decision = evaluate_scale(
                    [],
                    SandboxDemand(
                        prepared_placement_requests=(
                            SandboxPlacementRequest(
                                resources=ResourceQuantity(
                                    vcpu=cpus, memory_mb=1024, disk_mb=4096
                                ),
                                count=256,
                            ),
                        )
                    ),
                    ScalePolicy(
                        max_nodes=10, max_create_per_cycle=10, max_provisioning_nodes=10
                    ),
                )
                self.assertEqual(decision.creates, 4)
                self.assertEqual(decision.desired_resources.memory_mb, 327680)

    def test_prepared_burst_accounts_for_observed_existing_guests(self) -> None:
        resources = ResourceQuantity(vcpu=32, memory_mb=98304, disk_mb=1449984)
        busy = node(
            "resident",
            active=100,
            total_resources=resources,
            runtime_metrics=NodeRuntimeMetrics(
                collected_at=utc_now(), memory_working_set_mb=55000
            ),
        )
        prepared = SandboxDemand(
            prepared_placement_requests=(
                SandboxPlacementRequest(
                    resources=ResourceQuantity(vcpu=1, memory_mb=1024, disk_mb=4096),
                    count=32,
                ),
            )
        )
        self.assertEqual(evaluate_scale([busy], prepared, ScalePolicy()).creates, 1)
        # Consumed/expired preparation stops charging hypothetical limits.
        self.assertEqual(
            evaluate_scale([busy], SandboxDemand(), ScalePolicy()).creates, 0
        )

    def test_relocation_demand_excludes_the_current_owner(self) -> None:
        requested = ResourceQuantity(disk_mb=8192)
        decision = evaluate_scale(
            [
                node(
                    "source",
                    total_resources=ResourceQuantity(
                        vcpu=4,
                        memory_mb=8192,
                        disk_mb=16384,
                    ),
                )
            ],
            demand(
                pending_resources=requested,
                placement_requests=(
                    SandboxPlacementRequest(
                        resources=requested,
                        excluded_job_ids=("source",),
                    ),
                ),
            ),
            ScalePolicy(max_nodes=2, max_create_per_cycle=1),
        )

        self.assertEqual(decision.resource_deficit, ResourceQuantity())
        self.assertEqual(decision.creates, 1)

    def test_gateway_create_saturation_amplifies_confirmed_node_pressure(self) -> None:
        decision = evaluate_scale(
            [
                node(
                    "ready", active=1,
                    runtime_metrics=NodeRuntimeMetrics(collected_at=utc_now(),
                        memory_total_mb=98304, memory_available_mb=94208),
                    total_resources=ResourceQuantity(
                        vcpu=32,
                        memory_mb=98304,
                        disk_mb=1_449_984,
                    ),
                )
            ],
            demand(
                prepared_placement_requests=(
                    SandboxPlacementRequest(
                        resources=ResourceQuantity(
                            vcpu=1,
                            memory_mb=3072,
                            disk_mb=45_312,
                        ),
                        count=24,
                    ),
                )
            ),
            ScalePolicy(max_nodes=10, max_create_per_cycle=4),
            live_signals=LiveScaleSignals(
                pressure_samples=3,
                latest_pressure_age_seconds=1,
                image_materialization_queue_utilization=1.0,
                create_pressure_samples=2,
                latest_create_pressure_age_seconds=1,
                sandbox_create_rejections=17,
                sandbox_create_limit=32,
            ),
        )

        self.assertEqual(decision.creates, 1)
        self.assertTrue(decision.create_pressure_scale_up)

    def test_gateway_create_saturation_without_node_pressure_does_not_scale(
        self,
    ) -> None:
        decision = evaluate_scale(
            [node("ready")],
            demand(),
            ScalePolicy(),
            live_signals=LiveScaleSignals(
                create_pressure_samples=10,
                latest_create_pressure_age_seconds=1,
                sandbox_create_rejections=100,
                sandbox_create_limit=32,
            ),
        )

        self.assertEqual(decision.creates, 0)
        self.assertFalse(decision.create_pressure_scale_up)

    def test_repeated_gateway_rejections_remain_bounded_by_headroom(self) -> None:
        decision = evaluate_scale(
            [node("busy-1"), node("busy-2")],
            demand(),
            ScalePolicy(
                max_nodes=6,
                max_create_per_cycle=4,
                max_provisioning_nodes=4,
                create_target_concurrency_per_node=8,
                create_pressure_max_headroom_nodes=1,
            ),
            live_signals=LiveScaleSignals(
                pressure_samples=3,
                latest_pressure_age_seconds=1,
                cpu_utilization=0.85,
                create_pressure_samples=10,
                latest_create_pressure_age_seconds=1,
                sandbox_create_rejections=896,
                sandbox_create_limit=16,
            ),
        )

        self.assertEqual(decision.creates, 0)
        self.assertTrue(decision.create_pressure_scale_up)

    def test_create_pressure_headroom_caps_overlapping_live_pressure(self) -> None:
        resources = ResourceQuantity(
            vcpu=32,
            memory_mb=98304,
            disk_mb=1_449_984,
        )
        decision = evaluate_scale(
            [
                node(
                    "busy-1",
                    active=1,
                    runtime_metrics=NodeRuntimeMetrics(collected_at=utc_now(),
                        memory_total_mb=98304, memory_available_mb=94208),
                    total_resources=resources,
                    used_resources=ResourceQuantity(vcpu=2, memory_mb=4096),
                ),
                node(
                    "busy-2",
                    active=1,
                    runtime_metrics=NodeRuntimeMetrics(collected_at=utc_now(),
                        memory_total_mb=98304, memory_available_mb=94208),
                    total_resources=resources,
                    used_resources=ResourceQuantity(vcpu=2, memory_mb=4096),
                ),
            ],
            demand(
                prepared_placement_requests=(
                    SandboxPlacementRequest(
                        resources=ResourceQuantity(
                            vcpu=1,
                            memory_mb=3072,
                            disk_mb=45_312,
                        ),
                        count=24,
                    ),
                )
            ),
            ScalePolicy(
                max_nodes=10,
                max_create_per_cycle=4,
                create_pressure_max_headroom_nodes=1,
            ),
            live_signals=LiveScaleSignals(
                pressure_samples=3,
                latest_pressure_age_seconds=1,
                image_materialization_queue_utilization=1.0,
                create_pressure_samples=2,
                latest_create_pressure_age_seconds=1,
                sandbox_create_rejections=17,
                sandbox_create_limit=32,
            ),
        )

        self.assertTrue(decision.pressure_scale_up)
        self.assertTrue(decision.create_pressure_scale_up)
        self.assertEqual(decision.creates, 1)

    def test_booting_node_exact_zero_resources_do_not_fall_back_to_estimate(
        self,
    ) -> None:
        decision = evaluate_scale(
            [
                node(
                    "booting-zero",
                    state="IN_QUEUE",
                    fresh=False,
                    total_resources=ResourceQuantity(),
                )
            ],
            demand(pending_resources=ResourceQuantity(vcpu=1)),
            ScalePolicy(max_nodes=2, max_create_per_cycle=1),
        )

        self.assertEqual(decision.projected_free_resources, ResourceQuantity())
        self.assertEqual(decision.creates, 1)

    def test_stale_heartbeat_credits_free_not_total_resources(self) -> None:
        decision = evaluate_scale(
            [
                node(
                    "stale",
                    state="RUNNING",
                    fresh=False,
                    total_resources=ResourceQuantity(
                        vcpu=16,
                        memory_mb=32768,
                        disk_mb=204800,
                    ),
                    used_resources=ResourceQuantity(
                        vcpu=32,
                        memory_mb=16384,
                        disk_mb=32768,
                    ),
                    job_cpu=16,
                    job_memory_gb=32,
                    job_disk_gb=200,
                )
            ],
            demand(pending_resources=ResourceQuantity(vcpu=1)),
            ScalePolicy(
                max_nodes=2,
                max_create_per_cycle=1,
            ),
        )

        self.assertEqual(decision.projected_free_resources.vcpu, 0)
        self.assertEqual(decision.creates, 1)

    def test_disk_demand_ignores_nodes_without_disk_quota_capability(self) -> None:
        decision = evaluate_scale(
            [
                node(
                    "1",
                    total_resources=ResourceQuantity(
                        vcpu=4,
                        memory_mb=8192,
                        disk_mb=100_000,
                    ),
                    capabilities=(),
                )
            ],
            demand(
                pending_resources=ResourceQuantity(
                    vcpu=1,
                    memory_mb=1024,
                    disk_mb=20_000,
                )
            ),
            ScalePolicy(max_nodes=5, max_create_per_cycle=5),
        )

        self.assertEqual(decision.projected_free_resources.disk_mb, 0)
        self.assertEqual(decision.resource_deficit.disk_mb, 20_000)
        self.assertEqual(decision.creates, 1)

    def test_stale_provisioning_can_use_lower_resource_credit(self) -> None:
        now = utc_now()
        decision = evaluate_scale(
            [
                node(
                    "queued",
                    state="IN_QUEUE",
                    fresh=False,
                    created_at=now - timedelta(seconds=3600),
                )
            ],
            demand(pending_resources=ResourceQuantity(vcpu=2, memory_mb=4096)),
            ScalePolicy(
                max_nodes=5,
                max_create_per_cycle=5,
                max_provisioning_nodes=2,
                provisioning_capacity_weight=1.0,
                stale_provisioning_after_seconds=60,
                stale_provisioning_capacity_weight=0.25,
            ),
            now=now,
        )

        self.assertEqual(decision.projected_free_resources.vcpu, 0.5)
        self.assertEqual(decision.creates, 1)

    def test_counted_prepared_shapes_are_not_added_to_their_reported_total(
        self,
    ) -> None:
        shape = ResourceQuantity(vcpu=32, memory_mb=98_304, disk_mb=1_449_984)
        decision = evaluate_scale(
            [],
            SandboxDemand(
                prepared_placement_requests=(
                    SandboxPlacementRequest(resources=shape, count=2),
                ),
            ),
            ScalePolicy(max_nodes=10, max_create_per_cycle=10),
        )

        self.assertEqual(
            decision.desired_resources,
            ResourceQuantity(
                vcpu=32,
                memory_mb=196_608,
                disk_mb=2_899_968,
            ),
        )
        self.assertEqual(decision.creates, 2)

    def test_exact_zero_heartbeat_capacity_does_not_fall_back_to_job_shape(
        self,
    ) -> None:
        decision = evaluate_scale(
            [node("zero", total_resources=ResourceQuantity())],
            demand(
                prepared_placement_requests=(
                    SandboxPlacementRequest(resources=ResourceQuantity(vcpu=1)),
                )
            ),
            ScalePolicy(max_nodes=2, max_create_per_cycle=1),
        )

        self.assertEqual(decision.projected_free_resources, ResourceQuantity())
        self.assertEqual(decision.creates, 1)

    def test_live_pressure_explains_exhausted_operator_worker_cap(self):
        capacity = ResourceQuantity(vcpu=32, memory_mb=98304, disk_mb=2000000)
        workers = [node(str(i), active=85, total_resources=capacity) for i in range(6)]
        decision = evaluate_scale(
            workers,
            demand(),
            ScalePolicy(max_nodes=6),
            now=utc_now(),
            live_signals=LiveScaleSignals(
                pressure_samples=3,
                latest_pressure_age_seconds=2,
                io_psi_full_avg10=15,
            ),
        )
        self.assertTrue(decision.pressure_scale_up)
        self.assertEqual(decision.creates, 0)
        self.assertIn(
            "cannot create for live pressure: max_nodes=6 reached", decision.reasons
        )

    def test_builder_backlog_scales_beyond_one_node(self) -> None:
        decision = evaluate_builder_scale(
            [node("busy", active_image_builds=4)],
            pending_builds=12,
            policy=ScalePolicy(max_create_per_cycle=4),
            max_builder_nodes=4,
        )
        self.assertEqual(decision.creates, 3)
        queued = evaluate_builder_scale(
            [node("busy", active_image_builds=16)],
            pending_builds=0,
            policy=ScalePolicy(max_create_per_cycle=4),
            max_builder_nodes=4,
        )
        self.assertEqual(queued.creates, 3)

    def test_prepared_builder_count_scales_builder_pool(self) -> None:
        decision = evaluate_builder_scale(
            [],
            pending_builds=0,
            prepared_builders=2,
            policy=ScalePolicy(max_create_per_cycle=2),
            max_builder_nodes=2,
        )

        self.assertEqual(decision.creates, 2)

    def test_active_image_build_prevents_builder_scale_down(self) -> None:
        now = utc_now()
        decision = evaluate_builder_scale(
            [
                node(
                    "builder-1",
                    active_image_builds=1,
                    total_resources=ResourceQuantity(vcpu=16, memory_mb=32768),
                    idle_since=now - timedelta(seconds=3600),
                )
            ],
            pending_builds=0,
            prepared_builders=0,
            policy=ScalePolicy(
                max_stop_per_cycle=1, builder_scale_down_idle_seconds=60
            ),
            max_builder_nodes=1,
            now=now,
        )

        self.assertEqual(decision.stops, ())

    def test_excess_idle_builders_scale_down_while_other_builders_are_busy(
        self,
    ) -> None:
        now = utc_now()
        builders = [
            node("busy-1", active_image_builds=2),
            node("busy-2", active_image_builds=2),
            node("idle-recent", idle_since=now - timedelta(seconds=30)),
            node("idle-older", idle_since=now - timedelta(seconds=900)),
            node("idle-oldest", idle_since=now - timedelta(seconds=3600)),
        ]
        # 4 active builds => desired_nodes=1, total_nodes=5 => excess=4; stop longest-idle first.
        decision = evaluate_builder_scale(
            builders,
            pending_builds=0,
            prepared_builders=0,
            policy=ScalePolicy(
                max_stop_per_cycle=2, builder_scale_down_idle_seconds=300
            ),
            max_builder_nodes=8,
            now=now,
        )
        self.assertEqual(decision.creates, 0)
        self.assertEqual(decision.stops, ("idle-oldest", "idle-older"))

        # Prepared builders raise desired_nodes to 4, so only 1 excess builder may stop.
        capped = evaluate_builder_scale(
            builders,
            pending_builds=0,
            prepared_builders=4,
            policy=ScalePolicy(
                max_stop_per_cycle=2, builder_scale_down_idle_seconds=300
            ),
            max_builder_nodes=8,
            now=now,
        )
        self.assertEqual(capped.stops, ("idle-oldest",))

    def test_builder_cap_reports_unmet_prepared_demand(self) -> None:
        for cap in (0, 1):
            with self.subTest(cap=cap):
                decision = evaluate_builder_scale(
                    [node("builder-1", active_image_builds=4)],
                    pending_builds=5,
                    prepared_builders=16,
                    policy=ScalePolicy(),
                    max_builder_nodes=cap,
                )
                self.assertEqual(decision.creates, 0)
                self.assertIn(
                    f"builder demand requests 16 node(s), capped by max_builder_nodes={cap}",
                    decision.reasons,
                )


if __name__ == "__main__":
    unittest.main()
