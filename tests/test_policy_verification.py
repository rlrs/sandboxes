"""VF-4: Property-based and closed-loop formal verification of autoscaler & drain safety (P7).

Verifies `sandboxes.policy.evaluate_scale` and `plan_soft_drain` across randomized
fleet topologies, resource deficits, live pressure signals, retiring/unreachable hosts,
soft-drained hosts, and multi-cycle closed-loop churn using explicit `now` timestamps:

- **P7a (Occupied-Node Preservation):** Never stops any node with active sandboxes,
  active image builds, or active sandbox creates.
- **P7b (Stop Uniqueness, Budgets, and Idle Eligibility):** Never stops duplicate
  `job_id`s, never exceeds `max_stop_per_cycle`, and never stops a healthy ready node
  before `effective_scale_down_idle_seconds`.
- **P7c (Create Caps, Provisioning Caps, and No Thrashing):** Never exceeds
  `max_create_per_cycle`, `max_nodes`, or `max_provisioning_nodes`; never combines
  creates (or unmet demand) with discretionary idle scale-down; never drops below
  `min_nodes` via discretionary idle scale-down.
- **P7d (Soft-Drain Exclusivity & Demand Release):** `soft_drain_job_id` is never
  simultaneously cleared or stopped, and non-retiring soft-drain is released before
  buying new capacity for demand it can satisfy.
- **P7e (Closed-Loop Convergence Under Churn):** Under burst demand followed by drain,
  the fleet absorbs demand within `max_nodes`, protects all occupied nodes, and
  converges cleanly back to `min_nodes`.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import unittest

from hypothesis import given, settings, strategies as st

from sandboxes.models import (
    InstancePhase,
    LiveScaleSignals,
    NodeHeartbeat,
    NodeRuntimeMetrics,
    ProviderInstance,
    ResourceQuantity,
    SOFT_DRAIN_LABEL,
    SandboxDemand,
    SandboxNode,
    SandboxPlacementRequest,
    ScalePolicy,
    retiring_reason,
)
from sandboxes.policy import evaluate_scale, unreachable_node_stop_ready

TEST_TIER = "unit"

T0 = datetime(2026, 10, 18, 12, 0, tzinfo=timezone.utc)


def make_node(
    job_id: str,
    *,
    now: datetime = T0,
    phase: InstancePhase = InstancePhase.RUNNING,
    active_sandboxes: int = 0,
    active_image_builds: int = 0,
    active_sandbox_creates: int = 0,
    fresh: bool = True,
    heartbeat_present: bool = True,
    idle_age_seconds: int | None = 900,
    created_age_seconds: int = 1800,
    total_vcpu: float = 8.0,
    total_mem_mb: int = 16_384,
    total_disk_mb: int = 65_536,
    used_vcpu: float = 0.0,
    used_mem_mb: int = 0,
    used_disk_mb: int = 0,
    soft_drained: bool = False,
    draining: bool = False,
    admission_open: bool = True,
    cpu_check_ms: float | None = None,
) -> SandboxNode:
    state = (
        "RUNNING"
        if phase is InstancePhase.RUNNING
        else "PENDING"
        if phase is InstancePhase.PROVISIONING
        else "SUSPENDED"
    )
    created_at = now - timedelta(seconds=created_age_seconds)
    started_at = (
        now - timedelta(seconds=max(0, created_age_seconds - 60))
        if phase is InstancePhase.RUNNING
        else None
    )
    heartbeat = None
    if heartbeat_present:
        hb_age = 5 if fresh else 3600
        idle_since = (
            now - timedelta(seconds=idle_age_seconds)
            if (
                idle_age_seconds is not None
                and active_sandboxes == 0
                and active_image_builds == 0
                and active_sandbox_creates == 0
            )
            else None
        )
        labels = {SOFT_DRAIN_LABEL: "true"} if soft_drained else {}
        rt_metrics = (
            NodeRuntimeMetrics(
                collected_at=now - timedelta(seconds=hb_age),
                cpu_check_ms=cpu_check_ms,
            )
            if cpu_check_ms is not None
            else None
        )
        heartbeat = NodeHeartbeat(
            node_id=f"node-{job_id}",
            job_id=job_id,
            updated_at=now - timedelta(seconds=hb_age),
            active_sandboxes=active_sandboxes,
            active_image_builds=active_image_builds,
            active_sandbox_creates=active_sandbox_creates,
            idle_since=idle_since,
            draining=draining,
            admission_open=admission_open,
            total_resources=ResourceQuantity(
                vcpu=total_vcpu, memory_mb=total_mem_mb, disk_mb=total_disk_mb
            ),
            resources_known=True,
            used_resources=ResourceQuantity(
                vcpu=min(used_vcpu, total_vcpu),
                memory_mb=min(used_mem_mb, total_mem_mb),
                disk_mb=min(used_disk_mb, total_disk_mb),
            ),
            capabilities=("sandbox", "disk-quota"),
            labels=labels,
            inventory_complete=True,
            runtime_metrics=rt_metrics,
        )
    return SandboxNode(
        job=ProviderInstance(
            id=job_id,
            name=f"worker-{job_id}",
            application_name="vm-ubuntu",
            application_version="24.04",
            product_id="cpu-std-8",
            product_category="cpu",
            state=state,
            phase=phase,
            cpu=int(total_vcpu),
            memory_gb=max(1, total_mem_mb // 1024),
            created_at=created_at,
            started_at=started_at,
        ),
        heartbeat=heartbeat,
        active_sandboxes=active_sandboxes if heartbeat_present else 0,
        heartbeat_fresh=heartbeat_present and fresh,
    )


@st.composite
def node_strategy(draw: st.DrawFn, idx: int) -> SandboxNode:
    phase = draw(
        st.sampled_from([
            InstancePhase.RUNNING,
            InstancePhase.RUNNING,
            InstancePhase.RUNNING,
            InstancePhase.PROVISIONING,
        ])
    )
    if phase is InstancePhase.PROVISIONING:
        return make_node(
            f"job-{idx}",
            phase=InstancePhase.PROVISIONING,
            heartbeat_present=False,
            created_age_seconds=draw(st.integers(min_value=10, max_value=900)),
        )
    heartbeat_present = draw(st.booleans())
    fresh = draw(st.booleans()) if heartbeat_present else False
    active_sandboxes = draw(st.sampled_from([0, 0, 1, 2, 4]))
    active_image_builds = draw(st.sampled_from([0, 0, 0, 1]))
    active_sandbox_creates = draw(st.sampled_from([0, 0, 0, 1]))
    idle_age = (
        draw(st.sampled_from([0, 30, 180, 600, 1800, None]))
        if active_sandboxes == 0 and active_image_builds == 0 and active_sandbox_creates == 0
        else None
    )
    used_vcpu = float(active_sandboxes) * 2.0
    used_mem = active_sandboxes * 2048
    used_disk = active_sandboxes * 4096
    soft_drained = draw(st.sampled_from([False, False, False, True]))
    draining = draw(st.sampled_from([False, False, False, True]))
    cpu_check_ms = draw(st.sampled_from([None, None, 20.0, 800.0]))
    return make_node(
        f"job-{idx}",
        phase=InstancePhase.RUNNING,
        active_sandboxes=active_sandboxes,
        active_image_builds=active_image_builds,
        active_sandbox_creates=active_sandbox_creates,
        fresh=fresh,
        heartbeat_present=heartbeat_present,
        idle_age_seconds=idle_age,
        created_age_seconds=draw(st.integers(min_value=120, max_value=7200)),
        used_vcpu=used_vcpu,
        used_mem_mb=used_mem,
        used_disk_mb=used_disk,
        soft_drained=soft_drained,
        draining=draining,
        cpu_check_ms=cpu_check_ms,
    )


@st.composite
def fleet_scenario_strategy(
    draw: st.DrawFn,
) -> tuple[list[SandboxNode], SandboxDemand, ScalePolicy, LiveScaleSignals | None]:
    n_nodes = draw(st.integers(min_value=0, max_value=8))
    nodes = [draw(node_strategy(i)) for i in range(n_nodes)]
    min_nodes = draw(st.integers(min_value=0, max_value=3))
    max_nodes = draw(st.integers(min_value=max(1, min_nodes), max_value=10))
    policy = ScalePolicy(
        min_nodes=min_nodes,
        max_nodes=max_nodes,
        max_create_per_cycle=draw(st.integers(min_value=1, max_value=4)),
        max_stop_per_cycle=draw(st.integers(min_value=1, max_value=3)),
        max_provisioning_nodes=draw(st.integers(min_value=0, max_value=4)),
        scale_down_idle_seconds=draw(st.sampled_from([60, 300, 600])),
        unreachable_stop_after_seconds=600,
        stale_provisioning_after_seconds=900,
        max_cpu_check_ms=draw(st.sampled_from([0, 200])),
        default_node_resources=ResourceQuantity(vcpu=8.0, memory_mb=16_384, disk_mb=65_536),
        warm_resources=ResourceQuantity(
            vcpu=draw(st.sampled_from([0.0, 2.0])),
            memory_mb=draw(st.sampled_from([0, 2048])),
            disk_mb=draw(st.sampled_from([0, 4096])),
        ),
        live_pressure_enabled=draw(st.booleans()),
        create_pressure_enabled=draw(st.booleans()),
    )
    pending_count = draw(st.sampled_from([0, 0, 1, 3, 6]))
    placement_requests = (
        (
            SandboxPlacementRequest(
                resources=ResourceQuantity(vcpu=2.0, memory_mb=2048, disk_mb=4096),
                count=pending_count,
            ),
        )
        if pending_count > 0
        else ()
    )
    demand = SandboxDemand(
        pending_count=pending_count,
        pending_resources=ResourceQuantity(
            vcpu=2.0 * pending_count,
            memory_mb=2048 * pending_count,
            disk_mb=4096 * pending_count,
        ),
        oldest_pending_seconds=draw(st.sampled_from([0, 15, 120])) if pending_count else 0,
        oldest_capacity_pending_seconds=draw(st.sampled_from([0, 15, 120])) if pending_count else 0,
        placement_requests=placement_requests,
    )
    use_signals = draw(st.booleans())
    signals = (
        LiveScaleSignals(
            cpu_utilization=draw(st.sampled_from([None, 0.2, 0.92])),
            memory_utilization=draw(st.sampled_from([None, 0.3, 0.91])),
            pressure_samples=draw(st.sampled_from([0, 1, 5])),
            latest_pressure_age_seconds=draw(st.sampled_from([None, 10, 600])),
            latest_observation_age_seconds=draw(st.sampled_from([None, 5, 300])),
            latest_schedule_age_seconds=draw(st.sampled_from([None, 10, 1200])),
            create_pressure_samples=draw(st.sampled_from([0, 3])),
            latest_create_pressure_age_seconds=draw(st.sampled_from([None, 10, 600])),
            sandbox_create_limit=draw(st.sampled_from([0, 8])),
            sandbox_create_rejections=draw(st.sampled_from([0, 3])),
            provisioning_p95_seconds=draw(st.sampled_from([None, 120.0])),
        )
        if use_signals
        else None
    )
    return nodes, demand, policy, signals


class PolicyFormalVerificationTests(unittest.TestCase):
    @settings(max_examples=200, deadline=None)
    @given(scenario=fleet_scenario_strategy())
    def test_p7_autoscaler_and_drain_safety_invariants(
        self,
        scenario: tuple[list[SandboxNode], SandboxDemand, ScalePolicy, LiveScaleSignals | None],
    ) -> None:
        nodes, demand, policy, signals = scenario
        decision = evaluate_scale(nodes, demand, policy, now=T0, live_signals=signals)

        nodes_by_id = {n.job_id: n for n in nodes}
        created_total = sum(a.count for a in decision.actions if a.kind == "create")
        stop_actions = [a for a in decision.actions if a.kind == "stop"]
        stopped_ids: list[str] = [jid for a in stop_actions for jid in a.job_ids]

        # P7b: Stop uniqueness and per-cycle budget
        self.assertEqual(
            len(stopped_ids),
            len(set(stopped_ids)),
            f"duplicate job_id in stop actions: {stopped_ids}",
        )
        self.assertLessEqual(
            len(stopped_ids),
            policy.max_stop_per_cycle,
            f"stop count {len(stopped_ids)} exceeded max_stop_per_cycle={policy.max_stop_per_cycle}",
        )

        # Classify mandatory vs discretionary stops and verify P7a/P7b on EVERY stopped node
        discretionary_stops: list[str] = []
        for jid in stopped_ids:
            node = nodes_by_id[jid]
            hb = node.heartbeat
            # P7a: NEVER stop an occupied node!
            if hb is not None:
                self.assertEqual(
                    hb.active_sandboxes,
                    0,
                    f"P7a VIOLATION: stopped occupied node {jid} with active_sandboxes={hb.active_sandboxes}",
                )
                self.assertEqual(
                    hb.active_image_builds,
                    0,
                    f"P7a VIOLATION: stopped node {jid} with active_image_builds={hb.active_image_builds}",
                )
                self.assertEqual(
                    hb.active_sandbox_creates,
                    0,
                    f"P7a VIOLATION: stopped node {jid} with active_sandbox_creates={hb.active_sandbox_creates}",
                )
            is_unreachable = unreachable_node_stop_ready(node, policy, now=T0)
            is_retiring = (
                node.heartbeat_fresh
                and node.is_idle
                and retiring_reason(node.heartbeat, T0, max_cpu_check_ms=policy.max_cpu_check_ms) is not None
            )
            if not is_unreachable and not is_retiring:
                discretionary_stops.append(jid)
                # P7b: Healthy discretionary scale-down MUST be fresh, idle, and past idle timeout!
                self.assertTrue(node.heartbeat_fresh, f"discretionary stop on stale node {jid}")
                self.assertTrue(node.is_idle, f"discretionary stop on non-idle node {jid}")
                assert hb is not None and hb.idle_since is not None
                idle_elapsed = (T0 - hb.idle_since).total_seconds()
                self.assertGreaterEqual(
                    idle_elapsed,
                    decision.effective_scale_down_idle_seconds,
                    f"P7b VIOLATION: stopped {jid} after only {idle_elapsed}s < {decision.effective_scale_down_idle_seconds}s",
                )

        # P7c: Strict create caps & no simultaneous create + discretionary idle scale-down
        available_pool_nodes = max(0, decision.total_nodes - decision.unreachable_nodes)
        self.assertLessEqual(created_total, policy.max_create_per_cycle)
        if created_total > 0:
            self.assertLessEqual(
                available_pool_nodes + created_total,
                policy.max_nodes,
                f"P7c VIOLATION: {available_pool_nodes} + {created_total} > max_nodes={policy.max_nodes}",
            )
            if policy.max_provisioning_nodes > 0:
                self.assertLessEqual(
                    decision.provisioning_nodes + created_total,
                    policy.max_provisioning_nodes,
                    "P7c VIOLATION: exceeded max_provisioning_nodes",
                )
            self.assertEqual(
                discretionary_stops,
                [],
                f"P7c THRASHING VIOLATION: created {created_total} while stopping idle {discretionary_stops}",
            )

        # P7c: Discretionary scale-down never drops total_nodes below min_nodes
        if decision.total_nodes >= policy.min_nodes:
            self.assertGreaterEqual(
                decision.total_nodes - len(discretionary_stops),
                policy.min_nodes,
                f"P7c VIOLATION: discretionary stops dropped {decision.total_nodes} below min_nodes={policy.min_nodes}",
            )

        # P7d: Soft-drain exclusivity (never simultaneously cleared; newly selected node is never stopped)
        if decision.soft_drain_job_id:
            self.assertIn(decision.soft_drain_job_id, nodes_by_id)
            self.assertNotIn(decision.soft_drain_job_id, decision.soft_drain_clear_job_ids)
            if decision.soft_drain_selected:
                self.assertNotIn(decision.soft_drain_job_id, stopped_ids)

    def test_p7d_soft_drain_releases_before_buying_new_node(self) -> None:
        """If a non-retiring soft-drained node can satisfy incoming demand, release it instead of creating."""
        policy = ScalePolicy(
            min_nodes=1,
            max_nodes=5,
            max_create_per_cycle=2,
            max_stop_per_cycle=1,
            scale_down_idle_seconds=300,
            default_node_resources=ResourceQuantity(vcpu=8.0, memory_mb=16_384, disk_mb=65_536),
        )
        nodes = [
            make_node("busy-1", active_sandboxes=4, used_vcpu=8.0, used_mem_mb=16_384, used_disk_mb=32_768),
            make_node("drained-2", active_sandboxes=0, soft_drained=True, idle_age_seconds=60),
        ]
        demand = SandboxDemand(
            pending_count=1,
            pending_resources=ResourceQuantity(vcpu=2.0, memory_mb=2048, disk_mb=4096),
            placement_requests=(
                SandboxPlacementRequest(
                    resources=ResourceQuantity(vcpu=2.0, memory_mb=2048, disk_mb=4096),
                    count=1,
                ),
            ),
        )
        decision = evaluate_scale(nodes, demand, policy, now=T0)
        self.assertEqual(decision.soft_drain_job_id, "")
        self.assertIn("drained-2", decision.soft_drain_clear_job_ids)
        self.assertEqual(sum(a.count for a in decision.actions if a.kind == "create"), 0)

    def test_p7e_closed_loop_burst_and_drain_convergence(self) -> None:
        """Closed-loop multi-step simulation: burst scales up within max_nodes,
        never stops occupied nodes, and drains cleanly back to min_nodes."""
        policy = ScalePolicy(
            min_nodes=1,
            max_nodes=4,
            max_create_per_cycle=2,
            max_stop_per_cycle=1,
            max_provisioning_nodes=2,
            scale_down_idle_seconds=300,
            default_node_resources=ResourceQuantity(vcpu=8.0, memory_mb=16_384, disk_mb=65_536),
            warm_resources=ResourceQuantity(),
            live_pressure_enabled=False,
            create_pressure_enabled=False,
        )
        # Track minimal simulated nodes: (job_id, phase, active, boot_step, idle_since)
        now = T0
        next_id = 1
        fleet: list[SandboxNode] = [
            make_node("job-0", now=now, active_sandboxes=0, idle_age_seconds=600)
        ]

        # Phase 1: Sustained burst of 12 sandboxes (each 2 vCPU / 2 GB -> needs 3 nodes of 8 vCPU)
        unplaced = 12
        for _step in range(10):
            now += timedelta(seconds=60)
            # Promote provisioning nodes to running after 1 step; pack unplaced sandboxes onto ready nodes
            updated: list[SandboxNode] = []
            for n in fleet:
                if n.job.phase is InstancePhase.PROVISIONING:
                    updated.append(make_node(n.job_id, now=now, active_sandboxes=0, idle_age_seconds=0))
                else:
                    hb = n.heartbeat
                    assert hb is not None
                    updated.append(
                        replace(
                            n,
                            heartbeat=replace(hb, updated_at=now - timedelta(seconds=5)),
                            heartbeat_fresh=True,
                        )
                    )
            fleet = updated
            # Schedule pending sandboxes onto any ready node with free vCPU slots (4 per node)
            packed: list[SandboxNode] = []
            for n in fleet:
                hb = n.heartbeat
                if n.job.phase is InstancePhase.RUNNING and hb is not None and unplaced > 0:
                    free_slots = max(0, 4 - hb.active_sandboxes)
                    add = min(free_slots, unplaced)
                    if add > 0:
                        unplaced -= add
                        new_active = hb.active_sandboxes + add
                        hb = replace(
                            hb,
                            active_sandboxes=new_active,
                            used_resources=ResourceQuantity(
                                vcpu=2.0 * new_active,
                                memory_mb=2048 * new_active,
                                disk_mb=16_384 * new_active,
                            ),
                            idle_since=None,
                        )
                        n = replace(n, heartbeat=hb)
                packed.append(n)
            fleet = packed

            demand = SandboxDemand(
                pending_count=unplaced,
                pending_resources=ResourceQuantity(
                    vcpu=2.0 * unplaced, memory_mb=2048 * unplaced, disk_mb=16_384 * unplaced
                ),
                placement_requests=(
                    (
                        SandboxPlacementRequest(
                            resources=ResourceQuantity(vcpu=2.0, memory_mb=2048, disk_mb=16_384),
                            count=unplaced,
                        ),
                    )
                    if unplaced > 0
                    else ()
                ),
            )
            decision = evaluate_scale(fleet, demand, policy, now=now)
            for action in decision.actions:
                if action.kind == "create":
                    for _ in range(action.count):
                        fleet.append(
                            make_node(
                                f"job-{next_id}",
                                now=now,
                                phase=InstancePhase.PROVISIONING,
                                heartbeat_present=False,
                                created_age_seconds=1,
                            )
                        )
                        next_id += 1
                elif action.kind == "stop":
                    stop_set = set(action.job_ids)
                    for n in fleet:
                        if n.job_id in stop_set and n.heartbeat is not None:
                            self.assertEqual(n.heartbeat.active_sandboxes, 0)
                    fleet = [n for n in fleet if n.job_id not in stop_set]
            self.assertLessEqual(len(fleet), policy.max_nodes)

        self.assertEqual(unplaced, 0, "fleet failed to absorb burst demand")
        self.assertGreaterEqual(len(fleet), 3)

        # Phase 2: All sandboxes finish -> fleet must converge cleanly back to min_nodes=1!
        fleet = [
            make_node(n.job_id, now=now, active_sandboxes=0, idle_age_seconds=0)
            for n in fleet
        ]
        empty_demand = SandboxDemand()
        for _step in range(12):
            now += timedelta(seconds=120)
            fleet = [
                replace(
                    n,
                    heartbeat=replace(n.heartbeat, updated_at=now - timedelta(seconds=5)),
                    heartbeat_fresh=True,
                )
                for n in fleet
                if n.heartbeat is not None
            ]
            decision = evaluate_scale(fleet, empty_demand, policy, now=now)
            self.assertEqual(sum(a.count for a in decision.actions if a.kind == "create"), 0)
            stop_set = {jid for a in decision.actions if a.kind == "stop" for jid in a.job_ids}
            fleet = [n for n in fleet if n.job_id not in stop_set]

        self.assertEqual(len(fleet), policy.min_nodes, "fleet failed to converge back to min_nodes")


if __name__ == "__main__":
    unittest.main()
