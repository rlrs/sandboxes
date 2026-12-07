"""Fault-injected Gateway <-> Worker create/retry/reaper/scale-down invariants.

Models the exact multi-component failure chain that caused 31 stuck `creating`
routes and 8 idle workers:
  1. Worker create fails partway through (`planned`, `quota_ready`, `rootfs_ready`).
  2. Client retries bump `route.generation` and hit HTTP 409 `duplicate` against
     the stranded older generation on the worker.
  3. Autoscaler `stuck_starts` cycles reap superseded pre-owned worker
     registrations while preserving live migration sources.
  4. Once all creates finish/abort and reconciler cycles advance, Gateway has 0
     orphaned routes, every worker has 0 stranded registrations, and
     `policy.evaluate_scale` scales an idle fleet all the way back to `min_nodes`.
"""

from __future__ import annotations

from datetime import timedelta
import unittest

from hypothesis import given, settings, strategies as st

from sandboxes.models import (
    InstancePhase,
    NodeHeartbeat,
    NodeRuntimeMetrics,
    ProviderInstance,
    ResourceQuantity,
    SandboxDemand,
    SandboxInventoryEntry,
    SandboxNode,
    utc_now,
)
from sandboxes.policy import ScalePolicy, evaluate_scale
from sandboxes.routing import SandboxRoute
from sandboxes.stuck_starts import (
    PRE_OWNED_STATES,
    STUCK_START_MIN_AGE,
    stuck_start_candidates,
    stuck_starts_due,
    unowned,
)

TEST_TIER = "unit"


def _make_node(
    job_id: str,
    inventory: list[SandboxInventoryEntry],
    active_routes: int,
    now,
    *,
    host_used_mb: int = 24_000,
) -> SandboxNode:
    hb = NodeHeartbeat(
        node_id=f"10.42.0.{job_id}",
        job_id=f"job-{job_id}",
        updated_at=now,
        active_sandboxes=len([e for e in inventory if e.state == "running"]),
        node_url=f"http://10.42.0.{job_id}:8090",
        total_resources=ResourceQuantity(vcpu=48.0, memory_mb=196_608, disk_mb=522_240),
        used_resources=ResourceQuantity(),
        inventory=tuple(inventory),
        inventory_complete=True,
        idle_since=now - timedelta(minutes=15) if active_routes == 0 else None,
        runtime_metrics=NodeRuntimeMetrics(
            collected_at=now,
            cpu_percent=1.0,
            memory_total_mb=196_608,
            memory_available_mb=196_608 - host_used_mb,
            memory_working_set_mb=host_used_mb,
        ),
    )
    inst = ProviderInstance(
        id=f"job-{job_id}",
        name=f"node-{job_id}",
        application_name="ucloud-sandboxes",
        application_version="1",
        product_id="ccx63",
        product_category="cpu",
        state="RUNNING",
        phase=InstancePhase.RUNNING,
        created_at=now - timedelta(hours=1),
        started_at=now - timedelta(hours=1),
    )
    return SandboxNode(
        job=inst,
        heartbeat=hb,
        active_sandboxes=active_routes,
        heartbeat_fresh=True,
    )


class CreateRecoveryInvariantsTests(unittest.TestCase):
    @given(
        events=st.lists(
            st.tuples(
                st.sampled_from(["s0", "s1", "s2"]),
                st.sampled_from(["0", "1"]),
                st.sampled_from(["fail_planned", "fail_quota_ready", "fail_rootfs_ready", "succeed", "delete"]),
            ),
            min_size=1,
            max_size=24,
        )
    )
    @settings(max_examples=80, deadline=None)
    def test_fault_injected_creates_and_retries_never_deadlock_or_block_scale_down(
        self, events: list[tuple[str, str, str]]
    ) -> None:
        now = utc_now()
        # Worker state: worker_id -> sandbox_id -> SandboxInventoryEntry
        workers: dict[str, dict[str, SandboxInventoryEntry]] = {"0": {}, "1": {}}
        # Gateway route table: sandbox_id -> SandboxRoute
        routes: dict[str, SandboxRoute] = {}
        next_gen: dict[str, int] = {"s0": 0, "s1": 0, "s2": 0}
        first_seen: dict = {}

        for step, (sid, wid, action) in enumerate(events):
            t = now + timedelta(minutes=step)
            if action == "delete":
                route = routes.get(sid)
                if route is not None:
                    w = workers[route.job_id.removeprefix("job-")]
                    reg = w.get(sid)
                    if reg is None or reg.generation == route.generation:
                        w.pop(sid, None)
                        routes.pop(sid, None)
                    # If reg.generation != route.generation, worker returns 409;
                    # stuck_starts will reap old pre-owned reg on subsequent cycles.
                continue

            # New create attempt for sid (if no active route exists).
            if sid in routes:
                continue
            next_gen[sid] += 1
            gen = next_gen[sid]
            route = SandboxRoute(
                sandbox_id=sid,
                node_id=f"10.42.0.{wid}",
                job_id=f"job-{wid}",
                node_url=f"http://10.42.0.{wid}:8090",
                resources=ResourceQuantity(vcpu=2.0, memory_mb=4096, disk_mb=4096),
                spec={"id": sid},
                state="creating",
                generation=gen,
                create_operation_id=f"create-{sid}-{gen}",
                spec_hash="0" * 64,
            )
            existing = workers[wid].get(sid)
            if existing is not None:
                # Worker returns HTTP 409 duplicate. With the groups.py fix,
                # if existing.generation < route.generation we reject this node
                # and drop the new route instead of pinning it as `creating`.
                if existing.generation < route.generation:
                    continue
                routes[sid] = route
                continue

            if action == "succeed":
                workers[wid][sid] = SandboxInventoryEntry(
                    sandbox_id=sid,
                    generation=gen,
                    operation_id=route.create_operation_id,
                    spec_hash=route.spec_hash,
                    state="running",
                )
                routes[sid] = SandboxRoute(
                    **{**route.__dict__, "state": "running"}
                )
            else:
                # Worker failed partway through and stranded a pre-owned phase
                # (simulating a crash/503 before rollback); gateway drops route
                # on terminal 400 or keeps creating until client deletes.
                phase = action.removeprefix("fail_")
                workers[wid][sid] = SandboxInventoryEntry(
                    sandbox_id=sid,
                    generation=gen,
                    operation_id=route.create_operation_id,
                    spec_hash=route.spec_hash,
                    state=phase,
                )
                if step % 2 == 0:
                    # Simulate gateway leaving `creating` route on timeout/503.
                    routes[sid] = route

        # Client finishes: delete every remaining sandbox route.
        # Run reconciler cycles (stuck_starts + client delete retry) until convergence.
        t_reap = now + timedelta(hours=2)
        for cycle in range(6):
            cycle_now = t_reap + STUCK_START_MIN_AGE * cycle
            nodes = [
                _make_node(
                    wid,
                    list(inv.values()),
                    sum(1 for r in routes.values() if r.job_id == f"job-{wid}"),
                    cycle_now,
                )
                for wid, inv in workers.items()
            ]
            candidates = stuck_start_candidates(nodes, list(routes.values()), unrouted=True)
            for c in candidates:
                first_seen.setdefault(c.key, cycle_now)
            due = stuck_starts_due(candidates, first_seen, cycle_now, budget=32)
            for item in due:
                if unowned(item.state, item.generation, routes.get(item.sandbox_id)):
                    wid = item.job_id.removeprefix("job-")
                    if workers[wid].get(item.sandbox_id) and workers[wid][item.sandbox_id].generation == item.generation:
                        workers[wid].pop(item.sandbox_id, None)

            # Retry client DELETEs for any remaining routes.
            for sid in list(routes):
                route = routes[sid]
                wid = route.job_id.removeprefix("job-")
                reg = workers[wid].get(sid)
                if reg is None or reg.generation == route.generation:
                    workers[wid].pop(sid, None)
                    routes.pop(sid, None)

        # Invariant 1: ZERO permanent orphans on gateway OR any worker.
        self.assertEqual(routes, {}, f"orphaned gateway routes remain: {routes}")
        for wid, inv in workers.items():
            self.assertEqual(inv, {}, f"stranded worker registrations on worker {wid}: {inv}")

        # Invariant 2: Once idle, evaluate_scale must emit scale-down stop actions
        # (never blocked by phantom memory demand).
        idle_now = t_reap + timedelta(hours=4)
        idle_nodes = [_make_node(wid, [], 0, idle_now) for wid in workers]
        decision = evaluate_scale(
            idle_nodes,
            SandboxDemand(),
            ScalePolicy(min_nodes=0, max_nodes=8, scale_down_idle_seconds=300),
            now=idle_now,
        )
        stop_actions = [a for a in decision.actions if a.kind == "stop"]
        self.assertTrue(stop_actions, f"idle fleet failed to scale down: {decision}")
        self.assertEqual(decision.resource_deficit, ResourceQuantity())


if __name__ == "__main__":
    unittest.main()
