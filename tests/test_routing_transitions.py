"""Pure decision and invariant tests for routing state transitions.

These exercise the functional core extracted from ``RoutingStore`` directly
on plain inputs (and Hypothesis strategies) without PostgreSQL or wall clocks.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
import unittest

from hypothesis import given, strategies as st

from sandboxes.models import ResourceQuantity, SandboxInventoryEntry
from sandboxes.routing import (
    ProgramRequestState,
    SandboxOwnerLossDisposition,
    SandboxRoute,
    SandboxRouteConflictError,
    route_with_inventory_snapshot,
    sandbox_owner_loss_disposition,
)
from sandboxes.routing_transitions import (
    PROGRAM_STATE_RANK,
    classify_absent_node_routes,
    plan_node_epoch_retirement,
    plan_observed_route_updates,
    plan_sandbox_state_transition,
    project_program_request_transition,
    validate_program_transition_args,
    validate_sandbox_state_transition_args,
)

TEST_TIER = "unit"

_SPEC_HASH = "a" * 64
_T0 = "2026-10-18T00:00:00+00:00"
_T1 = "2026-10-18T00:01:00+00:00"
_T2 = "2026-10-18T00:02:00+00:00"


def _route(
    sandbox_id: str = "sbx-1",
    *,
    state: str = "running",
    generation: int = 1,
    node_id: str = "node-1",
    job_id: str = "job-1",
    node_url: str = "http://node-1:8090",
    node_epoch: str = "boot-1",
    activity_epoch: int = 5,
    worker_state: str = "attached",
    delete_operation_id: str = "",
    updated_at: str = _T0,
    snapshot_manifest_digest: str = "",
    snapshot_repository: str = "",
    snapshot_tag: str = "",
    storage_schema: str = "",
    storage_snapshot: dict | None = None,
) -> SandboxRoute:
    return SandboxRoute(
        sandbox_id=sandbox_id,
        node_id=node_id,
        job_id=job_id,
        node_url=node_url,
        resources=ResourceQuantity(vcpu=2.0, memory_mb=2048, disk_mb=4096),
        spec={"id": sandbox_id, "image": "ubuntu:24.04"},
        state=state,
        generation=generation,
        create_operation_id="op-1",
        spec_hash=_SPEC_HASH,
        node_epoch=node_epoch,
        activity_epoch=activity_epoch,
        worker_state=worker_state,
        delete_operation_id=delete_operation_id,
        storage_schema=storage_schema,
        snapshot_manifest_digest=snapshot_manifest_digest,
        snapshot_repository=snapshot_repository,
        snapshot_tag=snapshot_tag,
        storage_snapshot=storage_snapshot or {},
        created_at=_T0,
        updated_at=updated_at,
    )


def _portable_parked_route(sandbox_id: str = "sbx-parked", **kwargs) -> SandboxRoute:
    return _route(
        sandbox_id,
        state="parked",
        storage_schema="storage-native-v1",
        snapshot_manifest_digest="sha256:" + "b" * 64,
        snapshot_repository="ucloud/sandboxes",
        snapshot_tag="snap-1",
        storage_snapshot={
            "schema": "storage-native-v1",
            "bucket": "snapshots",
            "manifest_key": "m/key",
        },
        **kwargs,
    )


def _same_incarnation(left: SandboxRoute, right: SandboxRoute) -> bool:
    return (
        left.node_id == right.node_id
        and left.job_id == right.job_id
        and left.node_url.rstrip("/") == right.node_url.rstrip("/")
        and left.generation == right.generation
        and left.create_operation_id == right.create_operation_id
        and left.spec_hash == right.spec_hash
    )


def _route_update_is_current(
    existing: SandboxRoute, candidate: SandboxRoute, *, allow_node_epoch_adoption: bool = False
) -> bool:
    if not _same_incarnation(existing, candidate):
        return False
    if existing.node_epoch and candidate.node_epoch:
        if existing.node_epoch != candidate.node_epoch:
            return allow_node_epoch_adoption
        return candidate.activity_epoch >= existing.activity_epoch
    return True


class ProgramTransitionTests(unittest.TestCase):
    def test_validate_rejects_blank_ids_and_unknown_state(self) -> None:
        with self.assertRaises(ValueError):
            validate_program_transition_args(
                request_id=" ", rollout_id="r-1", state="model_wait"
            )
        with self.assertRaises(ValueError):
            validate_program_transition_args(
                request_id="req-1", rollout_id="r-1", state="bogus"
            )

    def test_monotonic_rank_and_idempotency(self) -> None:
        route = _route()
        first = project_program_request_transition(
            None,
            route,
            request_id="req-1",
            rollout_id="rollout-1",
            state="model_wait",
            transition_at=_T0,
            state_cls=ProgramRequestState,
            conflict_error_cls=SandboxRouteConflictError,
        )
        self.assertTrue(first.changed)
        self.assertEqual(first.state.state, "model_wait")
        self.assertEqual(first.state.accepted_at, _T0)

        replay = project_program_request_transition(
            first.state,
            route,
            request_id="req-1",
            rollout_id="rollout-1",
            state="model_wait",
            transition_at=_T1,
            state_cls=ProgramRequestState,
            conflict_error_cls=SandboxRouteConflictError,
        )
        self.assertFalse(replay.changed)
        self.assertEqual(replay.state, first.state)

        advanced = project_program_request_transition(
            first.state,
            route,
            request_id="req-1",
            rollout_id="rollout-1",
            state="waking",
            transition_at=_T1,
            state_cls=ProgramRequestState,
            conflict_error_cls=SandboxRouteConflictError,
        )
        self.assertTrue(advanced.changed)
        self.assertEqual(advanced.state.state, "waking")
        self.assertEqual(advanced.state.wake_started_at, _T1)

        # Older state cannot regress a newer state.
        regressed = project_program_request_transition(
            advanced.state,
            route,
            request_id="req-1",
            rollout_id="rollout-1",
            state="model_wait",
            transition_at=_T2,
            state_cls=ProgramRequestState,
            conflict_error_cls=SandboxRouteConflictError,
        )
        self.assertEqual(regressed.state.state, "waking")
        self.assertFalse(regressed.changed)

    def test_conflict_when_request_belongs_to_other_generation(self) -> None:
        route1 = _route(generation=1)
        route2 = _route(generation=2)
        first = project_program_request_transition(
            None,
            route1,
            request_id="req-1",
            rollout_id="rollout-1",
            state="model_wait",
            transition_at=_T0,
            state_cls=ProgramRequestState,
            conflict_error_cls=SandboxRouteConflictError,
        )
        with self.assertRaises(SandboxRouteConflictError):
            project_program_request_transition(
                first.state,
                route2,
                request_id="req-1",
                rollout_id="rollout-1",
                state="waking",
                transition_at=_T1,
                state_cls=ProgramRequestState,
                conflict_error_cls=SandboxRouteConflictError,
            )

    @given(
        states=st.lists(
            st.sampled_from(tuple(PROGRAM_STATE_RANK.keys())),
            min_size=1,
            max_size=10,
        )
    )
    def test_program_state_rank_never_decreases(self, states: list[str]) -> None:
        route = _route()
        current = None
        best_rank = 0
        for idx, next_state in enumerate(states):
            result = project_program_request_transition(
                current,
                route,
                request_id="req-prop",
                rollout_id="rollout-prop",
                state=next_state,
                transition_at=f"2026-10-18T00:00:{idx:02d}+00:00",
                state_cls=ProgramRequestState,
                conflict_error_cls=SandboxRouteConflictError,
            )
            current = result.state
            rank = PROGRAM_STATE_RANK[current.state]
            self.assertGreaterEqual(rank, best_rank)
            best_rank = rank


class LifecycleStateTransitionTests(unittest.TestCase):
    def test_lifecycle_proof_must_postdate_route_and_match_boot(self) -> None:
        route = _route(state="running", node_epoch="boot-1", activity_epoch=5)
        proof_stale = validate_sandbox_state_transition_args(
            expected_states=("running",),
            state="parked",
            node_epoch="boot-1",
            activity_epoch=5,
        )
        self.assertIsNone(
            plan_sandbox_state_transition(
                route,
                route,
                proof_stale,
                same_incarnation=_same_incarnation,
                updated_at=_T1,
            )
        )

        proof_wrong_boot = validate_sandbox_state_transition_args(
            expected_states=("running",),
            state="parked",
            node_epoch="boot-2",
            activity_epoch=10,
        )
        self.assertIsNone(
            plan_sandbox_state_transition(
                route,
                route,
                proof_wrong_boot,
                same_incarnation=_same_incarnation,
                updated_at=_T1,
            )
        )

        proof_ok = validate_sandbox_state_transition_args(
            expected_states=("running",),
            state="parked",
            node_epoch="boot-1",
            activity_epoch=6,
        )
        updated = plan_sandbox_state_transition(
            route,
            route,
            proof_ok,
            same_incarnation=_same_incarnation,
            updated_at=_T1,
        )
        self.assertIsNotNone(updated)
        assert updated is not None
        self.assertEqual(updated.state, "parked")
        self.assertEqual(updated.activity_epoch, 6)

        # Pending delete blocks lifecycle transitions.
        deleting = replace(route, delete_operation_id="del-1")
        self.assertIsNone(
            plan_sandbox_state_transition(
                deleting,
                route,
                proof_ok,
                same_incarnation=_same_incarnation,
                updated_at=_T1,
            )
        )


class NodeReconciliationTests(unittest.TestCase):
    def test_watermark_only_observation_uses_touched_ids_not_full_write(self) -> None:
        existing = _route("sbx-1", state="running", activity_epoch=5)
        entry = SandboxInventoryEntry(
            sandbox_id="sbx-1",
            generation=1,
            operation_id="op-1",
            spec_hash=_SPEC_HASH,
            state="running",
            resources=existing.resources,
        )
        plan = plan_observed_route_updates(
            {"sbx-1": existing},
            (entry,),
            node_id="node-1",
            job_id="job-1",
            node_url="http://node-1:8090",
            observed_at=_T1,
            node_epoch="boot-1",
            activity_epoch=9,
            route_with_inventory_snapshot=route_with_inventory_snapshot,
            route_update_is_current=_route_update_is_current,
        )
        self.assertEqual(plan.writes, ())
        self.assertEqual(plan.touched_ids, frozenset({"sbx-1"}))
        self.assertEqual(plan.accepted_ids, frozenset({"sbx-1"}))

    def test_absent_routes_preserve_creating_and_other_epochs(self) -> None:
        creating = _route("sbx-creating", state="creating", activity_epoch=1)
        other_boot = _route("sbx-other-boot", state="running", node_epoch="boot-old")
        newer_activity = _route("sbx-newer", state="running", activity_epoch=10)
        gone_running = _route("sbx-gone", state="running", activity_epoch=5)
        gone_portable = _portable_parked_route("sbx-portable", activity_epoch=5)

        plan = classify_absent_node_routes(
            (creating, other_boot, newer_activity, gone_running, gone_portable),
            reported_ids=set(),
            inventory_complete=True,
            node_epoch="boot-1",
            activity_epoch=6,
            observed_at_dt=datetime(2026, 10, 18, 0, 1, tzinfo=timezone.utc),
            owner_loss_disposition=sandbox_owner_loss_disposition,
            recover_detached_value=SandboxOwnerLossDisposition.RECOVER_DETACHED,
        )
        self.assertEqual([r.sandbox_id for r in plan.detach], ["sbx-portable"])
        self.assertEqual([r.sandbox_id for r in plan.delete], ["sbx-gone"])


class EpochRetirementTests(unittest.TestCase):
    def test_reboot_readopts_parked_detaches_portable_keeps_deletes_loses_running(
        self,
    ) -> None:
        running = _route("sbx-run", state="running", node_epoch="boot-1")
        parked_local = _route("sbx-park-local", state="parked", node_epoch="boot-1")
        parked_portable = _portable_parked_route("sbx-park-port", node_epoch="boot-1")
        deleting = _route(
            "sbx-del",
            state="running",
            node_epoch="boot-1",
            delete_operation_id="del-op",
        )
        new_boot = _route("sbx-new", state="running", node_epoch="boot-2")

        inventory = (
            SandboxInventoryEntry(
                sandbox_id="sbx-park-local",
                generation=1,
                operation_id="op-1",
                spec_hash=_SPEC_HASH,
                state="parked",
                resources=parked_local.resources,
            ),
        )
        plan = plan_node_epoch_retirement(
            (running, parked_local, parked_portable, deleting, new_boot),
            ("boot-1",),
            node_epoch="boot-2",
            activity_epoch=3,
            inventory=inventory,
            observed_at=_T1,
            owner_loss_disposition=sandbox_owner_loss_disposition,
            terminal_delete_value=SandboxOwnerLossDisposition.TERMINAL_DELETE,
            recover_detached_value=SandboxOwnerLossDisposition.RECOVER_DETACHED,
        )
        self.assertEqual([r.sandbox_id for r in plan.pending_deletes], ["sbx-del"])
        self.assertEqual([r.sandbox_id for r in plan.readopted_routes], ["sbx-park-local"])
        self.assertEqual(plan.readopted_routes[0].node_epoch, "boot-2")
        self.assertEqual(plan.readopted_routes[0].activity_epoch, 3)
        self.assertEqual([r.sandbox_id for r in plan.detach_routes], ["sbx-park-port"])
        self.assertEqual([r.sandbox_id for r in plan.lost_routes], ["sbx-run"])


if __name__ == "__main__":
    unittest.main()
