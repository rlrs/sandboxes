"""VF-2 Cross-language trace-replay contract tests.

Replays the adversarial boundary traces verified by the exhaustive Rust
distributed protocol model checker (`runtime/noded/tests/distributed_protocol_verify.rs`)
directly against the production Python Gateway and S3 GC transition cores:
- `sandboxes.routing.route_update_is_current`, `is_portable_parked_route`,
  `sandbox_owner_loss_disposition`
- `sandboxes.routing_transitions.plan_sandbox_state_transition`,
  `plan_observed_route_updates`, `classify_absent_node_routes`,
  `plan_node_epoch_retirement`
- `sandboxes.lifecycle_commit.LifecycleFence`
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
import unittest

from sandboxes.lifecycle_commit import LifecycleFence
from sandboxes.models import NodeHeartbeat, ResourceQuantity, SandboxInventoryEntry
from sandboxes.routing import (
    SandboxOwnerLossDisposition,
    SandboxRoute,
    is_portable_parked_route,
    route_update_is_current,
    route_with_inventory_snapshot,
    sandbox_owner_loss_disposition,
)
from sandboxes.routing_transitions import (
    classify_absent_node_routes,
    plan_node_epoch_retirement,
    plan_observed_route_updates,
    plan_sandbox_state_transition,
    validate_sandbox_state_transition_args,
)

TEST_TIER = "unit"

SPEC_HASH = "a" * 64
T0 = "2026-10-18T00:00:00+00:00"
T1 = "2026-10-18T00:01:00+00:00"


def make_route(
    sandbox_id: str = "sbx-1",
    *,
    state: str = "running",
    generation: int = 1,
    node_id: str = "worker-a",
    job_id: str = "job-a",
    node_url: str = "http://worker-a:8090",
    node_epoch: str = "boot-1",
    activity_epoch: int = 2,
    worker_state: str = "attached",
    delete_operation_id: str = "",
    portable: bool = False,
) -> SandboxRoute:
    extra: dict[str, object] = {}
    if portable:
        extra = {
            "storage_schema": "storage-native-v1",
            "snapshot_manifest_digest": "sha256:" + "b" * 64,
            "snapshot_repository": "bucket/prefix",
            "snapshot_tag": "snap-1",
            "storage_snapshot": {
                "schema": "storage-native-v1",
                "bucket": "bucket",
                "manifest_key": "prefix/manifests/b.json",
            },
        }
    return SandboxRoute(
        sandbox_id=sandbox_id,
        node_id=node_id,
        job_id=job_id,
        node_url=node_url,
        resources=ResourceQuantity(vcpu=2.0, memory_mb=2048, disk_mb=4096),
        spec={"id": sandbox_id, "image": "ubuntu:24.04"},
        state=state,
        generation=generation,
        create_operation_id="create-op-1",
        spec_hash=SPEC_HASH,
        node_epoch=node_epoch,
        activity_epoch=activity_epoch,
        worker_state=worker_state,
        delete_operation_id=delete_operation_id,
        created_at=T0,
        updated_at=T0,
        **extra,
    )


def make_heartbeat(
    *,
    node_id: str = "worker-a",
    job_id: str = "job-a",
    node_url: str = "http://worker-a:8090",
    node_epoch: str = "boot-1",
    activity_epoch: int = 2,
) -> NodeHeartbeat:
    return NodeHeartbeat(
        node_id=node_id,
        job_id=job_id,
        updated_at=T0,
        active_sandboxes=1,
        active_image_builds=0,
        node_url=node_url,
        node_epoch=node_epoch,
        activity_epoch=activity_epoch,
    )


class DistributedProtocolTraceContractTest(unittest.TestCase):
    """Replays VF-2 adversarial protocol traces against real Python cores."""

    def test_p1_trace_same_epoch_parked_heartbeat_never_regresses_waking_route(self) -> None:
        """Replays the 11-step VF-2 P1 split-brain counterexample end-to-end.

        1. Route is `waking` on Worker A `(boot-1, activity_epoch=2)` with a portable snapshot.
        2. A delayed pre-wake heartbeat `(boot-1, activity_epoch=2, state="parked")` arrives.
           `plan_observed_route_updates` MUST reject it so `route.state` stays `"waking"`.
        3. Worker A reboots to `boot-2` with `gen=1` now `"running"`.
        4. `plan_node_epoch_retirement` classifies the `"waking"` route as `lost_routes`
           (NOT `detach_routes`), preventing split-brain migration onto Worker B.
        5. Conversely, a strictly newer `(boot-1, activity_epoch=3, state="parked")`
           rollback observation IS accepted.
        """
        waking_route = make_route(
            state="waking",
            node_epoch="boot-1",
            activity_epoch=2,
            portable=True,
        )
        stale_parked_obs = SandboxInventoryEntry(
            sandbox_id="sbx-1",
            generation=1,
            operation_id="create-op-1",
            spec_hash=SPEC_HASH,
            state="parked",
        )

        # Step 2: Delayed same-epoch parked heartbeat MUST be rejected!
        stale_updates = plan_observed_route_updates(
            {"sbx-1": waking_route},
            (stale_parked_obs,),
            node_id="worker-a",
            job_id="job-a",
            node_url="http://worker-a:8090",
            observed_at=T1,
            node_epoch="boot-1",
            activity_epoch=2,
            route_with_inventory_snapshot=route_with_inventory_snapshot,
            route_update_is_current=route_update_is_current,
        )
        self.assertEqual(stale_updates.writes, ())
        self.assertEqual(stale_updates.accepted_ids, frozenset())

        # Step 4: Reboot retirement sees `waking` route + `running` new-boot inventory -> LOST (never detached!).
        running_on_boot2 = SandboxInventoryEntry(
            sandbox_id="sbx-1",
            generation=1,
            operation_id="create-op-1",
            spec_hash=SPEC_HASH,
            state="running",
        )
        retirement = plan_node_epoch_retirement(
            (waking_route,),
            retired_node_epochs=("boot-1",),
            node_epoch="boot-2",
            activity_epoch=3,
            inventory=(running_on_boot2,),
            observed_at=T1,
            owner_loss_disposition=sandbox_owner_loss_disposition,
            terminal_delete_value=SandboxOwnerLossDisposition.TERMINAL_DELETE,
            recover_detached_value=SandboxOwnerLossDisposition.RECOVER_DETACHED,
        )
        self.assertEqual(retirement.detach_routes, ())
        self.assertEqual(retirement.readopted_routes, ())
        self.assertEqual(retirement.lost_routes, (waking_route,))

        # Step 5: A strictly newer activity_epoch=3 rollback to `parked` IS accepted!
        fresh_rollback = plan_observed_route_updates(
            {"sbx-1": waking_route},
            (stale_parked_obs,),
            node_id="worker-a",
            job_id="job-a",
            node_url="http://worker-a:8090",
            observed_at=T1,
            node_epoch="boot-1",
            activity_epoch=3,
            route_with_inventory_snapshot=route_with_inventory_snapshot,
            route_update_is_current=route_update_is_current,
        )
        self.assertEqual(len(fresh_rollback.writes), 1)
        self.assertEqual(fresh_rollback.writes[0].state, "parked")
        self.assertEqual(fresh_rollback.writes[0].activity_epoch, 3)

    def test_p1_trace_only_parked_portable_route_is_detachable_on_owner_loss(self) -> None:
        """Matches VF-2 `negative_proof_detaching_waking_route_triggers_p1_split_brain`."""
        parked = make_route(state="parked", portable=True)
        waking = make_route(state="waking", portable=True)
        running = make_route(state="running", portable=True)

        self.assertTrue(is_portable_parked_route(parked))
        self.assertEqual(
            sandbox_owner_loss_disposition(parked),
            SandboxOwnerLossDisposition.RECOVER_DETACHED,
        )
        self.assertFalse(is_portable_parked_route(waking))
        self.assertEqual(
            sandbox_owner_loss_disposition(waking),
            SandboxOwnerLossDisposition.TERMINAL_REPLACE,
        )
        self.assertFalse(is_portable_parked_route(running))
        self.assertEqual(
            sandbox_owner_loss_disposition(running),
            SandboxOwnerLossDisposition.TERMINAL_REPLACE,
        )

    def test_p2_trace_lifecycle_fence_and_delete_pending_block_stale_receipts(self) -> None:
        """Matches VF-2 `negative_proof_weakened_lifecycle_fence_triggers_p2_delete_violation`."""
        route = make_route(state="running", node_epoch="boot-1", activity_epoch=3)
        hb = make_heartbeat(node_epoch="boot-1", activity_epoch=4)

        # Stale activity_epoch (<= route.activity_epoch) rejected.
        with self.assertRaises(ValueError):
            LifecycleFence.validate(route, {"node_epoch": "boot-1", "activity_epoch": 3}, hb)
        # Predating accepted heartbeat (< heartbeat.activity_epoch) rejected.
        with self.assertRaises(ValueError):
            LifecycleFence.validate(route, {"node_epoch": "boot-1", "activity_epoch": 3}, hb)
        # Mismatched boot_epoch (after reboot) rejected.
        with self.assertRaises(ValueError):
            LifecycleFence.validate(route, {"node_epoch": "boot-2", "activity_epoch": 5}, hb)
        # Valid strictly newer same-boot receipt accepted.
        fence = LifecycleFence.validate(route, {"node_epoch": "boot-1", "activity_epoch": 5}, hb)
        self.assertEqual(fence, LifecycleFence(node_epoch="boot-1", activity_epoch=5))

        # Once delete_operation_id is set (`delete_pending`), NO lifecycle commit may mutate route!
        deleting_route = replace(route, delete_operation_id="del-op-1")
        args = validate_sandbox_state_transition_args(
            expected_states={"running", "waking", "parked"},
            state="parked",
            node_epoch="boot-1",
            activity_epoch=5,
        )
        self.assertIsNone(
            plan_sandbox_state_transition(
                deleting_route,
                route,
                args,
                updated_at=T1,
                same_incarnation=lambda a, b: (
                    a.sandbox_id == b.sandbox_id and a.generation == b.generation
                ),
            )
        )

        # And on reboot retirement, delete_pending settles into `pending_deletes` (never detached/readopted).
        retirement = plan_node_epoch_retirement(
            (deleting_route,),
            retired_node_epochs=("boot-1",),
            node_epoch="boot-2",
            activity_epoch=1,
            inventory=(),
            observed_at=T1,
            owner_loss_disposition=sandbox_owner_loss_disposition,
            terminal_delete_value=SandboxOwnerLossDisposition.TERMINAL_DELETE,
            recover_detached_value=SandboxOwnerLossDisposition.RECOVER_DETACHED,
        )
        self.assertEqual(retirement.pending_deletes, (deleting_route,))
        self.assertEqual(retirement.readopted_routes, ())
        self.assertEqual(retirement.detach_routes, ())

    def test_p2_trace_tombstone_non_resurrection_and_generation_isolation(self) -> None:
        """Stale heartbeats for deleted or older generations never resurrect routes."""
        gen1_obs = SandboxInventoryEntry(
            sandbox_id="sbx-1",
            generation=1,
            operation_id="create-op-1",
            spec_hash=SPEC_HASH,
            state="running",
        )
        # Tombstone (route absent): stale gen-1 heartbeat produces zero writes.
        after_delete = plan_observed_route_updates(
            {},
            (gen1_obs,),
            node_id="worker-a",
            job_id="job-a",
            node_url="http://worker-a:8090",
            observed_at=T1,
            node_epoch="boot-1",
            activity_epoch=5,
            route_with_inventory_snapshot=route_with_inventory_snapshot,
            route_update_is_current=route_update_is_current,
        )
        self.assertEqual(after_delete.writes, ())
        self.assertEqual(after_delete.accepted_ids, frozenset())

        # Newer gen-2 route exists: stale gen-1 heartbeat is ignored.
        gen2_route = make_route(generation=2, node_id="worker-b", job_id="job-b", node_url="http://worker-b:8090")
        with_gen2 = plan_observed_route_updates(
            {"sbx-1": gen2_route},
            (gen1_obs,),
            node_id="worker-a",
            job_id="job-a",
            node_url="http://worker-a:8090",
            observed_at=T1,
            node_epoch="boot-1",
            activity_epoch=5,
            route_with_inventory_snapshot=route_with_inventory_snapshot,
            route_update_is_current=route_update_is_current,
        )
        self.assertEqual(with_gen2.writes, ())
        self.assertEqual(with_gen2.accepted_ids, frozenset())

    def test_reboot_readoption_and_eviction_detach_trace(self) -> None:
        """Matches VF-2 reboot re-adoption vs cold-eviction detach for cross-worker migration."""
        parked_local = make_route(state="parked", node_epoch="boot-1", activity_epoch=2, portable=True)
        parked_obs = SandboxInventoryEntry(
            sandbox_id="sbx-1",
            generation=1,
            operation_id="create-op-1",
            spec_hash=SPEC_HASH,
            state="parked",
        )
        # Durable parked sandbox present after reboot -> re-adopted on boot-2!
        retirement = plan_node_epoch_retirement(
            (parked_local,),
            retired_node_epochs=("boot-1",),
            node_epoch="boot-2",
            activity_epoch=1,
            inventory=(parked_obs,),
            observed_at=T1,
            owner_loss_disposition=sandbox_owner_loss_disposition,
            terminal_delete_value=SandboxOwnerLossDisposition.TERMINAL_DELETE,
            recover_detached_value=SandboxOwnerLossDisposition.RECOVER_DETACHED,
        )
        self.assertEqual(len(retirement.readopted_routes), 1)
        self.assertEqual(retirement.readopted_routes[0].node_epoch, "boot-2")
        self.assertEqual(retirement.readopted_routes[0].state, "parked")
        self.assertEqual(retirement.detach_routes, ())

        # Evicted portable parked sandbox absent from same-boot inventory -> detached for migration!
        non_portable = make_route(sandbox_id="sbx-2", state="running", node_epoch="boot-2", activity_epoch=1, portable=False)
        absences = classify_absent_node_routes(
            (retirement.readopted_routes[0], non_portable),
            reported_ids=frozenset(),
            inventory_complete=True,
            node_epoch="boot-2",
            activity_epoch=2,
            observed_at_dt=datetime(2026, 10, 18, 0, 5, tzinfo=timezone.utc),
            owner_loss_disposition=sandbox_owner_loss_disposition,
            recover_detached_value=SandboxOwnerLossDisposition.RECOVER_DETACHED,
        )
        self.assertEqual(absences.detach, (retirement.readopted_routes[0],))
        self.assertEqual(absences.delete, (non_portable,))


if __name__ == "__main__":
    unittest.main()
