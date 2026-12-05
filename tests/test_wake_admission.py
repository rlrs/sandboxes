"""Wake reservation contracts exercised without an HTTP handler."""

from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tests.test_control_plane import _sandbox_route
from sandboxes.models import NodeHeartbeat, ResourceQuantity, utc_now
from sandboxes.routing import wake_pending_demand_id
from sandboxes.wake_admission import WakeAdmission
from sandboxes.routing import RoutingUnavailable
from tests.support import routing_store_for

TEST_TIER = "contract"


class WakeAdmissionTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.store = routing_store_for(self, Path(temporary.name) / "routes.sqlite")
        self.owner = NodeHeartbeat(
            node_id="node",
            job_id="job",
            node_url="http://node",
            deployment_id="test",
            updated_at=utc_now(),
            active_sandboxes=0,
            capabilities=("sandbox",),
        )
        self.routes = [
            self.store.upsert_sandbox(
                _sandbox_route(
                    sandbox_id=f"sandbox-{index}",
                    node_id="node",
                    job_id="job",
                    node_url="http://node",
                    state="parked",
                    resources=ResourceQuantity(vcpu=1, memory_mb=1024, disk_mb=2048),
                    spec={"parkable": True, "managed_process": True},
                )
            )
            for index in range(3)
        ]
        self.reads = []
        self.demands = []
        self.before_commit = None
        self.admission = WakeAdmission(
            self.store,
            read_owner=self.read_owner,
            read_placement=self.read_placement,
            can_admit=self.can_admit,
            heartbeat_ttl_seconds=30,
        )

    def read_owner(self, job_id):
        self.reads.append(("owner", job_id))
        return self.owner

    def read_placement(self, owner):
        self.reads.append(("placement", owner.job_id))
        return [
            self.store.get_sandbox_readonly(route.sandbox_id) for route in self.routes
        ]

    def can_admit(self, owner, occupants, resources):
        active_mb = sum(
            route.resources.memory_mb for route in occupants if route.state == "waking"
        )
        self.demands.append(active_mb)
        if self.before_commit is not None:
            callback, self.before_commit = self.before_commit, None
            callback()
        return active_mb + resources.memory_mb <= 2048

    def test_duplicate_wakes_share_reservation_and_project_capacity_once(self):
        results = self.admission.reserve_batch(
            [self.routes[0], self.routes[0], *self.routes[1:]]
        )
        self.assertEqual(
            [row.route.state if row.route else None for row in results],
            ["waking", "waking", "waking", None],
        )
        self.assertEqual(self.demands, [0, 1024, 2048])
        self.assertEqual(self.reads, [("owner", "job"), ("placement", "job")])
        self.assertEqual(results[0].route, results[1].route)
        self.assertEqual(
            [
                self.store.get_sandbox_readonly(row.sandbox_id).state
                for row in self.routes
            ],
            ["waking", "waking", "parked"],
        )

    def test_owner_state_and_request_identity_must_still_be_eligible(self):
        for changes in (
            {"draining": True},
            {"admission_open": False},
            {"capabilities": ()},
            {"updated_at": utc_now() - timedelta(seconds=60)},
        ):
            with self.subTest(changes=changes):
                original = self.owner
                self.owner = replace(original, **changes)
                self.assertIsNone(
                    self.admission.reserve_batch([self.routes[0]])[0].route
                )
                self.owner = original
        for changes in (
            {"generation": 2},
            {"node_id": "other"},
            {"create_operation_id": "other"},
            {"spec_hash": "b" * 64},
        ):
            with self.subTest(changes=changes):
                self.assertIsNone(
                    self.admission.reserve_batch([replace(self.routes[0], **changes)])[
                        0
                    ].route
                )
        self.assertEqual(self.demands, [])

    def test_detaching_route_excludes_local_reservation_without_consuming_capacity(
        self,
    ):
        route = self.routes[0]
        self.store.upsert_sandbox(
            replace(
                route,
                worker_state="detaching",
                storage_schema="storage-native-v1",
                snapshot_manifest_digest="sha256:" + "a" * 64,
                snapshot_repository="snapshots",
                snapshot_tag="detaching-snap",
                storage_snapshot={
                    "publication": {
                        "manifest_digest": "sha256:" + "a" * 64,
                        "repository": "snapshots",
                        "tag": "detaching-snap",
                    }
                },
            )
        )
        results = self.admission.reserve_batch(self.routes)
        self.assertIsNone(results[0].route)
        self.assertEqual([row.route.state for row in results[1:]], ["waking", "waking"])
        self.assertEqual(self.demands, [0, 1024])
        self.assertEqual(
            self.store.get_sandbox_readonly(route.sandbox_id).state, "parked"
        )

    def test_delete_racing_inventory_read_is_fenced_by_atomic_commit(self):
        route = self.routes[0]
        self.store.upsert_pending_with_demand(
            wake_pending_demand_id(route.sandbox_id), route.resources
        )
        self.before_commit = lambda: self.store.upsert_sandbox(
            replace(route, state="deleting", delete_operation_id="delete")
        )
        result = self.admission.reserve_batch([route])[0]
        self.assertIsNone(result.route)
        self.assertEqual(
            self.store.get_sandbox_readonly(route.sandbox_id).state, "deleting"
        )
        with self.store._connect() as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM pending").fetchone()[0], 1
            )

    def test_failed_batch_commit_leaves_all_routes_and_demand_unchanged(self):
        for route in self.routes:
            self.store.upsert_pending_with_demand(
                wake_pending_demand_id(route.sandbox_id), route.resources
            )
        with self.store._transaction() as connection:
            connection.execute("""CREATE FUNCTION fail_batch() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.sandbox_id = 'sandbox-1' AND NEW.state = 'waking' THEN
                        RAISE EXCEPTION 'injected batch failure';
                    END IF;
                    RETURN NEW;
                END $$""")
            connection.execute("""CREATE TRIGGER fail_batch BEFORE UPDATE ON sandboxes
                FOR EACH ROW EXECUTE FUNCTION fail_batch()""")
        with self.assertRaises(RoutingUnavailable):
            self.admission.reserve_batch(self.routes)
        self.assertEqual(
            [
                self.store.get_sandbox_readonly(row.sandbox_id).state
                for row in self.routes
            ],
            ["parked"] * 3,
        )
        with self.store._connect() as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM pending").fetchone()[0], 3
            )

    def test_single_reservation_reobserves_completed_wake_and_rejects_deleted_route(
        self,
    ):
        route = self.routes[0]
        waking = self.admission.reserve_current(route)
        self.assertEqual(waking.state, "waking")
        self.assertEqual(self.admission.reserve_current(route), waking)
        self.store.upsert_sandbox(
            replace(waking, state="deleting", delete_operation_id="delete")
        )
        self.assertIsNone(self.admission.reserve_current(route))

    def test_single_reservation_cannot_return_replacement_incarnation_after_cas_loss(
        self,
    ):
        route = self.routes[0]
        for changes in (
            {"generation": route.generation + 1},
            {"create_operation_id": "replacement"},
            {"spec_hash": "b" * 64},
        ):
            with self.subTest(changes=changes):
                replacement = replace(route, state="running", **changes)
                self.store.delete_sandbox(route.sandbox_id)
                replacement = self.store.upsert_sandbox(replacement)
                self.assertIsNone(self.admission.reserve_current(route))
                self.assertEqual(
                    self.store.get_sandbox_readonly(route.sandbox_id), replacement
                )
        deleting = replace(route, state="running", delete_operation_id="delete")
        self.store.delete_sandbox(route.sandbox_id)
        self.store.upsert_sandbox(deleting)
        self.assertIsNone(self.admission.reserve_current(route))
