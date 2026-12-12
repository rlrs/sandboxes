from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stdout
from dataclasses import replace
from datetime import datetime, timedelta
from tempfile import TemporaryDirectory
from pathlib import Path
import io
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from uuid import uuid4

from sandboxes import cli
from sandboxes.config import DeploymentConfig
from sandboxes.shared_control.__main__ import main as shared_control_main
from sandboxes.routing import open_routing_store
from sandboxes.shared_control.routing_repository import init_routing_authority
from sandboxes.models import ResourceQuantity, utc_now
from sandboxes.managed_process import ManagedProcessRecord
from tests.support import (
    POSTGRES_DSN,
    POSTGRES_SKIP_REASON,
    create_routing_file,
    drop_postgres_schema,
    drop_routing_schema,
    postgres_routing_file,
    reopen_routing_store,
    routing_store_for,
)
from sandboxes.routing import (
    ExecRoute,
    PENDING_DEMAND_TTL_SECONDS,
    PendingSandboxDemand,
    RoutingState,
    RoutingStore,
    SandboxRoute,
    SandboxRouteAllocation,
    SandboxRouteConflictError,
    sandbox_demand_from_routing_state,
)
from sandboxes.routing import RoutingUnavailable

TEST_TIER = "contract"


def sandbox_route(**values: object) -> SandboxRoute:
    values.setdefault("resources", ResourceQuantity())
    values.setdefault("spec", {"id": values.get("sandbox_id")})
    values.setdefault("state", "unknown")
    values.setdefault("generation", 1)
    values.setdefault("create_operation_id", "create-test-route")
    values.setdefault("spec_hash", "a" * 64)
    return SandboxRoute(**values)  # type: ignore[arg-type]


def sandbox_allocation(**values: object) -> SandboxRouteAllocation:
    values.setdefault("resources", ResourceQuantity())
    values.setdefault("spec", {"id": values.get("sandbox_id")})
    return SandboxRouteAllocation(**values)  # type: ignore[arg-type]


@contextmanager
def routing_store(test: unittest.TestCase) -> Iterator[RoutingStore]:
    with TemporaryDirectory() as raw_dir:
        yield routing_store_for(test, Path(raw_dir) / "routes.sqlite")


def allocate_sandbox_create(
    store: RoutingStore,
    allocation: SandboxRouteAllocation,
    *,
    spec_hash: str,
    create_operation_id: str | None = None,
) -> SandboxRoute:
    stored, _pending = store.allocate_sandbox_create_with_pending(
        allocation,
        spec_hash=spec_hash,
        create_operation_id=create_operation_id,
    )
    return stored


def set_sandbox_state(
    store: RoutingStore,
    route: SandboxRoute,
    state: str,
) -> SandboxRoute:
    stored = store.set_sandbox_state_if_current(
        route,
        expected_states={route.state},
        state=state,
    )
    assert stored is not None
    return stored


def relocate_sandbox_via_detach_claim(
    store: RoutingStore,
    source: SandboxRoute,
    *,
    destination_node_id: str,
    destination_job_id: str,
    destination_node_url: str,
    wake_destination: bool = False,
) -> SandboxRoute:
    if source.state != "parked":
        source = set_sandbox_state(store, source, "parked")
    if not source.storage_snapshot:
        source = store.upsert_sandbox(
            replace(
                source,
                storage_schema="storage-native-v1",
                snapshot_manifest_digest="sha256:" + "b" * 64,
                snapshot_repository="snapshots",
                snapshot_tag=f"snap-{source.sandbox_id}",
                storage_snapshot={
                    "publication": {
                        "manifest_digest": "sha256:" + "b" * 64,
                        "repository": "snapshots",
                        "tag": f"snap-{source.sandbox_id}",
                    }
                },
            )
        )
    fenced = store.begin_sandbox_detach(source)
    assert fenced is not None
    detached = store.complete_sandbox_detach(fenced)
    assert detached is not None
    claimed = store.claim_detached_sandbox(
        detached,
        destination_node_id=destination_node_id,
        destination_job_id=destination_job_id,
        destination_node_url=destination_node_url,
        storage_schema=detached.storage_schema,
        storage_snapshot=dict(detached.storage_snapshot),
        wake_destination=wake_destination,
    )
    assert claimed is not None
    return claimed


def seed_routing_state(store: RoutingStore, state: RoutingState) -> None:
    """Seed fixtures through the same transactional APIs used in production."""

    def timestamp(raw: str) -> datetime:
        return datetime.fromisoformat(raw) if raw else utc_now()

    for route in state.sandboxes.values():
        with patch(
            "sandboxes.routing.utc_now",
            return_value=timestamp(route.updated_at),
        ):
            store.upsert_sandbox(route)
    for item in state.pending.values():
        with patch(
            "sandboxes.routing.utc_now",
            return_value=timestamp(item.updated_at),
        ):
            store.upsert_pending(
                item.sandbox_id,
                item.resources,
                generation=item.generation,
                operation_id=item.operation_id,
                spec_hash=item.spec_hash,
                failure_reason=item.failure_reason,
            )


class RoutingStoreTests(unittest.TestCase):
    def test_load_prunes_expired_demand_and_metrics_read_the_same_state(self):
        with routing_store(self) as store:
            store.upsert_sandbox(sandbox_route(
                sandbox_id="running", node_id="node", job_id="job",
                node_url="http://node", state="running",
            ))
            resources = ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024)
            expired_at = utc_now() - timedelta(seconds=PENDING_DEMAND_TTL_SECONDS + 1)
            with patch("sandboxes.routing.utc_now", return_value=expired_at):
                store.upsert_pending("expired", resources)
                store.upsert_prepared_builder("expired-builder", count=1, ttl_seconds=1)
            store.upsert_pending("pending", resources)
            store.upsert_pending_image_build("build", "registry.example/image:latest")
            store.upsert_prepared_capacity(
                "prepared", resources, count=2, ttl_seconds=600,
                image="registry.example/image:latest",
            )
            store.upsert_prepared_builder("builder", count=1, ttl_seconds=600)

            snapshot = store.load()

            self.assertEqual(set(snapshot.sandboxes), {"running"})
            self.assertEqual(set(snapshot.pending), {"pending"})
            self.assertEqual(set(snapshot.image_builds), {"build"})
            self.assertEqual(set(snapshot.prepared), {"prepared"})
            self.assertEqual(set(snapshot.prepared_builders), {"builder"})
            self.assertEqual(store.load_metrics(), snapshot)

    def test_terminal_incarnations_report_losses_and_deletions_within_retention(self) -> None:
        with routing_store(self) as store:
            store.upsert_sandbox(sandbox_route(
                sandbox_id="lost", node_id="node", job_id="job",
                node_url="http://node", state="running",
            ))
            store.delete_sandboxes_for_jobs_with_error(["job"], terminal_error="node_lost")
            deleted = store.upsert_sandbox(sandbox_route(
                sandbox_id="deleted", node_id="other", job_id="other-job",
                node_url="http://other", state="parked", generation=4,
            ))
            store.upsert_program_request_transition_with_change(
                deleted, request_id="request", rollout_id="rollout", state="model_wait",
            )
            store.prepare_sandbox_delete("deleted")
            self.assertEqual(store.get_sandbox_loss("lost")["reason"], "node_lost")
            self.assertEqual(store.terminal_sandbox_incarnations(), {
                ("lost", 1): "node_lost", ("deleted", 4): "sandbox_deleted",
            })
            # Filter by exact incarnation, including batches larger than the
            # query parameter budget, without rebuilding all retained history.
            candidates = {(f"unrelated-{i}", 1) for i in range(450)}
            candidates.update({("lost", 1), ("deleted", 3), ("deleted", 4)})
            self.assertEqual(store.terminal_sandbox_incarnations(candidates), {
                ("lost", 1): "node_lost", ("deleted", 4): "sandbox_deleted",
            })
            self.assertEqual(store.terminal_sandbox_incarnations({("deleted", 3)}), {})
            self.assertEqual(store.terminal_sandbox_incarnations(set()), {})
            with patch(
                "sandboxes.routing.utc_now",
                return_value=utc_now() + timedelta(days=8),
            ):
                self.assertIsNone(store.get_sandbox_loss("lost"))
                self.assertEqual(store.terminal_sandbox_incarnations(), {})
                self.assertEqual(store.terminal_sandbox_incarnations(candidates), {})

    def test_exec_route_requires_exact_worker_identity(self) -> None:
        with self.assertRaisesRegex(ValueError, "exact session and worker identity"):
            ExecRoute(
                session_id="exec-1",
                sandbox_id="sandbox-1",
                node_id="node-1",
                job_id=" ",
                node_url="http://node-1:8090",
            )

    def test_generic_route_upsert_accepts_internal_transition_state(self) -> None:
        with routing_store(self) as store:
            running = store.upsert_sandbox(
                sandbox_route(
                    sandbox_id="sandbox-transition",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    state="running",
                )
            )

            waking = store.upsert_sandbox(replace(running, state="waking"))

        self.assertEqual(waking.state, "waking")

    def test_generic_route_upsert_cannot_reassign_worker_owner(self) -> None:
        with routing_store(self) as store:
            assigned = store.upsert_sandbox(
                sandbox_route(
                    sandbox_id="sandbox-assigned",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    state="running",
                )
            )

            for candidate in (
                replace(assigned, node_id="node-2"),
                replace(assigned, job_id="job-2"),
            ):
                with self.subTest(
                    node_id=candidate.node_id,
                    job_id=candidate.job_id,
                ):
                    self.assertEqual(store.upsert_sandbox(candidate), assigned)

            stored = store.get_sandbox_readonly(assigned.sandbox_id)

        self.assertEqual(stored, assigned)

    def test_managed_primary_state_survives_route_handoff_and_is_generation_fenced(
        self,
    ) -> None:
        with routing_store(self) as store:
            route = store.upsert_sandbox(
                sandbox_route(
                    sandbox_id="managed-one",
                    node_id="node-1",
                    job_id="vm-1",
                    node_url="http://node-1:8090",
                    state="running",
                    generation=1,
                    create_operation_id="create-managed-one",
                    spec_hash="b" * 64,
                )
            )
            running = ManagedProcessRecord(
                sandbox_id="managed-one",
                sandbox_generation=route.generation,
                job_id="rollout-1",
                spec_sha256="a" * 64,
                state="running",
                pid=42,
                sequence=2,
                updated_at="2026-08-03T00:00:00+00:00",
            )
            store.upsert_managed_process(route, running)

            moved = relocate_sandbox_via_detach_claim(
                store,
                route,
                destination_node_id="node-2",
                destination_job_id="vm-2",
                destination_node_url="http://node-2:8090",
            )
            cached = store.get_managed_process("managed-one", "rollout-1")

            self.assertEqual(moved.generation, route.generation)
            self.assertEqual(cached, running)
            self.assertIsNone(
                store.get_managed_process(
                    "managed-one",
                    "rollout-1",
                    sandbox_generation=route.generation + 1,
                )
            )
            with self.assertRaises(SandboxRouteConflictError):
                store.upsert_managed_process(
                    replace(moved, generation=moved.generation + 1),
                    running,
                )

    def test_delete_intent_terminalizes_program_requests_transactionally(self) -> None:
        with routing_store(self) as store:
            route = store.upsert_sandbox(
                sandbox_route(
                    sandbox_id="sandbox-delete",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    state="parked",
                )
            )
            store.upsert_program_request_transition_with_change(
                route,
                request_id="request-delete",
                rollout_id="rollout-1",
                state="ready_to_wake",
            )

            deleting = store.prepare_sandbox_delete(route.sandbox_id)
            replayed = store.prepare_sandbox_delete(route.sandbox_id)
            active = store.program_requests_readonly()
            terminal = store.program_requests_readonly(include_terminal=True)

        assert deleting is not None
        self.assertEqual(replayed, deleting)
        self.assertTrue(deleting.delete_operation_id)
        self.assertEqual(active, [])
        self.assertEqual(len(terminal), 1)
        self.assertEqual(terminal[0].state, "terminal")
        self.assertEqual(terminal[0].last_error, "sandbox deletion requested")

    def test_migration_pending_shape_excludes_source_job(self) -> None:
        with routing_store(self) as store:
            store.upsert_sandbox(
                sandbox_route(
                    sandbox_id="sandbox-1",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    state="parked",
                )
            )
            resources = ResourceQuantity(disk_mb=8192)
            store.upsert_pending("__migration__:sandbox-1", resources)

            demand = sandbox_demand_from_routing_state(store.load())
            indexed_demand = store.pending_demand()

        self.assertEqual(demand.placement_requests[0].resources, resources)
        self.assertEqual(
            demand.placement_requests[0].excluded_job_ids,
            ("job-1",),
        )
        self.assertEqual(indexed_demand.placement_requests, demand.placement_requests)

    def test_concurrent_writes_preserve_valid_state(self) -> None:
        with TemporaryDirectory() as raw_dir:
            route_file = Path(raw_dir) / "routes.json"

            def write(index: int) -> None:
                store = routing_store_for(self, route_file)
                store.upsert_pending(
                    f"pending-{index}",
                    ResourceQuantity(vcpu=1.0, memory_mb=1024, disk_mb=2048),
                )
                store.upsert_sandbox(
                    sandbox_route(
                        sandbox_id=f"sandbox-{index}",
                        node_id="node-1",
                        job_id="job-1",
                        node_url="http://node-1:8090",
                        resources=ResourceQuantity(
                            vcpu=1.0, memory_mb=1024, disk_mb=2048
                        ),
                    )
                )

            with ThreadPoolExecutor(max_workers=16) as executor:
                list(executor.map(write, range(32)))

            state = routing_store_for(self, route_file).load()

        self.assertEqual(len(state.pending), 32)
        self.assertEqual(len(state.sandboxes), 32)
        self.assertEqual(
            state.pending["pending-0"].resources,
            ResourceQuantity(vcpu=1.0, memory_mb=1024, disk_mb=2048),
        )

    def test_delete_sandboxes_for_jobs_removes_routes_and_dependents(self) -> None:
        with routing_store(self) as store:
            now = utc_now().isoformat()
            seed_routing_state(
                store,
                RoutingState(
                    sandboxes={
                        "remove-me": sandbox_route(
                            sandbox_id="remove-me",
                            node_id="node-1",
                            job_id="job-1",
                            node_url="http://node-1:8090",
                            resources=ResourceQuantity(
                                vcpu=1, memory_mb=512, disk_mb=1024
                            ),
                            created_at=now,
                            updated_at=now,
                        ),
                        "keep-me": sandbox_route(
                            sandbox_id="keep-me",
                            node_id="node-2",
                            job_id="job-2",
                            node_url="http://node-2:8090",
                            resources=ResourceQuantity(
                                vcpu=1, memory_mb=512, disk_mb=1024
                            ),
                            created_at=now,
                            updated_at=now,
                        ),
                    },
                    pending={
                        "remove-me": PendingSandboxDemand(
                            sandbox_id="remove-me",
                            resources=ResourceQuantity(
                                vcpu=1, memory_mb=512, disk_mb=1024
                            ),
                            created_at=now,
                            updated_at=now,
                        )
                    },
                    image_builds={},
                ),
            )

            removed = store.delete_sandboxes_for_jobs_with_error(["job-1"])
            state = store.load()

        self.assertEqual([route.sandbox_id for route in removed], ["remove-me"])
        self.assertNotIn("remove-me", state.sandboxes)
        self.assertNotIn("remove-me", state.pending)
        self.assertIn("keep-me", state.sandboxes)

    def test_delete_stale_sandboxes_removes_missing_jobs_after_grace(self) -> None:
        with routing_store(self) as store:
            now = utc_now()
            old = (now - timedelta(seconds=600)).isoformat()
            recent = (now - timedelta(seconds=30)).isoformat()
            seed_routing_state(
                store,
                RoutingState(
                    sandboxes={
                        "old-missing": sandbox_route(
                            sandbox_id="old-missing",
                            node_id="old-node",
                            job_id="old-job",
                            node_url="http://old-node:8090",
                            created_at=old,
                            updated_at=old,
                        ),
                        "recent-missing": sandbox_route(
                            sandbox_id="recent-missing",
                            node_id="recent-node",
                            job_id="recent-job",
                            node_url="http://recent-node:8090",
                            created_at=recent,
                            updated_at=recent,
                        ),
                        "active-job": sandbox_route(
                            sandbox_id="active-job",
                            node_id="active-node",
                            job_id="active-job",
                            node_url="http://active-node:8090",
                            created_at=old,
                            updated_at=old,
                        ),
                        "fresh-node": sandbox_route(
                            sandbox_id="fresh-node",
                            node_id="fresh-node",
                            job_id="missing-job",
                            node_url="http://fresh-node:8090",
                            created_at=old,
                            updated_at=old,
                        ),
                        "portable-delete-pending": sandbox_route(
                            sandbox_id="portable-delete-pending",
                            node_id="portable-node",
                            job_id="portable-job",
                            node_url="http://portable-node:8090",
                            state="parked",
                            generation=4,
                            create_operation_id="create-portable",
                            spec_hash="e" * 64,
                            delete_operation_id="delete-portable",
                            storage_schema="storage-native-v1",
                            snapshot_manifest_digest="sha256:" + "f" * 64,
                            snapshot_repository="snapshots",
                            snapshot_tag="sandbox-4",
                            storage_snapshot={"schema": "storage-native-v1"},
                            created_at=old,
                            updated_at=old,
                        ),
                        "portable-preserved": sandbox_route(
                            sandbox_id="portable-preserved",
                            node_id="portable-preserved-node",
                            job_id="portable-preserved-job",
                            node_url="http://portable-preserved-node:8090",
                            state="parked",
                            generation=5,
                            create_operation_id="create-portable-preserved",
                            spec_hash="a" * 64,
                            node_epoch="lost-boot",
                            activity_epoch=17,
                            worker_state="attached",
                            storage_schema="storage-native-v1",
                            snapshot_manifest_digest="sha256:" + "b" * 64,
                            snapshot_repository="snapshots",
                            snapshot_tag="sandbox-5",
                            storage_snapshot={"schema": "storage-native-v1"},
                            created_at=old,
                            updated_at=old,
                        ),
                    },
                    pending={
                        "old-missing": PendingSandboxDemand(
                            sandbox_id="old-missing",
                            resources=ResourceQuantity(vcpu=1, memory_mb=512),
                            created_at=old,
                            updated_at=old,
                        )
                    },
                    image_builds={},
                ),
            )

            removed = store.delete_stale_sandboxes(
                active_job_ids=["active-job"],
                active_node_ids=["fresh-node"],
                older_than=now - timedelta(seconds=120),
            )
            state = store.load()
            loss = store.get_sandbox_loss("old-missing")

        self.assertEqual(
            [route.sandbox_id for route in removed],
            ["old-missing", "portable-delete-pending"],
        )
        # A vanished owner job is a loss, answered 410, not an unknown id.
        assert loss is not None
        self.assertEqual(loss["reason"], "node_lost")
        self.assertNotIn("old-missing", state.sandboxes)
        self.assertNotIn("old-missing", state.pending)
        self.assertIn("recent-missing", state.sandboxes)
        self.assertIn("active-job", state.sandboxes)
        self.assertIn("fresh-node", state.sandboxes)
        self.assertNotIn("portable-delete-pending", state.sandboxes)
        portable = state.sandboxes["portable-preserved"]
        self.assertEqual(portable.worker_state, "detached")
        self.assertEqual(portable.node_epoch, "")
        self.assertEqual(portable.activity_epoch, 0)

    def test_route_claims_image_specific_capacity_before_generic_capacity(
        self,
    ) -> None:
        resources = ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024)
        image = "registry.example.org/workload:latest"
        with routing_store(self) as store:
            store.upsert_prepared_capacity(
                "generic-older",
                resources,
                count=1,
                ttl_seconds=600,
            )
            store.upsert_prepared_capacity(
                "image-newer",
                resources,
                count=1,
                ttl_seconds=600,
                image=image,
            )
            allocation = sandbox_allocation(
                sandbox_id="sandbox-1",
                node_id="node-1",
                job_id="job-1",
                node_url="http://node-1:8090",
                resources=resources,
                spec={"id": "sandbox-1", "image": image},
            )
            before = store.pending_demand()
            first = allocate_sandbox_create(store, allocation, spec_hash="1" * 64)
            replay = allocate_sandbox_create(store, allocation, spec_hash="1" * 64)

            remaining = store.prepared_capacity()
            store.delete_prepared_capacity("generic-older")
            after_delete = store.pending_demand()

        self.assertEqual(before.prepared_resources, resources + resources)
        self.assertEqual(first, replay)
        self.assertEqual(
            [item.prepare_id for item in remaining],
            ["generic-older"],
        )
        self.assertEqual(after_delete.prepared_resources, ResourceQuantity())

    def test_transient_capacity_signals_are_consumable(self) -> None:
        cases = (
            (
                "builder",
                lambda store: store.upsert_prepared_builder(
                    "signal", count=2, ttl_seconds=600
                ),
                lambda store: store.prepared_builder_count(),
                lambda store: store.consume_prepared_builders(),
            ),
            (
                "image",
                lambda store: store.upsert_pending_image_build(
                    "signal", "registry.example.org/custom:latest"
                ),
                lambda store: store.pending_image_build_count(),
                lambda store: store.consume_pending_image_builds(),
            ),
        )
        for name, create, count, consume in cases:
            with self.subTest(signal=name), routing_store(self) as store:
                create(store)
                self.assertEqual(count(store), 2 if name == "builder" else 1)
                self.assertEqual(len(consume(store)), 1)
                self.assertEqual(count(store), 0)

    def test_expired_signals_are_pruned_by_their_public_read_paths(self) -> None:
        now = utc_now()
        resources = ResourceQuantity(vcpu=1, memory_mb=512)
        cases = (
            (
                "prepared capacity",
                2,
                lambda store: store.upsert_prepared_capacity(
                    "expired", resources, count=2, ttl_seconds=1
                ),
                lambda store: store.pending_demand().prepared_resources,
                ResourceQuantity(),
                "prepared",
            ),
            (
                "prepared builder",
                2,
                lambda store: store.upsert_prepared_builder(
                    "expired", count=1, ttl_seconds=1
                ),
                lambda store: store.prepared_builder_count(),
                0,
                "prepared_builders",
            ),
            (
                "pending sandbox",
                PENDING_DEMAND_TTL_SECONDS + 1,
                lambda store: store.upsert_pending("expired", resources),
                lambda store: store.pending_demand().pending_resources,
                ResourceQuantity(),
                "pending",
            ),
            (
                "pending image build",
                PENDING_DEMAND_TTL_SECONDS + 1,
                lambda store: store.upsert_pending_image_build(
                    "expired", "registry.example.org/expired:latest"
                ),
                lambda store: store.pending_image_build_count(),
                0,
                "image_builds",
            ),
        )

        for name, age_seconds, create, observe, expected, collection in cases:
            with self.subTest(signal=name), routing_store(self) as store:
                with patch(
                    "sandboxes.routing.utc_now",
                    return_value=now - timedelta(seconds=age_seconds),
                ):
                    create(store)
                self.assertEqual(observe(store), expected)
                self.assertEqual(getattr(store.load(), collection), {})

    def test_allocation_returns_and_consumes_pending_demand_atomically(self) -> None:
        resources = ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024)
        with routing_store(self) as store:
            _first, first_demand = store.upsert_pending_with_demand(
                "pending-one", resources
            )
            repeated, repeated_demand = store.upsert_pending_with_demand(
                "pending-one", resources
            )
            route, pending = store.allocate_sandbox_create_with_pending(
                sandbox_allocation(
                    sandbox_id="pending-one",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    resources=resources,
                    spec={"id": "pending-one", "image": "busybox"},
                ),
                spec_hash="1" * 64,
            )
            after = store.get_pending("pending-one")

        self.assertEqual(first_demand.pending_resources, resources)
        self.assertEqual(repeated_demand.pending_resources, resources)
        self.assertEqual(repeated.attempts, 2)
        self.assertEqual(route.sandbox_id, "pending-one")
        self.assertEqual(pending, repeated)
        self.assertIsNone(after)

    def test_failed_create_pending_demand_preserves_incarnation_identity(self) -> None:
        with TemporaryDirectory() as raw_dir:
            path = Path(raw_dir) / "routes.sqlite"
            store = routing_store_for(self, path)
            resources = ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024)

            store.upsert_pending(
                "pending-one",
                resources,
                generation=4,
                operation_id="create-4",
                spec_hash="4" * 64,
                failure_reason="image_pull_http_502",
            )
            store.upsert_pending(
                "pending-one",
                resources,
                generation=4,
                operation_id="create-4",
                spec_hash="4" * 64,
                failure_reason="image_pull_http_503",
            )
            store = reopen_routing_store(path)
            replay = store.get_pending("pending-one")
            assert replay is not None
            self.assertEqual(replay.attempts, 2)
            self.assertEqual(replay.generation, 4)
            self.assertEqual(replay.operation_id, "create-4")
            self.assertEqual(replay.spec_hash, "4" * 64)
            self.assertEqual(replay.failure_reason, "image_pull_http_503")

            store.upsert_pending(
                "pending-one",
                resources,
                generation=5,
                operation_id="create-5",
                spec_hash="5" * 64,
                failure_reason="registry_lease_unavailable",
            )
            replacement = reopen_routing_store(path).get_pending("pending-one")

        assert replacement is not None
        self.assertEqual(replacement.attempts, 1)
        self.assertEqual(replacement.generation, 5)
        self.assertEqual(replacement.operation_id, "create-5")

    def test_post_placement_failures_do_not_request_fleet_capacity(self) -> None:
        with routing_store(self) as store:
            capacity = ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024)
            failed = ResourceQuantity(vcpu=4, memory_mb=8192, disk_mb=33_856)
            store.upsert_pending("no-node", capacity)
            store.upsert_pending(
                "pull-failed",
                failed,
                failure_reason="image_pull_http_503",
            )
            store.upsert_pending(
                "lease-failed",
                failed,
                failure_reason="registry_lease_unavailable",
            )
            store.upsert_pending(
                "publication-pending",
                failed,
                failure_reason="wake_snapshot_publication_pending",
            )

            demand = store.pending_demand()

        self.assertEqual(demand.pending_resources, capacity)
        self.assertEqual(demand.pending_count, 1)
        self.assertEqual(
            demand.suppressed_pending_resources,
            failed + failed + failed,
        )
        self.assertEqual(demand.suppressed_pending_count, 3)
        self.assertEqual(len(demand.placement_requests), 1)

    def test_snapshot_consume_does_not_delete_refreshed_signals(self) -> None:
        with routing_store(self) as store:
            store.upsert_pending(
                "pending-one",
                ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024),
            )
            store.upsert_pending_image_build("image-one", "registry/image:old")
            store.upsert_prepared_builder(
                "builder-one",
                count=1,
                ttl_seconds=600,
            )
            snapshot = store.load()

            store.upsert_pending(
                "pending-one",
                ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024),
            )
            store.upsert_pending_image_build("image-one", "registry/image:new")
            store.upsert_prepared_builder(
                "builder-one",
                count=2,
                ttl_seconds=600,
            )

            consumed_pending = store.consume_pending_demand(snapshot.pending.values())
            consumed_images = store.consume_pending_image_builds(
                snapshot.image_builds.values()
            )
            consumed_builders = store.consume_prepared_builders(
                snapshot.prepared_builders.values()
            )
            remaining = store.load()

        self.assertEqual(consumed_pending, [])
        self.assertEqual(consumed_images, [])
        self.assertEqual(consumed_builders, [])
        self.assertEqual(remaining.pending["pending-one"].attempts, 2)
        self.assertEqual(remaining.image_builds["image-one"].attempts, 2)
        self.assertEqual(remaining.image_builds["image-one"].tag, "registry/image:new")
        self.assertEqual(remaining.prepared_builders["builder-one"].count, 2)

    def test_same_generation_update_requires_exact_nonempty_identity(self) -> None:
        with routing_store(self) as store:
            current = sandbox_route(
                sandbox_id="versioned-one",
                node_id="node-1",
                job_id="job-1",
                node_url="http://node-1:8090",
                state="running",
                generation=4,
                create_operation_id="create-4",
                spec_hash="4" * 64,
                node_epoch="epoch-1",
                activity_epoch=8,
            )
            store.upsert_sandbox(current)

            for create_operation_id, spec_hash in (("", "4" * 64), ("create-4", "")):
                with self.assertRaises(ValueError):
                    store.upsert_sandbox(
                        sandbox_route(
                            **{
                                **current.__dict__,
                                "state": "stopped",
                                "create_operation_id": create_operation_id,
                                "spec_hash": spec_hash,
                            }
                        )
                    )
            for create_operation_id, spec_hash in (
                ("different", "4" * 64),
                ("create-4", "d" * 64),
            ):
                result = store.upsert_sandbox(
                    sandbox_route(
                        **{
                            **current.__dict__,
                            "state": "stopped",
                            "create_operation_id": create_operation_id,
                            "spec_hash": spec_hash,
                        }
                    )
                )
                self.assertEqual(result.state, "running")

            stored = store.get_sandbox_readonly(current.sandbox_id)

        self.assertIsNotNone(stored)
        assert stored is not None
        self.assertEqual(stored.state, "running")
        self.assertEqual(stored.create_operation_id, "create-4")
        self.assertEqual(stored.spec_hash, "4" * 64)

    def test_route_incarnation_normalizes_node_url_for_every_mutation(self) -> None:
        with routing_store(self) as store:
            current = store.upsert_sandbox(
                sandbox_route(
                    sandbox_id="normalized-owner",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    state="parked",
                    node_epoch="boot-1",
                    activity_epoch=1,
                    storage_schema="storage-native-v1",
                    snapshot_manifest_digest="sha256:" + "a" * 64,
                    snapshot_repository="snapshots",
                    snapshot_tag="normalized-owner",
                    storage_snapshot={"schema": "storage-native-v1"},
                )
            )
            updated = store.upsert_sandbox(
                replace(
                    current,
                    node_url="http://node-1:8090/",
                    activity_epoch=2,
                )
            )
            lifecycle = store.set_sandbox_state_if_current(
                replace(updated, node_url="http://node-1:8090"),
                expected_states={"parked"},
                state="parked",
            )
            assert lifecycle is not None
            fenced = store.begin_sandbox_detach(
                replace(lifecycle, node_url="http://node-1:8090")
            )
            assert fenced is not None
            detached = store.complete_sandbox_detach(
                replace(fenced, node_url="http://node-1:8090/")
            )

        self.assertEqual(updated.activity_epoch, 2)
        self.assertIsNotNone(detached)
        assert detached is not None
        self.assertEqual(detached.worker_state, "detached")

    def test_concurrent_different_spec_allocation_rejects_loser_atomically(
        self,
    ) -> None:
        # Each thread borrows its own connection, as two gateways would.
        with routing_store(self) as store:

            def allocate(image: str, spec_hash: str):
                return allocate_sandbox_create(
                    store,
                    sandbox_allocation(
                        sandbox_id="same-id",
                        node_id="node-1",
                        job_id="job-1",
                        node_url="http://node-1:8090",
                        spec={"id": "same-id", "image": image},
                    ),
                    spec_hash=spec_hash,
                )

            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [
                    executor.submit(allocate, "busybox", "a" * 64),
                    executor.submit(allocate, "python", "b" * 64),
                ]
                results: list[SandboxRoute] = []
                conflicts = 0
                for future in futures:
                    try:
                        results.append(future.result())
                    except SandboxRouteConflictError:
                        conflicts += 1
            stored = store.get_sandbox_readonly("same-id")

        self.assertEqual(len(results), 1)
        self.assertEqual(conflicts, 1)
        self.assertIsNotNone(stored)
        assert stored is not None
        self.assertEqual(stored.create_operation_id, results[0].create_operation_id)
        self.assertEqual(stored.spec_hash, results[0].spec_hash)


class RoutingAuthorityInitTests(unittest.TestCase):
    """init_routing_authority: what `shared_control migrate --routing-file` runs."""

    def setUp(self) -> None:
        if not POSTGRES_DSN:
            self.skipTest(POSTGRES_SKIP_REASON)
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.dsn_file = self.root / "routing.dsn"
        self.dsn_file.write_text(POSTGRES_DSN)
        self.dsn_file.chmod(0o600)

    def test_init_creates_the_schema_and_descriptor_and_is_idempotent(self) -> None:
        path = self.root / "routes.sqlite"
        schema = create_routing_file(path)
        self.addCleanup(drop_routing_schema, path, schema)
        self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
        descriptor = json.loads(path.read_text())
        self.assertEqual(descriptor["format"], "ucloud-postgres-routing-v1")
        self.assertEqual(descriptor["schema"], schema)
        self.assertNotIn(POSTGRES_DSN, path.read_text())
        before = path.read_bytes()
        rerun = init_routing_authority(path, dsn_file=Path(descriptor["dsn_file"]), schema=schema)
        self.assertEqual(rerun, {"routing_schema": schema, "created": False})
        self.assertEqual(path.read_bytes(), before)
        store = open_routing_store(path)
        store.upsert_pending("pending", ResourceQuantity(vcpu=1))
        self.assertEqual(list(store.load().pending), ["pending"])

    def test_init_refuses_to_replace_other_state(self) -> None:
        sqlite_file = self.root / "sqlite-routes.sqlite"
        with sqlite3.connect(sqlite_file) as conn:
            conn.execute("CREATE TABLE sandboxes (sandbox_id TEXT)")
        other = self.root / "other-routes.sqlite"
        schema = create_routing_file(other)
        self.addCleanup(drop_routing_schema, other, schema)
        for path, wanted in ((sqlite_file, "ucloud_routing_never"), (other, "ucloud_routing_other")):
            before = path.read_bytes()
            with self.subTest(path=path.name), self.assertRaisesRegex(ValueError, "refusing"):
                init_routing_authority(path, dsn_file=self.dsn_file, schema=wanted)
            self.assertEqual(path.read_bytes(), before)

    def test_migrate_command_initialises_routing_without_printing_the_dsn(self) -> None:
        path = self.root / "routes.sqlite"
        relay_schema = "ucloud_shared_test_" + uuid4().hex
        routing_schema = "ucloud_routing_test_" + uuid4().hex
        self.addCleanup(drop_postgres_schema, relay_schema)
        self.addCleanup(drop_routing_schema, path, routing_schema)
        output = io.StringIO()
        with redirect_stdout(output):
            exit_code = shared_control_main([
                "migrate", "--dsn-file", str(self.dsn_file), "--deployment-id", "test",
                "--schema", relay_schema,
                "--routing-file", str(path), "--routing-schema", routing_schema,
            ])
        self.assertEqual(exit_code, 0)
        self.assertNotIn(POSTGRES_DSN, output.getvalue())
        result = json.loads(output.getvalue())
        self.assertEqual((result["routing_schema"], result["created"]), (routing_schema, True))
        self.assertEqual(json.loads(path.read_text())["schema"], routing_schema)

    def test_placement_unit_condition_passes_once_routing_is_initialised(self) -> None:
        config = DeploymentConfig.default("project").to_dict()
        config["data_root"] = str(self.root / "state")
        config_file = self.root / "deployment.json"
        config_file.write_text(json.dumps(config))
        command = ["serve-control-plane", "--check-placement-enabled", "--config", str(config_file)]
        with self.assertRaisesRegex(RoutingUnavailable, "migrate --routing-file"):
            cli.main(command)
        postgres_routing_file(self, self.root / "state" / "routes.sqlite")
        self.assertEqual(cli.main(command), 0)

    def test_open_fails_closed_until_initialised(self) -> None:
        missing = self.root / "missing.sqlite"
        empty = self.root / "empty.sqlite"
        empty.touch()
        sqlite_file = self.root / "sqlite.sqlite"
        sqlite3.connect(sqlite_file).execute("CREATE TABLE t (x)").connection.close()
        for path in (missing, empty):
            with self.subTest(path=path.name), self.assertRaisesRegex(
                RoutingUnavailable, "migrate --routing-file"
            ):
                open_routing_store(path)
        self.assertFalse(missing.exists())
        # A pre-PostgreSQL routes database is not a descriptor.
        with self.assertRaises(RoutingUnavailable):
            open_routing_store(sqlite_file)


if __name__ == "__main__":
    unittest.main()
