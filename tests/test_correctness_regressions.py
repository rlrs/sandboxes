"""Cross-component regressions for lifecycle, persistence and storage boundaries."""

from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch

from tests import test_control_plane as gateway_fixtures
from tests import test_storage_native_s3_gc as gc_fixtures
from sandboxes.images import (
    DockerImageRuntime,
    ImageBuildSpec,
    ImageManager,
    ImageStore,
    MaterializedBuildContext,
)
from sandboxes.models import SandboxInventoryEntry, utc_now
from sandboxes.sandbox import CommandResult
from sandboxes.storage_native_migration import StorageNativeMigration
from sandboxes.storage_native_s3_gc import (
    plan_s3_snapshot_gc,
    execute_s3_snapshot_gc,
)
from tests.support import reopen_routing_store, routing_store_for

TEST_TIER = "contract"


class StorageBoundaryTests(unittest.TestCase):
    def test_wake_retires_restore_authority_but_keeps_remote_layers_live(self):
        with TemporaryDirectory(prefix="ucg-", dir="/tmp") as directory:
            root = Path(directory).resolve()
            s3 = gc_fixtures.FakeS3()
            publication = gc_fixtures._publish_live_snapshot(root, s3)
            migration = replace(
                gateway_fixtures._portable_snapshot("s"), publication=publication
            )
            store = routing_store_for(self, root / "routes.sqlite")
            route = store.upsert_sandbox(
                gateway_fixtures._sandbox_route(
                    sandbox_id="s",
                    node_id="node",
                    job_id="job",
                    node_url="http://node",
                    state="waking",
                    storage_schema="ucloud-storage-native-v1",
                    node_epoch="boot",
                    snapshot_manifest_digest=publication.manifest_digest,
                    snapshot_repository=publication.repository,
                    snapshot_tag=publication.tag,
                    storage_snapshot=migration.to_dict(),
                )
            )
            from sandboxes.lifecycle_commit import LifecycleCommitter, SnapshotReferences
            from sandboxes.models import NodeHeartbeat
            committer = LifecycleCommitter(
                store,
                heartbeat=lambda _: NodeHeartbeat(
                    node_id="node",
                    job_id="job",
                    node_url="http://node",
                    deployment_id="test",
                    updated_at=utc_now(),
                    active_sandboxes=0,
                    node_epoch="boot",
                    activity_epoch=10,
                ),
                snapshots=SnapshotReferences(
                    protect=lambda route: None,
                    release=lambda route, **kwargs: None,
                ),
            )
            running = committer.wake(route, {"node_epoch": "boot", "activity_epoch": 11}).route
            self.assertEqual(running.state, "running")
            self.assertEqual(running.storage_snapshot, {})
            store = reopen_routing_store(store.path)
            dependencies = [
                StorageNativeMigration.from_dict(raw).publication
                for raw in store.storage_snapshot_dependencies_readonly()
            ]
            live_key = f"production/managed-layers/{publication.layers[0].digest}"
            plan = plan_s3_snapshot_gc(
                s3,
                prefix="production",
                publications=dependencies,
                now=1_000_000,
                grace_seconds=0,
            )
            self.assertIn(live_key, plan.protected)
            self.assertNotIn(live_key, plan.markers_to_create)
            store.delete_sandbox_if_current("s", generation=1)
            self.assertEqual(store.storage_snapshot_dependencies_readonly(), [])
            unreferenced = plan_s3_snapshot_gc(
                s3, prefix="production", publications=[], now=1_000_000, grace_seconds=0
            )
            execute_s3_snapshot_gc(
                s3,
                unreferenced,
                max_delete_objects=100,
                revalidate=lambda: unreferenced,
            )
            expired = plan_s3_snapshot_gc(
                s3, prefix="production", publications=[], now=1_000_001, grace_seconds=0
            )
            self.assertIn(live_key, expired.candidates)

    def test_local_dependency_report_allows_gc_without_a_publication(self):
        with TemporaryDirectory() as directory:
            store = routing_store_for(self, Path(directory) / "routes.sqlite")
            route = store.upsert_sandbox(
                gateway_fixtures._sandbox_route(
                    sandbox_id="local",
                    node_id="node",
                    job_id="job",
                    node_url="http://node",
                    state="running",
                    node_epoch="boot",
                )
            )
            entry = SandboxInventoryEntry(
                sandbox_id="local",
                generation=route.generation,
                operation_id=route.create_operation_id,
                spec_hash=route.spec_hash,
                state="running",
                storage_dependency={},
            )
            store.reconcile_sandboxes_for_node(
                "http://node",
                (entry,),
                node_id="node",
                job_id="job",
                reported_sandbox_ids=("local",),
                observed_at=utc_now().isoformat(),
                node_epoch="boot",
                activity_epoch=1,
            )
            self.assertEqual(
                store.storage_snapshot_dependencies_readonly(require_complete=True), []
            )


class BuildPersistenceTests(unittest.TestCase):
    def test_terminal_result_is_retried_after_worker_exits(self):
        entered, release = threading.Event(), threading.Event()

        class Runtime(DockerImageRuntime):
            def build(self, spec, **kwargs):
                entered.set()
                if not release.wait(5):
                    raise RuntimeError("test worker timed out")
                return CommandResult(argv=("docker",), exit_code=0)

        with TemporaryDirectory() as directory:
            manager = ImageManager(
                ImageStore(Path(directory) / "images.sqlite"),
                Runtime(dry_run=True),
                max_active_builds=1,
            )
            identity = "archive:sha256:" + "a" * 64

            def materialize():
                temporary = TemporaryDirectory()
                return MaterializedBuildContext(
                    Path(temporary.name), temporary, identity
                )

            record, _ = manager.start_build(
                ImageBuildSpec(id="image", tag="tag", context_path="."),
                context_identity=identity,
                materialize_context=materialize,
            )
            self.assertTrue(entered.wait(5))
            worker = manager._active_threads[record.build_id]
            with (
                patch.object(
                    manager.build_store, "upsert", side_effect=OSError("disk full")
                ),
                patch("threading.excepthook"),
            ):
                release.set()
                worker.join(5)
                self.assertFalse(worker.is_alive())
            self.assertEqual(manager.build_store.get(record.build_id).status, "running")
            self.assertEqual(manager.active_build_count(), 0)
            self.assertEqual(manager.get_build(record.build_id).status, "failed")
            following, started = manager.start_build(
                ImageBuildSpec(id="next", tag="next", context_path="."),
                context_identity=identity,
                materialize_context=materialize,
            )
            self.assertTrue(started)
            self.assertEqual(
                manager.wait_for_build(following.build_id, timeout_seconds=5).status,
                "succeeded",
            )
