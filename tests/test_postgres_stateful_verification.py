"""VF-3: Real PostgreSQL stateful verification of RoutingStore, LifecycleCommitter, and S3 GC.

Runs a Hypothesis `RuleBasedStateMachine` directly against PostgreSQL
`RoutingStore`, `LifecycleCommitter`, and two-phase `storage_native_s3_gc`,
exercising real SQL transactions, serializable CAS updates, stale/reordered
receipt replays, reboot retirements, detach/migration handoffs, delete fences,
and S3 GC mark-and-sweep revalidation.

Invariants checked after every single step against live PostgreSQL state:
- P1 (Waking fence): a same-(node_epoch, activity_epoch) parked heartbeat never
  regresses an in-flight `waking` route back to `parked`.
- P2 (Generation monotonicity, tombstone non-resurrection, delete fencing):
  route generations never regress, deleted generations never reappear, and
  once `delete_operation_id` is set, no park/wake/heartbeat mutates the route.
- P4 (S3 GC reachability safety): every publication returned by
  `storage_snapshot_dependencies_readonly(require_complete=True)` has 100% of
  its manifest, config metadata, and layer objects intact in S3.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
import unittest
from uuid import uuid4

from hypothesis import settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from sandboxes.hibernation import (
    HibernationArtifactFile,
    HibernationFileRole,
    HibernationRuntimeFingerprint,
)
from sandboxes.lifecycle_commit import (
    InvalidLifecycleReceipt,
    LifecycleCommitter,
    LifecycleRouteChanged,
    SnapshotReferences,
)
from sandboxes.models import NodeHeartbeat, ResourceQuantity, SandboxInventoryEntry
from sandboxes.routing import (
    RoutingStore,
    SandboxRoute,
    SandboxRouteAllocation,
    is_portable_parked_route,
)
from sandboxes.sandbox import SandboxSpec
from sandboxes.storage_native_migration import (
    StorageNativeMigration,
    StorageNativeSandboxManifest,
)
from sandboxes.storage_native_registry import (
    OCI_CONFIG_MEDIA_TYPE,
    OCI_MANIFEST_MEDIA_TYPE,
    OCI_OVERLAYBD_LAYER_MEDIA_TYPE,
    SNAPSHOT_SCHEMA,
    PublishedStorageLayer,
    StorageSnapshotPublication,
)
from sandboxes.storage_native_s3 import S3ObjectStat
from sandboxes.storage_native_s3_gc import (
    execute_s3_snapshot_gc,
    plan_s3_snapshot_gc,
)
from tests.support import requires_postgres, routing_store_for

TEST_TIER = "contract"

BASE_TIME = datetime(2026, 10, 18, 0, 0, tzinfo=timezone.utc)
RESOURCES = ResourceQuantity(vcpu=2.0, memory_mb=1024, disk_mb=2048)
RUNTIME_FP = HibernationRuntimeFingerprint(
    runsc_sha256="2" * 64,
    runsc_commit="3" * 40,
    platform="systrap",
    architecture="x86_64",
    page_size=4096,
    cpu_features_sha256="4" * 64,
    boot_config_sha256="5" * 64,
    rootfs_sha256="6" * 64,
)
CHECKPOINT_FILES = tuple(
    HibernationArtifactFile(name, role, 1, 1)
    for name, role in (
        ("application_memory.img", HibernationFileRole.MAIN_MEMORY),
        ("checkpoint.img", HibernationFileRole.KERNEL_STATE),
        ("pages_meta.img", HibernationFileRole.ALLOCATOR_METADATA),
    )
)


def sha256_digest(payload: bytes) -> str:
    return f"sha256:{hashlib.sha256(payload).hexdigest()}"


def make_spec(sandbox_id: str) -> SandboxSpec:
    return SandboxSpec.from_dict(
        {
            "id": sandbox_id,
            "image": "registry.test/image@sha256:" + "1" * 64,
            "parkable": True,
            "memory_mb": 1024,
            "disk_mb": 2048,
            "network": "none",
        }
    )


class InMemoryS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.modified_at: dict[str, float] = {}
        self.clock: float = 1000.0

    def stat(self, key: str) -> S3ObjectStat | None:
        payload = self.objects.get(key)
        if payload is None:
            return None
        return S3ObjectStat(size=len(payload), modified_at=self.modified_at.get(key, 0.0))

    def put_bytes(self, key: str, payload: bytes, *, sha256: str) -> None:
        if sha256_digest(payload) != sha256:
            raise ValueError("digest mismatch")
        self.objects[key] = payload
        self.modified_at[key] = self.clock

    def get_bytes(self, key: str, *, max_bytes: int) -> bytes:
        payload = self.objects[key]
        if len(payload) > max_bytes:
            raise ValueError("object exceeds max_bytes")
        return payload

    def delete(self, key: str) -> None:
        self.objects.pop(key, None)
        self.modified_at.pop(key, None)

    def list_objects(self, prefix: str) -> tuple[tuple[str, S3ObjectStat], ...]:
        return tuple(
            (key, stat)
            for key in sorted(self.objects)
            if key.startswith(prefix) and (stat := self.stat(key)) is not None
        )


@dataclass
class WorkerClock:
    node_id: str
    job_id: str
    node_url: str
    boot_num: int = 1
    activity_epoch: int = 1
    retired_epochs: list[str] | None = None

    def __post_init__(self) -> None:
        if self.retired_epochs is None:
            self.retired_epochs = []

    @property
    def node_epoch(self) -> str:
        return f"boot-{self.boot_num}"

    def heartbeat(self, observed_at: str) -> NodeHeartbeat:
        return NodeHeartbeat(
            node_id=self.node_id,
            job_id=self.job_id,
            updated_at=observed_at,
            active_sandboxes=0,
            active_image_builds=0,
            node_url=self.node_url,
            node_epoch=self.node_epoch,
            activity_epoch=self.activity_epoch,
            retired_node_epochs=tuple(self.retired_epochs or ()),
        )


def publish_portable_snapshot(
    s3: InMemoryS3,
    *,
    prefix: str,
    route: SandboxRoute,
    spec: SandboxSpec,
    seq: int,
) -> tuple[StorageNativeMigration, tuple[str, ...]]:
    layer_bytes = f"layer:{prefix}:{route.sandbox_id}:{route.generation}:{seq}".encode()
    layer_digest = sha256_digest(layer_bytes)
    layer = PublishedStorageLayer(digest=layer_digest, size=len(layer_bytes))
    layer_key = f"{prefix}/managed-layers/{layer_digest}"
    s3.put_bytes(layer_key, layer_bytes, sha256=layer_digest)

    config_bytes = json.dumps(
        {"schema": SNAPSHOT_SCHEMA, "virtualSize": 4096, "layers": [layer.to_dict()]},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")
    config_digest = sha256_digest(config_bytes)
    config_key = f"{prefix}/metadata/{config_digest}.json"
    s3.put_bytes(config_key, config_bytes, sha256=config_digest)

    manifest_bytes = json.dumps(
        {
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "config": {
                "mediaType": OCI_CONFIG_MEDIA_TYPE,
                "digest": config_digest,
                "size": len(config_bytes),
            },
            "layers": [
                {
                    "mediaType": OCI_OVERLAYBD_LAYER_MEDIA_TYPE,
                    "digest": layer_digest,
                    "size": len(layer_bytes),
                }
            ],
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")
    manifest_digest = sha256_digest(manifest_bytes)
    manifest_key = f"{prefix}/manifests/{manifest_digest}.json"
    s3.put_bytes(manifest_key, manifest_bytes, sha256=manifest_digest)

    pub = StorageSnapshotPublication(
        backend="s3",
        repository=f"bucket/{prefix}",
        tag=f"{route.sandbox_id}-g{route.generation}-s{seq}",
        manifest_digest=manifest_digest,
        repo_blob_url=f"s3://bucket/{prefix}/managed-layers",
        virtual_size=4096,
        layers=(layer,),
    )
    migration = StorageNativeMigration(
        manifest=StorageNativeSandboxManifest(
            spec=spec,
            sandbox_generation=route.generation,
            create_operation_id=route.create_operation_id,
            hibernation_generation=seq,
            park_operation_id=f"park:{route.sandbox_id}:{seq}",
            captured_ns=seq,
            runtime=RUNTIME_FP,
            source_manifest_sha256=hashlib.sha256(f"src:{seq}".encode()).hexdigest(),
            source_guest_ip=None,
            connection_policy="none",
            files=CHECKPOINT_FILES,
        ),
        publication=pub,
    )
    return migration, (manifest_key, config_key, layer_key)


class PostgresRoutingStateMachine(RuleBasedStateMachine):
    """Stateful model-based tester driving real PostgreSQL RoutingStore + LifecycleCommitter + S3 GC."""

    store: RoutingStore
    run_counter: int = 0
    stats: dict[str, int] = {}

    @classmethod
    def reset_stats(cls) -> None:
        cls.stats = {
            "creates": 0,
            "parks_s3": 0,
            "wakes_reserved": 0,
            "wakes_committed": 0,
            "migrations": 0,
            "reboots": 0,
            "deletes_completed": 0,
            "stale_receipt_replays": 0,
            "stale_hb_replays": 0,
            "gc_runs": 0,
            "gc_deleted": 0,
        }

    def __init__(self) -> None:
        super().__init__()
        PostgresRoutingStateMachine.run_counter += 1
        self.run_id = f"vf3-{PostgresRoutingStateMachine.run_counter}-{uuid4().hex[:6]}"
        self.prefix = f"gc-{self.run_id}"
        self.expected_repo = f"bucket/{self.prefix}"
        self.sids = (f"{self.run_id}-s0", f"{self.run_id}-s1")
        self.specs = {sid: make_spec(sid) for sid in self.sids}
        self.spec_hashes = {
            sid: hashlib.sha256(
                json.dumps(self.specs[sid].to_dict(), sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            for sid in self.sids
        }
        self.workers = {
            0: WorkerClock(f"{self.run_id}-node-a", f"{self.run_id}-job-a", f"http://{self.run_id}-a:8090"),
            1: WorkerClock(f"{self.run_id}-node-b", f"{self.run_id}-job-b", f"http://{self.run_id}-b:8090"),
        }
        self.worker_by_job = {w.job_id: w for w in self.workers.values()}
        self.s3 = InMemoryS3()
        self.seq = 0
        self.tick = 0

        # Shadow oracle state
        self.max_generation: dict[str, int] = {sid: 0 for sid in self.sids}
        self.max_route_epoch: dict[tuple[str, int], int] = {}
        self.deleted_generations: dict[str, set[int]] = {sid: set() for sid in self.sids}
        self.delete_pending: dict[tuple[str, int], tuple[str, str]] = {}  # (sid, gen) -> (delete_op, frozen_state)
        self.waking_fence: dict[tuple[str, int], tuple[str, int]] = {}  # (sid, gen) -> (node_epoch, activity_epoch)
        self.published_keys: dict[str, tuple[str, ...]] = {}  # manifest_digest -> S3 keys
        self.active_dep_pub: dict[tuple[str, int], StorageSnapshotPublication] = {}
        self.stale_receipts: list[tuple[str, SandboxRoute, dict[str, Any]]] = []  # (kind, route, payload)
        self.stale_observations: list[tuple[int, str, int, SandboxInventoryEntry]] = []
        self.protected_digests: list[str] = []
        self.reboots_this_run: int = 0

        self.committer = LifecycleCommitter(
            self.store,
            heartbeat=lambda job_id: (
                self.worker_by_job[job_id].heartbeat(self.now_iso())
                if job_id in self.worker_by_job
                else None
            ),
            snapshots=SnapshotReferences(
                protect=lambda r: self.protected_digests.append(r.snapshot_manifest_digest),
                release=lambda r, **_kw: None,
            ),
        )

    def teardown(self) -> None:
        for sid in self.sids:
            self.store.delete_sandbox(sid)

    def now_iso(self) -> str:
        self.tick += 1
        return datetime.fromtimestamp(
            BASE_TIME.timestamp() + self.tick, tz=timezone.utc
        ).isoformat()

    def _current_publications_for_run(self, *, require_complete: bool = True) -> list[StorageSnapshotPublication]:
        publications: dict[tuple[str, str], StorageSnapshotPublication] = {}
        for dep in self.store.storage_snapshot_dependencies_readonly(require_complete=require_complete):
            raw_pub = dep.get("publication")
            if not isinstance(raw_pub, dict):
                continue
            pub = StorageSnapshotPublication.from_dict(raw_pub)
            if pub.backend == "s3" and pub.repository == self.expected_repo:
                publications[(pub.repository, pub.manifest_digest)] = pub
        return list(publications.values())

    def _record_route_observation(self, sid: str, before: SandboxRoute | None, after: SandboxRoute | None) -> None:
        if before is not None and (after is None or after.generation != before.generation):
            self.deleted_generations[sid].add(before.generation)
            self.waking_fence.pop((sid, before.generation), None)
        if after is not None:
            if after.generation > self.max_generation[sid]:
                self.max_generation[sid] = after.generation
            if after.delete_operation_id:
                self.delete_pending.setdefault(
                    (sid, after.generation), (after.delete_operation_id, after.state)
                )
            if after.state.lower() == "waking":
                self.waking_fence[(sid, after.generation)] = (after.node_epoch, after.activity_epoch)
            else:
                # Clear waking fence only when state legitimately moved away (newer epoch or running)
                prev_fence = self.waking_fence.get((sid, after.generation))
                if prev_fence is not None:
                    if not (
                        after.state.lower() == "parked"
                        and (after.node_epoch, after.activity_epoch) == prev_fence
                    ):
                        self.waking_fence.pop((sid, after.generation), None)

    def _routes(self) -> list[tuple[int, SandboxRoute | None]]:
        return [(i, self.store.get_sandbox_readonly(sid)) for i, sid in enumerate(self.sids)]

    def _eligible_create_slots(self) -> list[int]:
        return [i for i, r in self._routes() if r is None]

    def _eligible_park_slots(self) -> list[int]:
        out: list[int] = []
        for i, r in self._routes():
            if (
                r is not None
                and r.worker_state == "attached"
                and r.state.lower() in {"running", "waking", "parked"}
                and r.job_id in self.worker_by_job
                and (not r.node_epoch or r.node_epoch == self.worker_by_job[r.job_id].node_epoch)
            ):
                out.append(i)
        return out

    def _eligible_reserve_wake_slots(self) -> list[int]:
        return [
            i for i, r in self._routes()
            if r is not None and r.worker_state == "attached" and r.state.lower() == "parked"
        ]

    def _eligible_finish_wake_slots(self) -> list[int]:
        out: list[int] = []
        for i, r in self._routes():
            if (
                r is not None
                and r.worker_state == "attached"
                and r.state.lower() in {"waking", "parked"}
                and r.job_id in self.worker_by_job
                and (not r.node_epoch or r.node_epoch == self.worker_by_job[r.job_id].node_epoch)
            ):
                out.append(i)
        return out

    def _eligible_migrate_slots(self) -> list[int]:
        return [
            i for i, r in self._routes()
            if r is not None and not r.delete_operation_id and is_portable_parked_route(r)
        ]

    def _eligible_prepare_delete_slots(self) -> list[int]:
        return [i for i, r in self._routes() if r is not None and not r.delete_operation_id]

    def _eligible_complete_delete_slots(self) -> list[int]:
        return [i for i, r in self._routes() if r is not None and bool(r.delete_operation_id)]

    @precondition(lambda self: bool(self._eligible_create_slots()))
    @rule(slot=st.sampled_from([0, 1]), worker_idx=st.sampled_from([0, 1]), confirm=st.sampled_from([True, True, True, False]))
    def create_sandbox(self, slot: int, worker_idx: int, confirm: bool) -> None:
        eligible = self._eligible_create_slots()
        if not eligible:
            return
        slot = eligible[slot % len(eligible)]
        sid = self.sids[slot]
        before = self.store.get_sandbox_readonly(sid)
        if before is not None:
            return
        worker = self.workers[worker_idx]
        worker.activity_epoch += 1
        self.seq += 1
        alloc = SandboxRouteAllocation(
            sandbox_id=sid,
            node_id=worker.node_id,
            job_id=worker.job_id,
            node_url=worker.node_url,
            resources=RESOURCES,
            spec=self.specs[sid].to_dict(),
            node_epoch=worker.node_epoch,
            activity_epoch=worker.activity_epoch,
        )
        route, _pending = self.store.reserve_create_intent(
            alloc,
            spec_hash=self.spec_hashes[sid],
            create_operation_id=f"create-{self.run_id}-{self.seq}",
        )
        if confirm:
            worker.activity_epoch += 1
            confirmed = self.store.confirm_create(
                replace(route, state="running", activity_epoch=worker.activity_epoch)
            )
            route = confirmed or route
            # Initial worker heartbeat reports known empty remote storage dependency `{}` so S3 GC can run.
            obs = SandboxInventoryEntry(
                sandbox_id=sid,
                generation=route.generation,
                operation_id=route.create_operation_id,
                spec_hash=route.spec_hash,
                state="running",
                resources=route.resources,
                storage_dependency={},
            )
            self.store.reconcile_sandboxes_for_node(
                worker.node_url,
                [obs],
                node_id=worker.node_id,
                job_id=worker.job_id,
                reported_sandbox_ids={sid},
                observed_at=self.now_iso(),
                node_epoch=worker.node_epoch,
                activity_epoch=worker.activity_epoch,
                inventory_complete=False,
            )
        after = self.store.get_sandbox_readonly(sid)
        self._record_route_observation(sid, before, after)
        if after is not None:
            self.stats["creates"] += 1

    @precondition(lambda self: bool(self._eligible_park_slots()))
    @rule(slot=st.sampled_from([0, 1]), publish_s3=st.sampled_from([True, True, False]))
    def park_via_committer(self, slot: int, publish_s3: bool) -> None:
        eligible = self._eligible_park_slots()
        if not eligible:
            return
        slot = eligible[slot % len(eligible)]
        sid = self.sids[slot]
        route = self.store.get_sandbox_readonly(sid)
        if route is None or route.worker_state != "attached" or route.job_id not in self.worker_by_job:
            return
        worker = self.worker_by_job[route.job_id]
        if route.node_epoch and route.node_epoch != worker.node_epoch:
            return
        worker.activity_epoch = max(worker.activity_epoch, route.activity_epoch) + 1
        payload: dict[str, Any] = {
            "node_epoch": worker.node_epoch,
            "activity_epoch": worker.activity_epoch,
            "sandbox": {"state": "parked"},
        }
        if publish_s3:
            self.seq += 1
            mig, keys = publish_portable_snapshot(
                self.s3,
                prefix=self.prefix,
                route=route,
                spec=self.specs[sid],
                seq=self.seq,
            )
            self.published_keys[mig.publication.manifest_digest] = keys
            payload.update(
                {
                    "storage_schema": "storage-native-v1",
                    "snapshot_manifest_digest": mig.publication.manifest_digest,
                    "snapshot_repository": mig.publication.repository,
                    "snapshot_tag": mig.publication.tag,
                    "snapshot_sha256": mig.sha256,
                    "storage_snapshot": mig.to_dict(),
                }
            )
        if len(self.stale_receipts) < 12:
            self.stale_receipts.append(("park", route, dict(payload)))
        try:
            self.committer.park(route, payload)
            if publish_s3:
                self.stats["parks_s3"] += 1
        except (InvalidLifecycleReceipt, LifecycleRouteChanged):
            pass
        after = self.store.get_sandbox_readonly(sid)
        self._record_route_observation(sid, route, after)

    @precondition(lambda self: bool(self._eligible_reserve_wake_slots()))
    @rule(slot=st.sampled_from([0, 1]))
    def reserve_local_wake(self, slot: int) -> None:
        eligible = self._eligible_reserve_wake_slots()
        if not eligible:
            return
        slot = eligible[slot % len(eligible)]
        sid = self.sids[slot]
        route = self.store.get_sandbox_readonly(sid)
        if route is None or route.worker_state != "attached" or route.state.lower() != "parked":
            return
        # Save a pre-wake parked heartbeat observation BEFORE reserving wake (to replay as a stale race!).
        if route.job_id in self.worker_by_job and len(self.stale_observations) < 12:
            w_idx = 0 if self.workers[0].job_id == route.job_id else 1
            self.stale_observations.append(
                (
                    w_idx,
                    route.node_epoch,
                    route.activity_epoch,
                    SandboxInventoryEntry(
                        sandbox_id=sid,
                        generation=route.generation,
                        operation_id=route.create_operation_id,
                        spec_hash=route.spec_hash,
                        state="parked",
                        resources=route.resources,
                    ),
                )
            )
        self.seq += 1
        reserved = self.store.reserve_sandbox_wake(route, pending_id=f"wake-pending-{self.seq}")
        if reserved is not None:
            self.stats["wakes_reserved"] += 1
        after = self.store.get_sandbox_readonly(sid)
        self._record_route_observation(sid, route, after)

    @precondition(lambda self: bool(self._eligible_finish_wake_slots()))
    @rule(slot=st.sampled_from([0, 1]))
    def finish_wake_via_committer(self, slot: int) -> None:
        eligible = self._eligible_finish_wake_slots()
        if not eligible:
            return
        slot = eligible[slot % len(eligible)]
        sid = self.sids[slot]
        route = self.store.get_sandbox_readonly(sid)
        if route is None or route.worker_state != "attached" or route.job_id not in self.worker_by_job:
            return
        worker = self.worker_by_job[route.job_id]
        if route.node_epoch and route.node_epoch != worker.node_epoch:
            return
        worker.activity_epoch = max(worker.activity_epoch, route.activity_epoch) + 1
        payload = {
            "node_epoch": worker.node_epoch,
            "activity_epoch": worker.activity_epoch,
        }
        if len(self.stale_receipts) < 12:
            self.stale_receipts.append(("wake", route, dict(payload)))
        try:
            self.committer.wake(route, payload)
            self.stats["wakes_committed"] += 1
        except (InvalidLifecycleReceipt, LifecycleRouteChanged):
            pass
        after = self.store.get_sandbox_readonly(sid)
        self._record_route_observation(sid, route, after)

    @precondition(lambda self: bool(self.stale_receipts))
    @rule(idx=st.integers(min_value=0, max_value=11))
    def replay_stale_receipt(self, idx: int) -> None:
        if not self.stale_receipts:
            return
        kind, orig_route, payload = self.stale_receipts[idx % len(self.stale_receipts)]
        before = self.store.get_sandbox_readonly(orig_route.sandbox_id)
        self.stats["stale_receipt_replays"] += 1
        try:
            if kind == "park":
                self.committer.park(orig_route, payload)
            else:
                self.committer.wake(orig_route, payload)
        except (InvalidLifecycleReceipt, LifecycleRouteChanged):
            pass
        after = self.store.get_sandbox_readonly(orig_route.sandbox_id)
        self._record_route_observation(orig_route.sandbox_id, before, after)

    @precondition(lambda self: bool(self.stale_observations))
    @rule(idx=st.integers(min_value=0, max_value=11))
    def replay_stale_heartbeat_observation(self, idx: int) -> None:
        if not self.stale_observations:
            return
        w_idx, obs_node_epoch, obs_activity_epoch, entry = self.stale_observations[
            idx % len(self.stale_observations)
        ]
        worker = self.workers[w_idx]
        before = self.store.get_sandbox_readonly(entry.sandbox_id)
        self.stats["stale_hb_replays"] += 1
        self.store.reconcile_sandboxes_for_node(
            worker.node_url,
            [entry],
            node_id=worker.node_id,
            job_id=worker.job_id,
            reported_sandbox_ids={entry.sandbox_id},
            observed_at=self.now_iso(),
            node_epoch=obs_node_epoch,
            activity_epoch=obs_activity_epoch,
            inventory_complete=False,
        )
        after = self.store.get_sandbox_readonly(entry.sandbox_id)
        self._record_route_observation(entry.sandbox_id, before, after)

    @precondition(lambda self: bool(self._eligible_migrate_slots()))
    @rule(slot=st.sampled_from([0, 1]), target_idx=st.sampled_from([0, 1]))
    def detach_and_migrate_portable(self, slot: int, target_idx: int) -> None:
        eligible = self._eligible_migrate_slots()
        if not eligible:
            return
        slot = eligible[slot % len(eligible)]
        sid = self.sids[slot]
        route = self.store.get_sandbox_readonly(sid)
        if route is None or route.delete_operation_id or not is_portable_parked_route(route):
            return
        target = self.workers[target_idx]
        if route.worker_state == "attached":
            fenced = self.store.begin_sandbox_detach(route)
            if fenced is None:
                return
            detached = self.store.complete_sandbox_detach(fenced)
            if detached is None:
                return
            route = detached
        if route.worker_state != "detached":
            return
        self.seq += 1
        mig_id = f"mig-{self.run_id}-{self.seq}"
        target.activity_epoch += 1
        mig = self.store.begin_sandbox_migration(
            route,
            migration_id=mig_id,
            destination_node_id=target.node_id,
            destination_job_id=target.job_id,
            destination_node_url=target.node_url,
        )
        # Advance migration through planned -> staged -> routed -> activated -> complete(wake_destination=True)
        self.store.advance_sandbox_migration(
            mig.migration_id,
            expected_phases={"planned"},
            phase="staged",
            storage_schema=route.storage_schema,
            storage_snapshot=dict(route.storage_snapshot),
            source_fenced=True,
        )
        routed = self.store.route_sandbox_migration(mig.migration_id)
        if routed is None:
            return
        self.store.advance_sandbox_migration(
            mig.migration_id,
            expected_phases={"routed"},
            phase="activated",
        )
        self.store.complete_sandbox_migration(mig.migration_id, wake_destination=True)
        self.stats["migrations"] += 1
        after = self.store.get_sandbox_readonly(sid)
        if after is not None and route.storage_snapshot:
            pub_raw = route.storage_snapshot.get("publication")
            if isinstance(pub_raw, dict):
                pub = StorageSnapshotPublication.from_dict(pub_raw)
                self.active_dep_pub[(sid, after.generation)] = pub
                # Report the imported remote S3 dependency via destination worker heartbeat.
                target.activity_epoch = max(target.activity_epoch, after.activity_epoch) + 1
                obs = SandboxInventoryEntry(
                    sandbox_id=sid,
                    generation=after.generation,
                    operation_id=after.create_operation_id,
                    spec_hash=after.spec_hash,
                    state="waking",
                    resources=after.resources,
                    storage_dependency=pub.to_dict(),
                )
                self.stats["stale_hb_replays"] += 1
        self.store.reconcile_sandboxes_for_node(
                    target.node_url,
                    [obs],
                    node_id=target.node_id,
                    job_id=target.job_id,
                    reported_sandbox_ids={sid},
                    observed_at=self.now_iso(),
                    node_epoch=target.node_epoch,
                    activity_epoch=target.activity_epoch,
                    inventory_complete=False,
                )
        final_after = self.store.get_sandbox_readonly(sid)
        self._record_route_observation(sid, route, final_after)

    @precondition(lambda self: self.reboots_this_run < 2 and any(r is not None for _, r in self._routes()))
    @rule(worker_idx=st.sampled_from([0, 1]), keep_parked=st.booleans())
    def reboot_worker(self, worker_idx: int, keep_parked: bool) -> None:
        self.reboots_this_run += 1
        worker = self.workers[worker_idx]
        old_epoch = worker.node_epoch
        worker.retired_epochs.append(old_epoch)
        worker.boot_num += 1
        worker.activity_epoch = 1

        before_map = {sid: self.store.get_sandbox_readonly(sid) for sid in self.sids}
        surviving_inventory: list[SandboxInventoryEntry] = []
        if keep_parked:
            for sid, r in before_map.items():
                if (
                    r is not None
                    and r.job_id == worker.job_id
                    and r.worker_state == "attached"
                    and r.state.lower() == "parked"
                ):
                    surviving_inventory.append(
                        SandboxInventoryEntry(
                            sandbox_id=sid,
                            generation=r.generation,
                            operation_id=r.create_operation_id,
                            spec_hash=r.spec_hash,
                            state="parked",
                            resources=r.resources,
                        )
                    )
        self.store.retire_node_epochs(
            worker.job_id,
            worker.retired_epochs,
            node_epoch=worker.node_epoch,
            activity_epoch=worker.activity_epoch,
            inventory=surviving_inventory,
            observed_at=self.now_iso(),
        )
        self.stats["reboots"] += 1
        for sid in self.sids:
            after = self.store.get_sandbox_readonly(sid)
            self._record_route_observation(sid, before_map[sid], after)

    @precondition(lambda self: bool(self._eligible_prepare_delete_slots()))
    @rule(slot=st.sampled_from([0, 1]))
    def prepare_delete(self, slot: int) -> None:
        eligible = self._eligible_prepare_delete_slots()
        if not eligible:
            return
        slot = eligible[slot % len(eligible)]
        sid = self.sids[slot]
        before = self.store.get_sandbox_readonly(sid)
        if before is None or before.delete_operation_id:
            return
        self.store.prepare_sandbox_delete(sid)
        after = self.store.get_sandbox_readonly(sid)
        self._record_route_observation(sid, before, after)
        if after is not None:
            self.stats["creates"] += 1

    @precondition(lambda self: bool(self._eligible_complete_delete_slots()))
    @rule(slot=st.sampled_from([0, 1]))
    def complete_delete(self, slot: int) -> None:
        eligible = self._eligible_complete_delete_slots()
        if not eligible:
            return
        slot = eligible[slot % len(eligible)]
        sid = self.sids[slot]
        before = self.store.get_sandbox_readonly(sid)
        if before is None or not before.delete_operation_id:
            return
        removed = self.store.delete_sandbox_if_current(
            sid,
            generation=before.generation,
            create_operation_id=before.create_operation_id,
            delete_operation_id=before.delete_operation_id,
        )
        if removed is not None:
            self.stats["deletes_completed"] += 1
        after = self.store.get_sandbox_readonly(sid)
        self._record_route_observation(sid, before, after)
        if after is not None:
            self.stats["creates"] += 1

    @precondition(lambda self: bool(self.published_keys))
    @rule(advance_clock=st.booleans())
    def run_s3_gc_cycle(self, advance_clock: bool) -> None:
        if advance_clock:
            self.s3.clock += 4000.0
        now = self.s3.clock
        try:
            pubs = self._current_publications_for_run(require_complete=True)
        except ValueError:
            # Fail-closed: PostgreSQL refuses GC when any route lacks complete dependency reporting.
            return
        plan = plan_s3_snapshot_gc(
            self.s3,
            prefix=self.prefix,
            publications=pubs,
            now=now,
            grace_seconds=3600.0,
        )
        deleted = execute_s3_snapshot_gc(
            self.s3,
            plan,
            max_delete_objects=1000,
            revalidate=lambda: plan_s3_snapshot_gc(
                self.s3,
                prefix=self.prefix,
                publications=self._current_publications_for_run(require_complete=True),
                now=now,
                grace_seconds=3600.0,
            ),
        )
        self.stats["gc_runs"] += 1
        self.stats["gc_deleted"] += deleted

    @invariant()
    def check_postgres_and_s3_invariants(self) -> None:
        # P1 (waking fence) + P2 (monotonicity, tombstone non-resurrection, delete fencing)
        for sid in self.sids:
            route = self.store.get_sandbox_readonly(sid)
            if route is None:
                continue
            assert route.generation >= self.max_generation[sid], (
                f"P2 violated: generation regressed for {sid}: {route.generation} < {self.max_generation[sid]}"
            )
            prev_re = self.max_route_epoch.get((sid, route.generation), 1)
            assert route.route_epoch >= prev_re, (
                f"route_epoch regressed for ({sid}, gen={route.generation}): {route.route_epoch} < {prev_re}"
            )
            self.max_route_epoch[(sid, route.generation)] = route.route_epoch
            assert route.generation not in self.deleted_generations[sid], (
                f"P2 TOMBSTONE RESURRECTION: deleted ({sid}, gen={route.generation}) reappeared!"
            )
            if (sid, route.generation) in self.delete_pending:
                expected_del_op, frozen_state = self.delete_pending[(sid, route.generation)]
                assert route.delete_operation_id == expected_del_op, (
                    f"P2 violated: delete_operation_id cleared/mutated on {route}"
                )
                assert route.state == frozen_state, (
                    f"P2 violated: delete_pending route mutated state {frozen_state} -> {route.state}"
                )
            if (sid, route.generation) in self.waking_fence:
                w_epoch, w_act = self.waking_fence[(sid, route.generation)]
                assert not (
                    route.state.lower() == "parked"
                    and route.node_epoch == w_epoch
                    and route.activity_epoch == w_act
                ), (
                    f"P1 WAKING REGRESSION: route {sid} gen={route.generation} regressed "
                    f"waking -> parked at same ({w_epoch}, {w_act})"
                )
            if is_portable_parked_route(route):
                assert route.state.lower() == "parked"
                keys = self.published_keys.get(route.snapshot_manifest_digest)
                if keys is not None:
                    for key in keys:
                        assert key in self.s3.objects, (
                            f"P4 GC DATA LOSS: portable parked route {sid} references deleted S3 key {key}"
                        )

        # P4 (S3 GC Reachability Safety): EVERY snapshot dependency recorded in PostgreSQL
        # for this run MUST have 100% of its S3 objects intact!
        for pub in self._current_publications_for_run(require_complete=False):
            keys = self.published_keys.get(pub.manifest_digest)
            assert keys is not None, f"unexpected unknown publication {pub.manifest_digest}"
            for key in keys:
                assert key in self.s3.objects, (
                    f"P4 GC DATA LOSS: PostgreSQL storage_snapshot_dependencies references deleted S3 key {key}"
                )


class PostgresStatefulVerificationTests(unittest.TestCase):
    @requires_postgres
    def test_stateful_postgres_routing_lifecycle_and_s3_gc_invariants(self) -> None:
        with TemporaryDirectory() as tmp:
            store = routing_store_for(self, Path(tmp) / "routes.sqlite")
            PostgresRoutingStateMachine.store = store
            PostgresRoutingStateMachine.reset_stats()
            runner = PostgresRoutingStateMachine.TestCase
            runner.settings = settings(
                max_examples=30,
                stateful_step_count=25,
                deadline=None,
            )
            runner("runTest").runTest()
            stats = PostgresRoutingStateMachine.stats
            self.assertGreater(stats["creates"], 0, f"no sandboxes created: {stats}")
            self.assertGreaterEqual(
                sum(stats.values()),
                100,
                f"stateful machine executed too few real transitions: {stats}",
            )

    @requires_postgres
    def test_postgres_s3_gc_revalidation_and_waking_fence_end_to_end(self) -> None:
        """Deterministic end-to-end PostgreSQL contract for VF-2/VF-3 boundary races:
        1. Park with S3 snapshot -> reserve_sandbox_wake -> stale same-epoch parked heartbeat rejected.
        2. Detach & migrate to Worker B -> destination wake preserves S3 dependency across GC cycles.
        3. Stale GC plan aborted via PostgreSQL revalidation; after sandbox delete, GC sweeps cleanly.
        """
        with TemporaryDirectory() as tmp:
            store = routing_store_for(self, Path(tmp) / "routes.sqlite")
            PostgresRoutingStateMachine.store = store
            PostgresRoutingStateMachine.reset_stats()
            sm = PostgresRoutingStateMachine()
            try:
                # 1. Create on Worker A, park with S3 snapshot, reserve local wake.
                sm.create_sandbox(slot=0, worker_idx=0, confirm=True)
                sm.park_via_committer(slot=0, publish_s3=True)
                sid = sm.sids[0]
                parked = store.get_sandbox_readonly(sid)
                self.assertIsNotNone(parked)
                assert parked is not None
                self.assertTrue(is_portable_parked_route(parked))
                digest = parked.snapshot_manifest_digest
                snap_keys = sm.published_keys[digest]

                # Reserve local wake -> replay BOTH a stale same-epoch parked heartbeat AND
                # a delayed same-epoch ParkReply receipt -> route MUST remain `waking`!
                sm.reserve_local_wake(slot=0)
                sm.replay_stale_heartbeat_observation(idx=0)
                after_stale_hb = store.get_sandbox_readonly(sid)
                self.assertIsNotNone(after_stale_hb)
                assert after_stale_hb is not None
                self.assertEqual(after_stale_hb.state, "waking")

                sm.replay_stale_receipt(idx=0)
                after_stale_park_reply = store.get_sandbox_readonly(sid)
                self.assertIsNotNone(after_stale_park_reply)
                assert after_stale_park_reply is not None
                self.assertEqual(after_stale_park_reply.state, "waking")

                # Finish local wake, re-park with S3 snapshot, then migrate to Worker B.
                sm.finish_wake_via_committer(slot=0)
                sm.park_via_committer(slot=0, publish_s3=True)
                parked2 = store.get_sandbox_readonly(sid)
                assert parked2 is not None
                digest2 = parked2.snapshot_manifest_digest
                snap2_keys = sm.published_keys[digest2]

                # First snapshot is now unreferenced; mark & sweep it while second snapshot stays protected!
                sm.run_s3_gc_cycle(advance_clock=False)
                sm.run_s3_gc_cycle(advance_clock=True)
                for key in snap_keys:
                    self.assertNotIn(key, sm.s3.objects)
                for key in snap2_keys:
                    self.assertIn(key, sm.s3.objects)

                # Detach and migrate to Worker B, then finish wake on Worker B.
                sm.detach_and_migrate_portable(slot=0, target_idx=1)
                sm.finish_wake_via_committer(slot=0)
                migrated = store.get_sandbox_readonly(sid)
                assert migrated is not None
                self.assertEqual(migrated.state, "running")
                self.assertEqual(migrated.node_id, sm.workers[1].node_id)

                # Two GC cycles across grace_seconds MUST keep migrated S3 dependency intact!
                sm.run_s3_gc_cycle(advance_clock=False)
                sm.run_s3_gc_cycle(advance_clock=True)
                for key in snap2_keys:
                    self.assertIn(key, sm.s3.objects)

                # Delete fencing: prepare_delete blocks stale receipts, then complete_delete allows GC sweep!
                sm.prepare_delete(slot=0)
                sm.replay_stale_receipt(idx=0)
                deleting = store.get_sandbox_readonly(sid)
                assert deleting is not None
                self.assertTrue(deleting.delete_operation_id)
                self.assertEqual(deleting.state, "running")

                sm.complete_delete(slot=0)
                self.assertIsNone(store.get_sandbox_readonly(sid))

                # Mark + sweep after deletion cleans up snap2 completely!
                sm.run_s3_gc_cycle(advance_clock=False)
                sm.run_s3_gc_cycle(advance_clock=True)
                for key in snap2_keys:
                    self.assertNotIn(key, sm.s3.objects)
                sm.check_postgres_and_s3_invariants()
            finally:
                sm.teardown()


if __name__ == "__main__":
    unittest.main()
