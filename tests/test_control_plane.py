from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta
from http import HTTPStatus
from io import BytesIO
from tempfile import TemporaryDirectory
from http.client import HTTPConnection
from threading import Event, Thread
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import hashlib
from pathlib import Path
import sqlite3
import tarfile
from urllib import error, request
import unittest
from unittest.mock import Mock, patch

from sandboxes.agent import (
    build_heartbeat as _agent_build_heartbeat,
    post_heartbeat_with_headers,
)
from sandboxes import control_plane
from sandboxes.control_state import ControlStateStore
from sandboxes.gateway import image_resolution, node_rpc, placement
from sandboxes.gateway.groups import group_budget
from sandboxes.image_inventory_cache import ImageInventoryCache, ImageInventorySnapshot
from tests.gateway_support import gateway_services
from sandboxes.control_plane import (
    build_server as _build_server,
)
from sandboxes.images import (
    DockerImageRuntime,
    ImageRecord,
    ImageStore,
)
from sandboxes.managed_registry import (
    RegistryClient,
)
from sandboxes.hibernation import (
    HibernationArtifactFile,
    HibernationFileRole,
    HibernationRuntimeFingerprint,
)
from sandboxes.models import (
    NodeRuntimeMetrics,
    ResourceQuantity,
    SandboxInventoryEntry,
    utc_now,
)
from sandboxes.builder_agent import (
    build_builder_node_agent_server as _build_builder_node_agent_server,
)
from sandboxes.routing import (
    RoutingStore,
    SandboxRoute,
    SandboxRouteConflictError,
)
from sandboxes.sandbox import (
    SandboxSpec,
    sandbox_spec_fingerprint,
)
from sandboxes.storage_native_migration import (
    StorageNativeMigration,
    StorageNativeSandboxManifest,
)
from sandboxes.storage_native_registry import (
    PublishedStorageLayer,
    StorageSnapshotPublication,
)
from tests.support import post_heartbeat, postgres_routing_file, routing_store_for

TEST_TIER = "contract"


def build_heartbeat(**kwargs):
    kwargs.setdefault("deployment_id", "test-deployment")
    kwargs.setdefault(
        "runtime_metrics",
        NodeRuntimeMetrics(
            collected_at=utc_now(),
            cpu_percent=0.0,
            cpu_count=128,
            load_average_1m=0.0,
            memory_total_mb=1_000_000,
            memory_available_mb=1_000_000,
        ),
    )
    return _agent_build_heartbeat(**kwargs)


def build_server(test, *args, **kwargs):
    """Build an auth-bypassed server for tests unrelated to channel security.

    Its routes file (by default beside the heartbeat file) is a PostgreSQL
    routing descriptor that ``test`` drops at cleanup.
    """

    explicit_public_auth = (
        "gateway_bearer_token" in kwargs
        or "sandbox_api_token" in kwargs
        or "heartbeat_bearer_token" in kwargs
    )
    kwargs.setdefault("gateway_bearer_token", "test-gateway-secret")
    kwargs.setdefault("sandbox_api_token", "test-sandbox-api-secret")
    kwargs.setdefault("heartbeat_bearer_token", "test-heartbeat-secret")
    kwargs.setdefault("node_control_bearer_token", "test-node-secret")
    kwargs.setdefault("deployment_id", "test-deployment")
    heartbeat_file = Path(args[2])
    kwargs["routing_file"] = postgres_routing_file(test, kwargs.get(
        "routing_file", heartbeat_file.with_name(f"{heartbeat_file.stem}-routes.sqlite"),
    ))
    kwargs.setdefault(
        "image_file",
        heartbeat_file.with_name(f"{heartbeat_file.stem}-images.json"),
    )
    kwargs.setdefault(
        "metrics_file",
        heartbeat_file.with_name(f"{heartbeat_file.stem}-metrics.sqlite"),
    )
    server = _build_server(*args, **kwargs)
    if not explicit_public_auth:
        server.RequestHandlerClass._check_authorized = lambda _self: True
        server.RequestHandlerClass._check_heartbeat_authorized = lambda _self: True
    server.RequestHandlerClass.services.heartbeats.identity_error = lambda _heartbeat: None
    return server


def build_builder_node_agent_server(*args, **kwargs):
    kwargs.setdefault("node_control_bearer_token", "test-node-secret")
    kwargs.setdefault("deployment_id", "test-deployment")
    kwargs.setdefault("image_runtime", DockerImageRuntime(dry_run=True))
    server = _build_builder_node_agent_server(*args, **kwargs)
    server.RequestHandlerClass._check_node_control_authorized = lambda _self: True
    return server


def _sandbox_route(**kwargs) -> SandboxRoute:
    """Build a route with the canonical fenced identity required by the store."""

    raw_spec = dict(kwargs.get("spec") or {})
    raw_spec.setdefault("id", kwargs.get("sandbox_id"))
    kwargs["spec"] = raw_spec
    kwargs.setdefault("resources", ResourceQuantity())
    kwargs.setdefault("state", "unknown")
    kwargs.setdefault("generation", 1)
    kwargs.setdefault("create_operation_id", "00000000-0000-4000-8000-000000000001")
    if "spec_hash" not in kwargs:
        try:
            kwargs["spec_hash"] = sandbox_spec_fingerprint(
                SandboxSpec.from_dict(raw_spec)
            )
        except ValueError:
            kwargs["spec_hash"] = "a" * 64
    return SandboxRoute(**kwargs)


def _portable_snapshot(
    sandbox_id: str,
    *,
    generation: int = 1,
    create_operation_id: str = "00000000-0000-4000-8000-000000000001",
) -> StorageNativeMigration:
    spec = SandboxSpec.from_dict(
        {
            "id": sandbox_id,
            "image": "registry.test/image@sha256:" + "1" * 64,
            "parkable": True,
            "memory_mb": 1024,
            "disk_mb": 2048,
            "network": "none",
        }
    )
    runtime = HibernationRuntimeFingerprint(
        runsc_sha256="2" * 64,
        runsc_commit="3" * 40,
        platform="systrap",
        architecture="x86_64",
        page_size=4096,
        cpu_features_sha256="4" * 64,
        boot_config_sha256="5" * 64,
        rootfs_sha256="6" * 64,
    )
    files = tuple(
        HibernationArtifactFile(name, role, 1, 1)
        for name, role in (
            ("application_memory.img", HibernationFileRole.MAIN_MEMORY),
            ("checkpoint.img", HibernationFileRole.KERNEL_STATE),
            ("pages_meta.img", HibernationFileRole.ALLOCATOR_METADATA),
        )
    )
    return StorageNativeMigration(
        manifest=StorageNativeSandboxManifest(
            spec=spec,
            sandbox_generation=generation,
            create_operation_id=create_operation_id,
            hibernation_generation=1,
            park_operation_id="park:test",
            captured_ns=1,
            runtime=runtime,
            source_manifest_sha256="7" * 64,
            source_guest_ip=None,
            connection_policy="none",
            files=files,
        ),
        publication=StorageSnapshotPublication(
            manifest_digest="sha256:" + "8" * 64,
            tag=f"{sandbox_id}-{generation}",
            repository="snapshots",
            repo_blob_url="https://registry.test/v2/snapshots/blobs",
            virtual_size=4096,
            layers=(
                PublishedStorageLayer(
                    digest="sha256:" + "9" * 64,
                    size=4096,
                ),
            ),
        ),
    )


def _seed_gateway_node(
    test: unittest.TestCase,
    root: Path,
    *,
    node_url: str,
    sandbox_id: str,
    capabilities: tuple[str, ...] = ("sandbox", "disk-quota"),
) -> tuple[Path, Path]:
    """Install one canonical heartbeat and matching route for proxy tests."""

    heartbeat_file = root / "control-state.sqlite"
    route_file = root / "routes.sqlite"
    route = routing_store_for(test, route_file).upsert_sandbox(
        _sandbox_route(
            sandbox_id=sandbox_id,
            node_id="node-1",
            job_id="job-1",
            node_url=node_url,
            node_epoch="epoch-1",
            state="running",
        )
    )
    ControlStateStore(heartbeat_file).upsert_heartbeat(
        build_heartbeat(
            node_id=route.node_id,
            job_id=route.job_id,
            node_url=route.node_url,
            node_epoch=route.node_epoch,
            active_sandboxes=1,
            capabilities=capabilities,
            inventory=(
                SandboxInventoryEntry(
                    sandbox_id=route.sandbox_id,
                    state=route.state,
                    resources=route.resources,
                    generation=route.generation,
                    operation_id=route.create_operation_id,
                    spec_hash=route.spec_hash,
                ),
            ),
            inventory_complete=True,
        )
    )
    return heartbeat_file, route_file


@contextmanager
def _temporary_root():
    with TemporaryDirectory() as raw_dir:
        yield Path(raw_dir)


def _gateway_server(test: unittest.TestCase, root: Path, *, heartbeat_file: Path | None = None, **kwargs):
    return build_server(
        test,
        "127.0.0.1",
        0,
        heartbeat_file or root / "control-state.sqlite",
        **kwargs,
    )


@contextmanager
def _running_server(server: ThreadingHTTPServer):
    thread = Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    thread.start()
    try:
        host, port = server.server_address
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        thread.join(timeout=1)
        server.server_close()


class ContextRecordingRuntime(DockerImageRuntime):
    def __init__(self) -> None:
        super().__init__(dry_run=True)
        self.context_paths: list[Path] = []
        self.dockerfiles: list[bytes] = []

    def build(self, spec, *, push=False, on_output=None):
        context_path = Path(spec.context_path)
        self.context_paths.append(context_path)
        self.dockerfiles.append((context_path / spec.dockerfile).read_bytes())
        return super().build(spec, push=push, on_output=on_output)


def _tar_gz_context(files: dict[str, bytes]) -> bytes:
    output = BytesIO()
    with tarfile.open(fileobj=output, mode="w:gz") as archive:
        for name, payload in sorted(files.items()):
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            info.mode = 0o644
            info.mtime = 0
            archive.addfile(info, BytesIO(payload))
    return output.getvalue()


def _store_build_context(server, archive: bytes) -> dict[str, object]:
    digest = f"sha256:{hashlib.sha256(archive).hexdigest()}"
    server.RequestHandlerClass.build_context_store.put_with_status(
        digest,
        BytesIO(archive),
        content_length=len(archive),
    )
    return {
        "context_path": ".",
        "context_archive_digest": digest,
        "context_archive_format": "tar.gz",
        "context_archive_size": len(archive),
    }


def _prepare_wake_route(handler, route):
    """Exercise the HTTP adapter's canonical preparation and return its route."""
    prepared = handler._prepare_wake_placement(route)
    return prepared[0] if prepared is not None else None


class ControlPlaneTests(unittest.TestCase):
    def test_create_pipeline_target_is_bound_from_configuration(self) -> None:
        with _temporary_root() as root:
            server = _gateway_server(self,
                root,
                create_target_concurrency_per_node=3,
            )
            try:
                self.assertEqual(
                    server.RequestHandlerClass.services.groups.budget,
                    group_budget(3),
                )
            finally:
                server.server_close()

            with self.assertRaisesRegex(ValueError, "must be positive"):
                _gateway_server(self, root, create_target_concurrency_per_node=0)

    def test_create_confirmation_survives_delayed_absent_inventory(self) -> None:
        spec = SandboxSpec.from_dict(SandboxSpec(id="confirmed-create", image="busybox", cpus=1, memory_mb=512).to_dict())
        with _temporary_root() as root:
            routing = routing_store_for(self, root / "routes.sqlite")
            route = routing.upsert_sandbox(_sandbox_route(
                sandbox_id=spec.id, node_id="node-1", job_id="job-1",
                node_url="http://node-1:8090", resources=spec.requested_resources(),
                spec=spec.to_dict(), state="creating", node_epoch="boot-1",
                activity_epoch=10, spec_hash=sandbox_spec_fingerprint(spec),
            ))
            record = dict(spec=spec.to_dict(), state="running", generation=route.generation,
                          operation_id=route.create_operation_id, spec_hash=route.spec_hash,
                          node_epoch="boot-1", activity_epoch=21)
            routing.upsert_sandbox(control_plane.route_with_sandbox_record(route, record))
            # Sampled while create was pending (revision 20), received after
            # confirmation. Receipt timestamps alone cannot prove absence.
            removed, _ = routing.reconcile_sandboxes_for_node(
                route.node_url, [], node_id=route.node_id, job_id=route.job_id,
                reported_sandbox_ids=[], observed_at=(utc_now() + timedelta(seconds=1)).isoformat(),
                node_epoch="boot-1", activity_epoch=20,
            )
            self.assertEqual(removed, [])
            self.assertEqual(routing.get_sandbox_readonly(spec.id).state, "running")
            # A truly newer inventory still proves absence.
            removed, _ = routing.reconcile_sandboxes_for_node(
                route.node_url, [], node_id=route.node_id, job_id=route.job_id,
                reported_sandbox_ids=[], observed_at=(utc_now() + timedelta(seconds=2)).isoformat(),
                node_epoch="boot-1", activity_epoch=22,
            )
            self.assertEqual([r.sandbox_id for r in removed], [spec.id])
            with self.assertRaisesRegex(ValueError, "another node boot"):
                control_plane.route_with_sandbox_record(route, dict(record, node_epoch="retired-boot"))

    def test_image_reference_kind_header_controls_bare_resolution(self) -> None:
        handler = object.__new__(control_plane.ControlPlaneHandler)
        handler.services = gateway_services(
            image_manager=Mock(get_image=Mock(return_value=None)),
            registry_url="", registry_worker_url="",
        )
        cache_reads = 0

        def complete_empty_inventory(_ex) -> ImageInventorySnapshot:
            nonlocal cache_reads
            cache_reads += 1
            return ImageInventorySnapshot.from_records(
                [],
                complete=True,
            )

        handler.services.images.cached_raw_inventory = complete_empty_inventory

        handler.headers = {
            image_resolution.IMAGE_REFERENCE_KIND_HEADER: "registry",
        }
        registry_ref, registry_error = handler._resolve_request_image_reference(
            "busybox"
        )
        self.assertEqual(registry_ref, "busybox")
        self.assertIsNone(registry_error)
        self.assertEqual(cache_reads, 0)

        for explicit_auto in (False, True):
            with self.subTest(explicit_auto=explicit_auto):
                handler.headers = (
                    {image_resolution.IMAGE_REFERENCE_KIND_HEADER: "auto"}
                    if explicit_auto
                    else {}
                )
                auto_ref, auto_error = handler._resolve_request_image_reference(
                    "busybox"
                )
                self.assertEqual(auto_ref, "busybox")
                self.assertIsNone(auto_error)

        handler.headers = {image_resolution.IMAGE_REFERENCE_KIND_HEADER: "name"}
        name_ref, name_error = handler._resolve_request_image_reference("busybox")
        self.assertEqual(name_ref, "busybox")
        self.assertIsNotNone(name_error)
        assert name_error is not None
        self.assertEqual(name_error["error_code"], "image_id_not_found")
        self.assertFalse(name_error["retryable"])

        handler.headers = {image_resolution.IMAGE_REFERENCE_KIND_HEADER: "invalid"}
        _invalid_ref, invalid_error = handler._resolve_request_image_reference(
            "busybox"
        )
        self.assertIsNotNone(invalid_error)
        assert invalid_error is not None
        self.assertEqual(invalid_error["error_code"], "invalid_image_reference_kind")
        self.assertFalse(invalid_error["retryable"])

    def test_managed_registry_digest_protection_failure_returns_retryable_503(
        self,
    ) -> None:
        with _temporary_root() as root:
            gateway = _gateway_server(self,
                root,
                registry_url="http://registry.example",
            )
            # Set after build_server: the request reads the shared use case.
            gateway.RequestHandlerClass.services.images.managed_manifest_digest = (
                lambda _image: ""
            )
            digest_ref = "registry.example/team/image@sha256:" + "a" * 64
            with _running_server(gateway) as base:
                response = self._json_request(
                    f"{base}/v1/images/pull",
                    method="POST",
                    payload={"image": digest_ref},
                    headers={
                        image_resolution.IMAGE_REFERENCE_KIND_HEADER: "registry",
                    },
                    allow_error=True,
                )

        self.assertEqual(response["status"], HTTPStatus.SERVICE_UNAVAILABLE)
        self.assertEqual(
            response["body"]["error_code"],
            image_resolution.MANAGED_REGISTRY_DIGEST_PROTECTION_UNAVAILABLE_ERROR_CODE,
        )
        self.assertTrue(response["body"]["retryable"])
        self.assertEqual(response["headers"]["Retry-After"], "1")
        self.assertEqual(
            response["headers"]["X-UCloud-Sandbox-Retryable"],
            "true",
        )

    def test_image_id_resolution_enriches_only_matching_raw_records(self) -> None:
        images = gateway_services(
            image_manager=Mock(get_image=Mock(return_value=None)),
            registry_url="", registry_worker_url="",
        ).images
        images.inventory_cache = ImageInventoryCache(ttl_seconds=5.0, clock=lambda: 0.0)
        records = [
            {
                "id": f"nonmatching-{index}",
                "tag": f"registry.example/images/nonmatching-{index}:latest",
                "source": "registry",
            }
            for index in range(100)
        ]
        records.append(
            {
                "id": "image-target",
                "tag": "registry.example/images/target:latest",
                "source": "registry",
            }
        )
        images.load_raw_inventory = lambda _ex: (
            ImageInventorySnapshot.from_records(records, complete=True)
        )
        images.managed_manifest_digest = lambda _image: ""
        checked: list[str] = []
        enriched: list[str] = []

        def manifest_missing(record: dict[str, object]) -> bool:
            checked.append(str(record["id"]))
            return False

        def enrich(record: dict[str, object]) -> dict[str, object]:
            enriched.append(str(record["id"]))
            return dict(record)

        images.record_missing_manifest = manifest_missing
        images.record_with_digest = enrich

        resolved, resolution_error = images.resolve(None, "image-target", reference_kind="name")

        self.assertEqual(resolved, "registry.example/images/target:latest")
        self.assertIsNone(resolution_error)
        self.assertEqual(checked, ["image-target"])
        self.assertEqual(enriched, ["image-target"])

    def test_heartbeat_storage_contention_is_retryable_and_next_receipt_succeeds(self):
        with _temporary_root() as root:
            server = _gateway_server(self, root, deployment_id="prod-a")
            heartbeat = build_heartbeat(
                job_id="job-1", node_id="node-1", deployment_id="prod-a",
            )

            def busy(_heartbeat):
                raise ValueError("control state is unreadable") from sqlite3.OperationalError(
                    "database is locked"
                )

            with _running_server(server) as server_url:
                endpoint = f"{server_url}/v1/nodes/heartbeat"
                heartbeats = server.RequestHandlerClass.services.heartbeats
                with patch.object(heartbeats.store, "receive_heartbeat", side_effect=busy):
                    response = post_heartbeat(endpoint, heartbeat)
                recovered = post_heartbeat(endpoint, heartbeat)
            self.assertEqual(response.status, 503)
            self.assertTrue(response.payload["retryable"])
            self.assertEqual(response.payload["error_code"], "heartbeat_storage_busy")
            self.assertEqual(recovered.status, 200)

    def test_a_retired_boot_heartbeat_is_answered_with_the_stored_state(self):
        with _temporary_root() as root:
            server = _gateway_server(self, root)
            boot = build_heartbeat(job_id="job-1", node_id="node-1", node_epoch="boot-1")
            with _running_server(server) as server_url:
                endpoint = f"{server_url}/v1/nodes/heartbeat"
                first = post_heartbeat(endpoint, boot)
                restarted = post_heartbeat(endpoint, replace(boot, node_epoch="boot-2"))
                # The retired boot is answered with the stored state, unchanged.
                retired = post_heartbeat(endpoint, boot)
        self.assertEqual([first.status, restarted.status, retired.status], [200, 200, 200])
        self.assertEqual(retired.payload["node"]["node_epoch"], "boot-2")

    def test_gateway_stamps_heartbeat_receipt_time_and_enforces_deployment(
        self,
    ) -> None:
        with _temporary_root() as root:
            heartbeat_file = root / "control-state.sqlite"
            server = _gateway_server(self,
                root,
                heartbeat_file=heartbeat_file,
                deployment_id="prod-a",
            )
            with _running_server(server) as server_url:
                base = f"{server_url}/v1/nodes/heartbeat"
                rejected = post_heartbeat(
                    base,
                    build_heartbeat(
                        job_id="wrong-job",
                        node_id="wrong-node",
                        deployment_id="prod-b",
                    ),
                )
                future = utc_now() + timedelta(days=30)
                before = utc_now()
                accepted = post_heartbeat(
                    base,
                    build_heartbeat(
                        job_id="job-1",
                        node_id="node-1",
                        deployment_id="prod-a",
                        now=future,
                    ),
                )
                after = utc_now()
                stored = ControlStateStore(heartbeat_file).load_heartbeats()["job-1"]

        self.assertEqual(rejected.status, 403)
        self.assertEqual(accepted.status, 200)
        self.assertEqual(stored.reported_at, future)
        self.assertIsNotNone(stored.received_at)
        self.assertGreaterEqual(stored.received_at, before)
        self.assertLessEqual(stored.received_at, after)
        self.assertEqual(stored.updated_at, stored.received_at)
        self.assertTrue(stored.is_fresh(after, 5))

    def test_ublk_device_limit_accounts_for_inflight_route_reservations(self) -> None:
        heartbeat = build_heartbeat(
            node_id="node-1",
            job_id="job-1",
            node_url="http://node-1:8090",
            capabilities=("sandbox", "disk-quota", "storage-native-v1"),
            total_resources=ResourceQuantity(
                vcpu=32,
                memory_mb=96 * 1024,
                disk_mb=1_000_000,
            ),
            runtime_metrics=NodeRuntimeMetrics(
                collected_at=utc_now(),
                cpu_percent=0.0,
                cpu_count=32,
                memory_total_mb=96 * 1024,
                memory_available_mb=96 * 1024,
                storage_hard_capacity_mb=1_000_000,
                storage_ublk_active_devices=63,
                storage_ublk_live_devices=64,
                storage_ublk_max_devices=64,
            ),
            inventory=(),
            inventory_complete=True,
        )
        requested = ResourceQuantity(vcpu=1, memory_mb=512, disk_mb=1024)
        inflight = _sandbox_route(
            sandbox_id="inflight",
            node_id=heartbeat.node_id,
            job_id=heartbeat.job_id,
            node_url=heartbeat.node_url or "",
            resources=requested,
            state="creating",
        )

        self.assertTrue(placement.node_can_fit(heartbeat, requested, []))
        self.assertFalse(placement.node_can_fit(heartbeat, requested, [inflight]))
        self.assertFalse(
            placement.node_can_fit(
                replace(
                    heartbeat,
                    runtime_metrics=replace(
                        heartbeat.runtime_metrics,
                        storage_ublk_active_devices=64,
                    ),
                ),
                requested,
                [],
            )
        )

    def test_gateway_hides_stale_private_registry_image_records(self) -> None:
        class MissingManifestRegistryHandler(BaseHTTPRequestHandler):
            def do_HEAD(self) -> None:
                if self.path.startswith("/v2/prime-rl/missing/manifests/latest"):
                    self.send_response(404)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Docker-Content-Digest", "sha256:ok")
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        with _temporary_root() as raw_path:
            image_file = raw_path / "images.json"
            registry = ThreadingHTTPServer(
                ("127.0.0.1", 0),
                MissingManifestRegistryHandler,
            )
            with _running_server(registry):
                registry_host, registry_port = registry.server_address
                now = utc_now()
                ImageStore(image_file).upsert(
                    ImageRecord(
                        id="missing",
                        tag=(
                            f"{registry_host}:{registry_port}/prime-rl/missing:latest"
                        ),
                        source="build:/tmp/missing",
                        state="available",
                        created_at=now,
                        updated_at=now,
                        pushed=True,
                    )
                )
                gateway = _gateway_server(self,
                    raw_path,
                    routing_file=raw_path / "routes.sqlite",
                    image_file=image_file,
                    registry_url=f"http://{registry_host}:{registry_port}",
                )
                with _running_server(gateway) as gateway_url:
                    images = self._json_request(f"{gateway_url}/v1/images")

            self.assertEqual(images["images"], [])
            self.assertEqual(ImageStore(image_file).load(), {})

    def test_gateway_lists_sandboxes_from_cache_unless_refresh_requested(
        self,
    ) -> None:
        canonical_spec = {
            "id": "cached-one",
            "image": "busybox",
            "labels": {"run": "r1"},
            "memory_mb": 512,
            "disk_mb": 1024,
        }
        spec_hash = sandbox_spec_fingerprint(SandboxSpec.from_dict(canonical_spec))

        class ListingNode(BaseHTTPRequestHandler):
            listed = Event()
            invalid_storage = False

            def do_GET(self) -> None:
                if self.path.split("?", 1)[0] == "/v1/sandboxes":
                    self.listed.set()
                    record = {
                        "spec": canonical_spec,
                        "state": "running",
                        "generation": 1,
                        "operation_id": "00000000-0000-4000-8000-000000000001",
                        "spec_hash": spec_hash,
                    }
                    if type(self).invalid_storage:
                        record["storage_schema"] = "invalid-storage"
                    self._write_json({"sandboxes": [record]})
                    return
                self.send_response(404)
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:
                del format, args

            def _write_json(self, payload: dict[str, object]) -> None:
                body = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        with _temporary_root() as raw_path:
            route_file = raw_path / "routes.sqlite"
            node = ThreadingHTTPServer(("127.0.0.1", 0), ListingNode)
            with _running_server(node) as node_url:
                routing_store_for(self, route_file).upsert_sandbox(
                    _sandbox_route(
                        sandbox_id="cached-one",
                        node_id="node-1",
                        job_id="job-1",
                        node_url=node_url,
                        resources=ResourceQuantity(
                            vcpu=1.0,
                            memory_mb=512,
                            disk_mb=1024,
                        ),
                        spec=canonical_spec,
                        state="running",
                        generation=1,
                        create_operation_id=("00000000-0000-4000-8000-000000000001"),
                        spec_hash=spec_hash,
                    )
                )
                gateway = _gateway_server(self,
                    raw_path,
                    routing_file=route_file,
                )
                with _running_server(gateway) as base:
                    result = post_heartbeat(
                        f"{base}/v1/nodes/heartbeat",
                        build_heartbeat(
                            job_id="job-1",
                            node_id="node-1",
                            node_url=node_url,
                            active_sandboxes=1,
                            capabilities=("sandbox", "image-cache", "disk-quota"),
                            total_resources=ResourceQuantity(
                                vcpu=4,
                                memory_mb=4096,
                                disk_mb=8192,
                            ),
                        ),
                    )
                    self.assertEqual(result.status, 200)
                    cached = self._json_request(f"{base}/v1/sandboxes")
                    self.assertFalse(ListingNode.listed.is_set())
                    refreshed = self._json_request(f"{base}/v1/sandboxes?refresh=true")
                    ListingNode.invalid_storage = True
                    malformed = self._json_request(f"{base}/v1/sandboxes?refresh=true")
                    stored = routing_store_for(self, route_file).get_sandbox("cached-one")

        self.assertTrue(cached["cached"])
        self.assertEqual(cached["sandboxes"][0]["id"], "cached-one")
        self.assertEqual(cached["sandboxes"][0]["state"], "running")
        self.assertEqual(cached["sandboxes"][0]["image"], "busybox")
        self.assertEqual(cached["sandboxes"][0]["labels"], {"run": "r1"})
        self.assertFalse(cached["sandboxes"][0]["route_only"])
        self.assertTrue(ListingNode.listed.is_set())
        self.assertFalse(refreshed["cached"])
        self.assertEqual(refreshed["sandboxes"][0]["spec"]["id"], "cached-one")
        self.assertEqual(malformed["sandboxes"], [])
        self.assertEqual(stored.state if stored is not None else None, "running")

    def test_gateway_rejects_unavailable_registry_usage_state(self) -> None:
        with _temporary_root() as raw_path:
            usage_path = raw_path / "registry-usage.json"
            usage_path.mkdir()
            with self.assertRaisesRegex(
                ValueError,
                "registry usage database is invalid or unavailable",
            ):
                _gateway_server(self,
                    raw_path,
                    registry_usage_file=usage_path,
                )

    def test_gateway_sdk_and_heartbeat_tokens_are_channel_scoped(self) -> None:
        with _temporary_root() as root:
            gateway = _build_server(
                "127.0.0.1",
                0,
                root / "control-state.sqlite",
                routing_file=postgres_routing_file(self, root / "routes.sqlite"),
                image_file=root / "images.json",
                metrics_file=root / "metrics.sqlite",
                gateway_bearer_token="gateway-secret",
                sandbox_api_token="sandbox-api-secret",
                heartbeat_bearer_token="heartbeat-secret",
                node_control_bearer_token="node-secret",
                deployment_id="test-deployment",
            )
            with _running_server(gateway) as base:
                heartbeat = build_heartbeat(
                    job_id="job-1",
                    node_id="node-1",
                    node_url="http://node-1:8090",
                    node_epoch="boot-1",
                    activity_epoch=100,
                    deployment_id="test-deployment",
                )
                no_token = post_heartbeat(
                    f"{base}/v1/nodes/heartbeat",
                    heartbeat,
                )
                gateway_token_on_heartbeat = post_heartbeat_with_headers(
                    f"{base}/v1/nodes/heartbeat",
                    heartbeat,
                    {"Authorization": "Bearer gateway-secret"},
                )
                public_header_on_heartbeat = post_heartbeat_with_headers(
                    f"{base}/v1/nodes/heartbeat",
                    heartbeat,
                    {"X-UCloud-Sandbox-Token": "heartbeat-secret"},
                )
                accepted_heartbeat = post_heartbeat_with_headers(
                    f"{base}/v1/nodes/heartbeat",
                    heartbeat,
                    {"Authorization": "Bearer heartbeat-secret"},
                )
                heartbeat_token_on_gateway = self._json_request(
                    f"{base}/v1/nodes",
                    headers={"Authorization": "Bearer heartbeat-secret"},
                    allow_error=True,
                )
                gateway_token_on_gateway = self._json_request(
                    f"{base}/v1/nodes",
                    headers={"Authorization": "Bearer gateway-secret"},
                )
                sdk_token_on_sandbox_api = self._json_request(
                    f"{base}/v1/sandboxes",
                    headers={"X-UCloud-Sandbox-Token": "sandbox-api-secret"},
                )
                sdk_bearer_on_sandbox_api = self._json_request(
                    f"{base}/v1/sandboxes",
                    headers={"Authorization": "Bearer sandbox-api-secret"},
                )
                sdk_token_on_operator_api = self._json_request(
                    f"{base}/v1/nodes",
                    headers={"X-UCloud-Sandbox-Token": "sandbox-api-secret"},
                    allow_error=True,
                )
                gateway_token_in_public_link_header = self._json_request(
                    f"{base}/v1/sandboxes",
                    headers={"X-UCloud-Sandbox-Token": "gateway-secret"},
                )

        self.assertEqual(no_token.status, 401)
        self.assertEqual(gateway_token_on_heartbeat.status, 401)
        self.assertEqual(public_header_on_heartbeat.status, 401)
        self.assertEqual(accepted_heartbeat.status, 200)
        self.assertEqual(heartbeat_token_on_gateway["status"], 401)
        self.assertEqual(len(gateway_token_on_gateway["nodes"]), 1)
        self.assertEqual(sdk_token_on_sandbox_api["sandboxes"], [])
        self.assertEqual(sdk_bearer_on_sandbox_api["sandboxes"], [])
        self.assertEqual(sdk_token_on_operator_api["status"], 403)
        self.assertEqual(gateway_token_in_public_link_header["sandboxes"], [])

    def test_build_server_requires_distinct_nonempty_credentials(self) -> None:
        with _temporary_root() as root:
            for credentials in (
                {
                    "gateway_bearer_token": "",
                    "sandbox_api_token": "sandbox-api",
                    "heartbeat_bearer_token": "heartbeat",
                    "node_control_bearer_token": "node",
                },
                {
                    "gateway_bearer_token": "shared",
                    "sandbox_api_token": "sandbox-api",
                    "heartbeat_bearer_token": "shared",
                    "node_control_bearer_token": "node",
                },
                {
                    "gateway_bearer_token": "shared",
                    "sandbox_api_token": "shared",
                    "heartbeat_bearer_token": "heartbeat",
                    "node_control_bearer_token": "node",
                },
            ):
                with (
                    self.subTest(credentials=credentials),
                    self.assertRaises(ValueError),
                ):
                    _build_server(
                        "127.0.0.1",
                        0,
                        root / "control-state.sqlite",
                        routing_file=postgres_routing_file(self, root / "routes.sqlite"),
                        image_file=root / "images.json",
                        metrics_file=root / "metrics.sqlite",
                        deployment_id="test-deployment",
                        **credentials,
                    )

    def test_authenticated_malformed_heartbeat_returns_bad_request(self) -> None:
        with _temporary_root() as root:
            gateway = _build_server(
                "127.0.0.1",
                0,
                root / "control-state.sqlite",
                routing_file=postgres_routing_file(self, root / "routes.sqlite"),
                image_file=root / "images.json",
                metrics_file=root / "metrics.sqlite",
                gateway_bearer_token="gateway-secret",
                sandbox_api_token="sandbox-api-secret",
                heartbeat_bearer_token="heartbeat-secret",
                node_control_bearer_token="node-secret",
                deployment_id="test-deployment",
            )
            with _running_server(gateway) as gateway_url:
                response = self._json_request(
                    f"{gateway_url}/v1/nodes/heartbeat",
                    method="POST",
                    headers={"Authorization": "Bearer heartbeat-secret"},
                    payload={
                        "node_id": "node-1",
                        "job_id": "job-1",
                        "updated_at": utc_now().isoformat(),
                        "active_sandboxes": "not-an-integer",
                        "runtime_metrics": {
                            "collected_at": utc_now().isoformat(),
                            "cpu_count": "not-an-integer",
                        },
                    },
                    allow_error=True,
                )

        self.assertEqual(response["status"], 400)
        self.assertEqual(response["body"], {"error": "invalid heartbeat payload"})

    def test_heartbeat_rejects_node_url_owned_by_another_route(self) -> None:
        with _temporary_root() as root:
            route_file = root / "routes.sqlite"
            routing_store_for(self, route_file).upsert_sandbox(
                _sandbox_route(
                    sandbox_id="sandbox-1",
                    node_id="node-2",
                    job_id="job-2",
                    node_url="http://shared-node:8090",
                    generation=1,
                    create_operation_id="create-1",
                    spec_hash="a" * 64,
                )
            )
            gateway = _build_server(
                "127.0.0.1",
                0,
                root / "control-state.sqlite",
                routing_file=postgres_routing_file(self, route_file),
                image_file=root / "images.json",
                metrics_file=root / "metrics.sqlite",
                gateway_bearer_token="gateway-secret",
                sandbox_api_token="sandbox-api-secret",
                heartbeat_bearer_token="heartbeat-secret",
                node_control_bearer_token="node-secret",
                deployment_id="prod",
            )
            with _running_server(gateway) as gateway_url:
                response = post_heartbeat_with_headers(
                    f"{gateway_url}/v1/nodes/heartbeat",
                    build_heartbeat(
                        job_id="job-1",
                        node_id="node-1",
                        node_url="http://shared-node:8090/",
                        node_epoch="boot-1",
                        activity_epoch=100,
                        deployment_id="prod",
                    ),
                    {"Authorization": "Bearer heartbeat-secret"},
                )
            stored = ControlStateStore(root / "control-state.sqlite").load_heartbeats()

        self.assertEqual(response.status, 403)
        self.assertEqual(stored, {})

    def test_metrics_snapshot_needs_the_gateway_token(self) -> None:
        with _temporary_root() as root:
            gateway = _gateway_server(self,
                root,
                routing_file=root / "routes.sqlite",
                gateway_bearer_token="secret-token",
                metrics_file=root / "metrics.sqlite",
            )
            with _running_server(gateway) as base:
                unauthorized_metrics = self._json_request(
                    f"{base}/v1/metrics",
                    allow_error=True,
                )
                unauthorized_root = self._json_request(f"{base}/", allow_error=True)
                authorized_metrics = self._json_request(
                    f"{base}/v1/metrics",
                    headers={"Authorization": "Bearer secret-token"},
                )

        self.assertEqual(unauthorized_metrics["status"], 401)
        self.assertEqual(unauthorized_root["status"], 401)
        self.assertEqual(authorized_metrics["nodes"]["total"], 0)
        self.assertFalse(authorized_metrics["telemetry"]["enabled"])
        self.assertNotIn("traces", authorized_metrics)

    def test_prometheus_metrics_need_the_gateway_token(self) -> None:
        with _temporary_root() as root:
            gateway = _gateway_server(self,
                root,
                routing_file=root / "routes.sqlite",
                gateway_bearer_token="secret-token",
                sandbox_api_token="sandbox-api-secret",
                metrics_file=root / "metrics.sqlite",
            )
            with _running_server(gateway) as base:
                statuses = {}
                for name, token in (("none", None), ("sdk", "sandbox-api-secret")):
                    try:
                        request.urlopen(request.Request(
                            f"{base}/v1/metrics/prometheus",
                            headers={"Authorization": f"Bearer {token}"} if token else {},
                        ), timeout=5)
                    except error.HTTPError as exc:
                        statuses[name] = exc.code
                        exc.close()
                with request.urlopen(request.Request(
                    f"{base}/v1/metrics/prometheus",
                    headers={"Authorization": "Bearer secret-token"},
                ), timeout=5) as response:
                    content_type = response.headers.get("Content-Type")
                    text = response.read().decode("utf-8")

        self.assertEqual(statuses, {"none": 401, "sdk": 403})
        self.assertTrue((content_type or "").startswith("text/plain; version=0.0.4"))
        self.assertIn('ucloud_fleet_nodes{state="total"} 0', text)

    def test_external_registry_images_do_not_use_managed_registry_leases(self) -> None:
        class RejectingRegistryUsageStore:
            def __getattr__(self, name: str):
                raise AssertionError(
                    f"external image reached usage store through {name}"
                )

        with _temporary_root() as raw_path:
            gateway = _gateway_server(self,
                raw_path,
                registry_url="http://gateway.internal:5000",
                registry_worker_url="http://gateway-worker.internal:5000",
                registry_usage_file=raw_path / "registry-usage.sqlite",
            )
            try:
                refs = gateway.RequestHandlerClass.services.registry_refs
                refs.usage_store = RejectingRegistryUsageStore()
                image = "ghcr.io/astral-sh/uv:python3.12-bookworm-slim"
                route = _sandbox_route(
                    sandbox_id="external-image",
                    node_id="node-1",
                    job_id="job-1",
                    node_url="http://node-1:8090",
                    spec={"id": "external-image", "image": image},
                )

                refs.ensure_image_lease(
                    image,
                    "external-image-pull",
                    touch=True,
                )
                refs.ensure_route_reference(route, touch=True)
                refs.record_image_used(image)
            finally:
                gateway.server_close()

    def test_explicit_managed_digest_fails_closed_without_protection_tag(
        self,
    ) -> None:
        digest = "sha256:" + "7" * 64
        with _temporary_root() as raw_path:
            gateway = _gateway_server(self,
                raw_path,
                routing_file=raw_path / "routes.sqlite",
                registry_url="http://registry.invalid:5000",
            )
            with _running_server(gateway) as base:
                with patch.object(
                    RegistryClient,
                    "ensure_digest_protection_tag",
                    side_effect=OSError("registry unavailable"),
                ):
                    prepared = self._json_request(
                        f"{base}/v1/capacity/prepare",
                        method="POST",
                        payload={
                            "id": "unprotected-digest",
                            "count": 1,
                            "ttl_seconds": 60,
                            "image": (f"registry.invalid:5000/repo/a:v1@{digest}"),
                            "cpus": 1,
                            "memory_mb": 512,
                        },
                        allow_error=True,
                    )
                stored_prepared = routing_store_for(self, raw_path / "routes.sqlite").prepared_capacity()

        self.assertEqual(prepared["status"], HTTPStatus.SERVICE_UNAVAILABLE)
        self.assertEqual(
            prepared["body"]["error_code"],
            image_resolution.MANAGED_REGISTRY_DIGEST_PROTECTION_UNAVAILABLE_ERROR_CODE,
        )
        self.assertTrue(prepared["body"]["retryable"])
        self.assertEqual(prepared["headers"]["Retry-After"], "1")
        self.assertEqual(
            prepared["headers"]["X-UCloud-Sandbox-Retryable"],
            "true",
        )
        self.assertEqual(stored_prepared, [])

    def test_failed_sandbox_pull_persists_incarnation_demand_until_cancel(self) -> None:
        with _temporary_root() as raw_path:
            route_file = raw_path / "routes.sqlite"
            gateway = _gateway_server(self,
                raw_path,
                routing_file=route_file,
            )
            gateway.RequestHandlerClass._ensure_image_on_node = (  # type: ignore[attr-defined]
                lambda _self, _heartbeat, _image, _root=None: control_plane.ProxiedResponse(
                    502,
                    {"Content-Type": "application/json"},
                    b'{"error":"registry unavailable"}',
                )
            )
            with _running_server(gateway) as base:
                self.assertEqual(
                    post_heartbeat(
                        f"{base}/v1/nodes/heartbeat",
                        build_heartbeat(
                            job_id="job-1",
                            node_id="node-1",
                            node_url="http://node-1.invalid:8090",
                            capabilities=("sandbox", "image-cache", "disk-quota"),
                            cached_images=(),
                            total_resources=ResourceQuantity(
                                vcpu=4,
                                memory_mb=4096,
                                disk_mb=8192,
                            ),
                            inventory=(),
                            inventory_complete=True,
                        ),
                    ).status,
                    200,
                )
                failed = self._json_request(
                    f"{base}/v1/sandboxes",
                    method="POST",
                    payload={
                        "id": "pull-failed",
                        "image": "busybox",
                        "cpus": 1,
                        "memory_mb": 512,
                        "disk_mb": 1024,
                    },
                    allow_error=True,
                )
                pending = routing_store_for(self, route_file).get_pending("pull-failed")
                route = routing_store_for(self, route_file).get_sandbox("pull-failed")
                demand = self._json_request(f"{base}/v1/demand")
                canceled = self._json_request(
                    f"{base}/v1/sandboxes/pull-failed",
                    method="DELETE",
                )
                pending_after_cancel = routing_store_for(self, route_file).get_pending(
                    "pull-failed"
                )

        self.assertEqual(failed["status"], 502)
        self.assertIsNone(route)
        self.assertIsNotNone(pending)
        assert pending is not None
        self.assertEqual(pending.generation, 1)
        self.assertTrue(pending.operation_id.startswith("create-"))
        self.assertTrue(pending.spec_hash)
        self.assertEqual(pending.failure_reason, "image_pull_http_502")
        self.assertEqual(demand["pending_resources"]["disk_mb"], 0)
        self.assertEqual(demand["pending_count"], 0)
        self.assertEqual(
            demand["suppressed_pending_resources"]["disk_mb"],
            1024,
        )
        self.assertEqual(demand["suppressed_pending_count"], 1)
        self.assertFalse(demand["pending"][0]["capacity_demand"])
        self.assertTrue(canceled["ok"])
        self.assertIsNone(pending_after_cancel)

    def test_gateway_bounds_buffered_node_responses(self) -> None:
        read_sizes: list[int | None] = []

        class OversizedResponse:
            status = 200
            headers: dict[str, str] = {"Content-Type": "application/json"}

            def __enter__(self) -> "OversizedResponse":
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def read(self, size: int | None = None) -> bytes:
                read_sizes.append(size)
                return b"x" * 9

        with _temporary_root() as root:
            heartbeat_file, route_file = _seed_gateway_node(self,
                root,
                node_url="http://node.invalid:8090",
                sandbox_id="bounded-one",
            )
            gateway = _gateway_server(self,
                root,
                heartbeat_file=heartbeat_file,
                routing_file=route_file,
            )
            with _running_server(gateway):
                host, port = gateway.server_address
                with (
                    patch.object(node_rpc, "DEFAULT_MAX_PROXY_RESPONSE_BYTES", 8),
                    patch.object(
                        node_rpc,
                        "_open_node_request",
                        return_value=OversizedResponse(),
                    ),
                ):
                    conn = HTTPConnection(host, port, timeout=5)
                    try:
                        conn.request("GET", "/v1/sandboxes/bounded-one")
                        response = conn.getresponse()
                        payload = json.loads(response.read().decode("utf-8"))
                    finally:
                        conn.close()

        self.assertEqual(response.status, 502)
        self.assertEqual(payload["max_bytes"], 8)
        self.assertEqual(read_sizes, [9])

    def test_atomic_allocation_spec_conflict_never_dispatches_to_node(self) -> None:
        class CountingNode(BaseHTTPRequestHandler):
            creates = 0

            def do_GET(self) -> None:
                body = json.dumps({"sandboxes": []}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self) -> None:
                type(self).creates += 1
                self.send_response(500)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        with _temporary_root() as raw_path:
            node = ThreadingHTTPServer(("127.0.0.1", 0), CountingNode)
            gateway = _gateway_server(self,
                raw_path,
                routing_file=raw_path / "routes.sqlite",
            )
            with (
                _running_server(node) as node_url,
                _running_server(gateway) as base,
            ):
                self.assertEqual(
                    post_heartbeat(
                        f"{base}/v1/nodes/heartbeat",
                        build_heartbeat(
                            job_id="job-1",
                            node_id="node-1",
                            node_url=node_url,
                            capabilities=("sandbox", "image-cache", "disk-quota"),
                            cached_images=("busybox",),
                            total_resources=ResourceQuantity(
                                vcpu=4, memory_mb=4096, disk_mb=8192
                            ),
                        ),
                    ).status,
                    200,
                )
                with patch.object(
                    RoutingStore,
                    "allocate_sandbox_create_with_pending",
                    side_effect=SandboxRouteConflictError("different spec"),
                ):
                    response = self._json_request(
                        f"{base}/v1/sandboxes",
                        method="POST",
                        payload={
                            "id": "raced",
                            "image": "busybox",
                            "cpus": 1,
                            "memory_mb": 512,
                            "disk_mb": 1024,
                        },
                        allow_error=True,
                    )

        self.assertEqual(response["status"], 409)
        self.assertEqual(CountingNode.creates, 0)

    def _json_request(
        self,
        url: str,
        *,
        method: str = "GET",
        payload: dict | None = None,
        headers: dict[str, str] | None = None,
        allow_error: bool = False,
    ) -> dict:
        body = None
        request_headers = dict(headers or {})
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
            request_headers["Content-Type"] = "application/json"
        req = request.Request(url, data=body, method=method, headers=request_headers)
        try:
            with request.urlopen(req, timeout=5) as response:
                return json.loads(response.read().decode("utf-8"))
        except error.HTTPError as exc:
            if not allow_error:
                raise
            return {
                "status": exc.code,
                "body": json.loads(exc.read().decode("utf-8")),
                "headers": dict(exc.headers),
            }


if __name__ == "__main__":
    unittest.main()
