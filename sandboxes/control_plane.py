from __future__ import annotations

import asyncio
from concurrent.futures import Future, TimeoutError as FutureTimeoutError
from contextlib import contextmanager
from dataclasses import replace
from http import HTTPStatus
import hashlib
import json
from pathlib import Path
import sqlite3
from threading import RLock, Thread
from typing import Any, Callable
from urllib import error, request
from urllib.parse import parse_qs, quote, urlparse
from uuid import uuid4

from .registry_disk import (
    REGISTRY_DISK_PRESSURE_ERROR_CODE,
    REGISTRY_DISK_RETRY_AFTER_SECONDS,
    RegistryDiskMonitor,
    registry_disk_pressure_payload,
)
from .image_import import (
    IMPORT_RETRY_AFTER_SECONDS,
    ImageImportSubmitter,
    import_build_context,
    import_image_id,
)
from .placement_accounting import (
    route_targets_node,
)

from .worker_receipts import (
    create_incarnation_unowned,
    route_with_sandbox_record,
    sandbox_create_request_body,
    sandbox_inventory_from_record,
    sandbox_record_matches_route,
)

from .admission import FairCapacity
from .build_context_store import (
    BuildContextBlobStore,
    BuildContextHttpHandler,
    build_context_digest_from_path,
)
from .deployment import service_health
# Patch node transport via node_rpc; its pools, limits and opener are not imported here.
from .gateway import node_rpc
from .gateway.auth import is_sdk_api_request, token_matches
from .gateway.build_service import BuildDispatch
from .gateway.create import (
    SANDBOX_CREATE_PROXY_TIMEOUT_SECONDS, is_duplicate_sandbox_response, node_create_rejection_reason,
)
from .gateway.fleet import heartbeat_has_image, node_metadata
from .gateway.groups import GROUP_PATH, group_id_from_path, parse_group_request
from .gateway.operator import CREATES_CANCEL_PATH, CREATES_PATH, drain_job_id_from_path
from .gateway.image_resolution import (
    TRANSIENT_IMAGE_RESOLUTION_ERROR_CODES, image_record_available_to_sandboxes,
    image_reference_kind_from_headers,
)
from .gateway.node_rpc import (
    DEFAULT_MAX_PROXY_ERROR_BYTES, DEFAULT_PROXY_TIMEOUT_SECONDS, NODE_CONNECT_TIMEOUT_SECONDS,
    PROXY_STREAM_CHUNK_BYTES, ProxiedResponse, ProxyResponseTooLargeError, async_proxy_response,
    node_request_headers, node_transport_error_response, proxy_content_length,
    proxy_response_too_large, read_bounded_proxy_body, structured_proxy_error,
)
from .gateway.registry_refs import (
    RegistryImageReferenceUnavailable, managed_registry_build_tag, registry_operation_lease_owner,
)
from .gateway.request_parsing import (
    builder_prepare_id_from_path, exec_session_id_from_path, image_build_key_from_path,
    image_build_cancel_key_from_path,
    prepare_id_from_path, prepared_resources_from_payload, sandbox_detach_id_from_path,
    sandbox_id_from_path, sandbox_migration_id_from_path, strict_positive_integer,
    truthy_query_param, validate_prepared_resources,
)
from .gateway.heartbeats import REBOOT_REAP_TIMEOUT_SECONDS
from .gateway.services import GatewayServices, build_services
from .gateway.state import GatewayRuntimeState
from .http_server import (
    DEFAULT_MAX_JSON_BODY_BYTES,
    HighBacklogThreadingHTTPServer,
    traced_http_request,
)
from .http_contract import SandboxHttpRoute, match_sandbox_http_route
from .images import (
    DockerImageRuntime,
    ImageManager,
    ImageRecord,
    ImageStore,
    uploaded_build_context_reference,
)
from .managed_registry import (
    RegistryUsageStore,
    manifest_digest_from_image_ref,
    registry_repository_tag_from_image_ref,
)
from .metrics import (
    BufferedMetricsStore,
    GatewayBusySampler,
    MetricsStore,
    build_metrics_snapshot,
    record_sandbox_scheduled,
)
from .metrics_prometheus import CONTENT_TYPE as PROMETHEUS_CONTENT_TYPE, render_snapshot
from .telemetry import Telemetry
from .models import (
    NodeHeartbeat,
    ResourceQuantity,
    SandboxInventoryEntry,
    ScalePolicy,
    sandbox_route_state_from_observation,
    utc_now,
)
from .control_state import ControlStateStore
from .wake_admission import WakeAdmission
from .wake_placement import (
    WakePlacement, WakeUnavailable,
)
from .exec_routing import (ExecRoutingService, ExecRouteUnavailable,
    heartbeat_proves_route_absent as _heartbeat_proves_route_absent)
from .exec_session_routes import ExecSessionRoutes
from .registry import (
    heartbeat_to_dict,
)
from .routing import (
    open_routing_store,
    ExecRoute,
    MAX_PREPARED_CAPACITY_COUNT,
    PendingSandboxDemand,
    ProgramRequestState,
    RoutingStore,
    SandboxGroup,
    SandboxRoute,
    is_portable_parked_route,
)
from .sandbox import SandboxSpec, sandbox_spec_fingerprint, sandbox_specs_match


DEFAULT_MAX_CONCURRENT_SANDBOX_CREATES = 0
DEFAULT_MAX_GATEWAY_HTTP_REQUEST_THREADS = 2048
SANDBOX_CREATE_BUSY_RETRY_AFTER_SECONDS = 2
SANDBOX_CREATE_IN_PROGRESS_RETRY_AFTER_SECONDS = 5
# Build execution is asynchronous. This timeout only covers proxying the build
# context and enqueueing the build on a builder node.
IMAGE_BUILD_PROXY_TIMEOUT_SECONDS = 30 * 60
IMAGE_PULL_PROXY_TIMEOUT_SECONDS = 30 * 60
IMAGE_PULL_RETRY_ATTEMPTS = 3
IMAGE_PULL_RETRY_BASE_DELAY_SECONDS = 0.25
# A create's "pull" is the image's attach on an immutable-environment worker
# (resolve and mount its components): seconds, not an OCI pull's minutes. A
# create waits for it, up to the admission wait, instead of polling the
# durable queue every 2 s (a warm 512 burst deferred ~100 creates/10 s so).
ENVIRONMENT_ATTACH_WAIT_SECONDS = 30.0
DEFAULT_MAX_PROXY_BODY_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_BUILD_CONTEXT_STORE_BYTES = 2 * 1024 * 1024 * 1024
_BUILD_CONTEXT_PROBE_MIN_BYTES = 1024 * 1024
# Contexts are usually tiny (a Dockerfile); a harness with hundreds of task
# images must not evict the one it was just told exists. Bytes still bound it.
DEFAULT_MAX_BUILD_CONTEXT_ENTRIES = 8192
DEFAULT_MAX_BUILD_CONTEXT_AGE_SECONDS = 24 * 60 * 60
NODE_RECONCILE_PROXY_TIMEOUT_SECONDS = 5
# Above the builder's own wait for a cancelled build to stop
# (images.BUILD_CANCEL_WAIT_SECONDS), which then answers 202.
IMAGE_BUILD_CANCEL_PROXY_TIMEOUT_SECONDS = 15
NODE_RECOVERY_PROXY_TIMEOUT_SECONDS = 5
SANDBOX_GENERATION_HEADER = "X-UCloud-Sandbox-Generation"
SANDBOX_OPERATION_ID_HEADER = "X-UCloud-Sandbox-Operation-Id"
SANDBOX_TRANSPORT_RESET_HEADER = "X-UCloud-Sandbox-Transport-Reset"
SANDBOX_TRANSPORT_EPOCH_HEADER = "X-UCloud-Sandbox-Transport-Epoch"
DEFAULT_METRICS_EVENT_LIMIT = 500
FULL_METRICS_EVENT_LIMIT = 10000
METRICS_RESPONSE_CACHE_TTL_SECONDS = 1.0


class SandboxShapeUnschedulableError(ValueError):
    def __init__(
        self,
        requested: ResourceQuantity,
        maximum: ResourceQuantity,
    ) -> None:
        super().__init__("sandbox resources exceed the schedulable node shape")
        self.requested = requested
        self.maximum = maximum


class CreateImagePullTasks:
    """Share cold pulls without retaining HTTP admission slots indefinitely.

    Awaited attaches always have a waiting create, so creates in flight bound
    them; a pull that outlives its callers' wait answers them pending.
    """

    def __init__(self, wait_seconds: float) -> None:
        self.lock = RLock()
        self.tasks: dict[tuple[str, ...], Future[ProxiedResponse | None]] = {}
        self.wait_seconds = wait_seconds

    def run(
        self, key: tuple[str, ...], pull: Callable[[], ProxiedResponse | None]
    ) -> ProxiedResponse | None:
        with self.lock:
            task = self.tasks.get(key)
            if task is None:
                # Completed results need no durable cache: the node inventory
                # is authoritative, including after eviction or a node restart.
                self.tasks = {k: v for k, v in self.tasks.items() if not v.done()}
                task = Future()
                self.tasks[key] = task

                def work() -> None:
                    try:
                        task.set_result(pull())
                    except BaseException as exc:
                        task.set_exception(exc)

                try:
                    Thread(target=work, daemon=True, name="create-image-pull").start()
                except BaseException:
                    del self.tasks[key]
                    raise
        try:
            return task.result(timeout=self.wait_seconds)
        except FutureTimeoutError:
            if task.done():
                return task.result()
            return _create_image_pull_pending_response()
        finally:
            with self.lock:
                if task.done() and self.tasks.get(key) is task:
                    del self.tasks[key]


def _create_image_pull_pending_response() -> ProxiedResponse:
    return ProxiedResponse(
        HTTPStatus.SERVICE_UNAVAILABLE,
        {
            "Content-Type": "application/json",
            "Retry-After": "2",
            "X-UCloud-Sandbox-Retryable": "true",
        },
        json.dumps(
            {
                "error": "sandbox image preparation is still in progress",
                "error_code": "image_warmup_pending",
                "retryable": True,
            }
        ).encode("utf-8"),
    )




class ControlPlaneHandler(BuildContextHttpHandler):
    routing_store: RoutingStore
    gateway_bearer_token: str
    sandbox_api_token: str
    heartbeat_bearer_token: str
    node_control_bearer_token: str
    image_manager: ImageManager
    build_context_store: BuildContextBlobStore
    metrics_store: MetricsStore
    runtime_state: GatewayRuntimeState
    sandbox_create_limiter: FairCapacity | None
    upload_memory_limiter: FairCapacity
    admission_wait_seconds = 30.0
    create_image_pull_tasks: CreateImagePullTasks
    sandbox_create_busy_sampler: GatewayBusySampler
    max_concurrent_sandbox_creates: int
    max_sandbox_resources: ResourceQuantity
    services: GatewayServices
    wake_consolidation_policy: ScalePolicy = ScalePolicy()
    server_version = "ucloud-sandboxes-control-plane/0.1"
    dispatch_environment_roots = False
    # Toolkit layers (docs/images.md); None without a signing key.
    toolkit_composer = None
    sandbox_builds = None
    image_recipes = None
    image_recipe_contexts = None
    gpu_jobs_service = None

    @traced_http_request
    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if self.path == "/healthz":
            health = service_health("control-plane")
            registry_usage_error = self.services.registry_refs.usage_health_error()
            if registry_usage_error:
                health["ok"] = False
                health["registry_usage"] = {
                    "ok": False,
                    "error": registry_usage_error,
                }
                self._write_json(health, status=HTTPStatus.SERVICE_UNAVAILABLE)
            else:
                self._write_json(health)
            return
        if not self._check_authorized():
            return
        context_digest = build_context_digest_from_path(parsed.path)
        if context_digest is not None:
            try:
                size = self.build_context_store.size_and_touch(context_digest)
            except (FileNotFoundError, ValueError):
                self._write_json(
                    {"error": "build context not found"},
                    status=HTTPStatus.NOT_FOUND,
                )
                return
            self._write_json(
                {"digest": context_digest, "size": size, "deduplicated": True}
            )
            return
        if parsed.path == "/v1/nodes":
            nodes = [
                heartbeat_to_dict(heartbeat)
                for heartbeat in self.services.fleet.store.load_heartbeats().values()
            ]
            self._write_json({"nodes": nodes})
            return
        if parsed.path == "/v1/demand":
            try:
                demand_payload = self._demand_payload()
            except sqlite3.DatabaseError as exc:
                self._write_routing_store_unavailable(exc)
                return
            self._write_json(demand_payload)
            return
        if parsed.path == "/v1/metrics/prometheus":
            try:
                body = self._metrics_response_bytes(full=False, refresh_registry=False)
            except sqlite3.DatabaseError as exc:
                self._write_routing_store_unavailable(exc)
                return
            self._write_bytes(
                render_snapshot(json.loads(body)).encode("utf-8"),
                PROMETHEUS_CONTENT_TYPE,
                headers={"Cache-Control": "no-store"},
            )
            return
        if parsed.path == "/v1/metrics":
            try:
                body = self._metrics_response_bytes(
                    full=truthy_query_param(parsed, "full"),
                    refresh_registry=truthy_query_param(parsed, "refresh_registry"),
                )
            except sqlite3.DatabaseError as exc:
                self._write_routing_store_unavailable(exc)
                return
            self._write_bytes(
                body,
                "application/json",
                headers={"Cache-Control": "no-store"},
            )
            return
        if parsed.path == "/v1/registry":
            self._write_json({"registry": self.services.images.registry_status()})
            return
        if self._handle_gpu_jobs(parsed):
            return
        if self._route_to_nodes(parsed.path):
            return
        self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)

    @traced_http_request
    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/v1/nodes/heartbeat":
            if not self._check_heartbeat_authorized():
                return
        else:
            if not self._check_authorized():
                return
            if self._handle_gpu_jobs(parsed):
                return
            if self._route_to_nodes(parsed.path):
                return
            self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)
            return

        try:
            raw = self._read_json_body()
        except ValueError as exc:
            self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return
        outcome = self.services.heartbeats.receive(raw)
        self._write_json(outcome.payload, status=outcome.status, headers=outcome.headers)

    def _handle_gpu_jobs(self, parsed: Any) -> bool:
        service = self.gpu_jobs_service
        if service is None:
            return False
        from .gateway.gpu_jobs_routes import dispatch_gpu_jobs_request

        result = dispatch_gpu_jobs_request(
            service,
            self.command,
            parsed.path,
            parsed.query,
            self._read_json_body,
        )
        if result is None:
            return False
        status, payload = result
        if payload is None:
            self.send_response(int(status))
            self.send_header("Content-Length", "0")
            self.end_headers()
            return True
        self._write_json(payload, status=status)
        return True

    @traced_http_request
    def do_PUT(self) -> None:
        parsed = urlparse(self.path)
        if not self._check_authorized():
            return
        context_digest = build_context_digest_from_path(parsed.path)
        if context_digest is not None:
            self._store_build_context(context_digest)
            return
        if self._route_to_nodes(parsed.path):
            return
        self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)

    @traced_http_request
    def do_DELETE(self) -> None:
        parsed = urlparse(self.path)
        if not self._check_authorized():
            return
        if self._route_to_nodes(parsed.path):
            return
        self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)

    def _read_raw_body(self, *, max_bytes):
        cached = getattr(self, '_placement_request_body', None)
        if cached is not None:
            self._placement_request_body = None
            if len(cached)>max_bytes:
                raise ValueError('placement request exceeds body budget')
            return cached
        return super()._read_raw_body(max_bytes=max_bytes)

    def _defer_placement(self,kind,sandbox_id,path,body):
        headers={key:self.headers[key] for key in
            ('X-UCloud-Image-Reference-Kind','traceparent','tracestate') if key in self.headers}
        client=self.placement_queue
        self.close_connection=True
        self.server.defer_proxy_response(self.request,
            trace_headers=self.telemetry.current_trace_headers(),telemetry=self.telemetry,
            response_provider=lambda:client.response(kind,sandbox_id,path,headers,body))

    def _route_to_nodes(self, path: str) -> bool:
        from .routing import PlacementCommandRejected
        try:
            if getattr(self,'placement_worker',False) and self.command=='POST':
                action=match_sandbox_http_route(self.command,path)
                if path in ('/v1/sandboxes',GROUP_PATH) or (action and action.action=='wake'):
                    body=self._read_raw_body(max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
                    self._placement_request_body=body
                    with self.routing_store.command_execution(
                        self.headers.get("X-UCloud-Placement-Command"),self.headers.get("X-UCloud-Placement-Claim"),path,body):
                        return self._route_to_nodes_unchecked(path)
            return self._route_to_nodes_unchecked(path)
        except PlacementCommandRejected as exc:
            self._write_json({'error':str(exc),'error_code':'placement_command_rejected','retryable':False},status=409)
            return True
        except sqlite3.DatabaseError as exc:
            self._write_routing_store_unavailable(exc)
            return True
        except RegistryImageReferenceUnavailable as exc:
            self._write_registry_lease_unavailable(exc)
            return True

    def _route_sandbox_collection_request(self, path: str) -> bool:
        if path == "/v1/sandboxes" and self.command == "GET":
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query, keep_blank_values=True)
            view = query.get("view", ["full"])
            if len(view) != 1 or view[0] not in {"full", "status"}:
                self._write_json({"error": "view must be full or status"}, status=400)
            elif view[0] == "status":
                from .fleet_reader import status_ids

                try:
                    ids = status_ids(query.get("id", []))
                    if truthy_query_param(parsed, "refresh"):
                        raise ValueError("status view does not support refresh")
                except ValueError as exc:
                    self._write_json({"error": str(exc)}, status=400)
                else:
                    self._list_sandbox_statuses(ids)
            elif "id" in query:
                self._write_json(
                    {"error": "id filters require view=status"}, status=400
                )
            elif truthy_query_param(parsed, "refresh"):
                self._list_sandboxes_across_nodes()
            else:
                self._list_sandboxes_from_cache()
            return True
        if path == "/v1/sandboxes" and self.command == "POST":
            self._create_sandbox_on_node()
            return True
        if path == GROUP_PATH and self.command == "POST":
            self._create_sandbox_group()
            return True
        group_id = group_id_from_path(path)
        if group_id is not None and self.command in {"GET", "DELETE"}:
            if self.command == "GET":
                status, payload, headers = (*self.services.groups.status(group_id), {})
            else:
                status, payload, headers = self.services.groups.delete(self, group_id)
            self._write_json(payload, status=status, headers=headers)
            return True
        return False

    def _route_operator_and_capacity_request(self, path: str) -> bool:
        if path == CREATES_PATH and self.command == "GET":
            self._write_json(self.services.queued_creates.list())
            return True
        if path == CREATES_CANCEL_PATH and self.command == "POST":
            try:
                raw = self._read_json_body()
            except ValueError as exc:
                self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return True
            status, payload = self.services.queued_creates.cancel(raw)
            self._write_json(payload, status=status)
            return True
        drain_job_id = drain_job_id_from_path(path)
        if drain_job_id is not None and self.command in {"POST", "DELETE"}:
            if self.command == "DELETE":
                status, payload, headers = (
                    *self.services.drains.undrain(drain_job_id),
                    {},
                )
            else:
                try:
                    raw = self._read_raw_body(max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
                    options = json.loads(raw) if raw.strip() else {}
                    if (
                        not isinstance(options, dict)
                        or set(options) - {"evict"}
                        or not isinstance(options.get("evict", False), bool)
                    ):
                        raise ValueError('the body is {"evict": <bool>} or empty')
                except ValueError as exc:
                    self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                    return True
                status, payload, headers = self.services.drains.drain(
                    self, drain_job_id, evict=options.get("evict", False)
                )
            self._write_json(payload, status=status, headers=headers)
            return True
        if path == "/v1/capacity/prepare" and self.command == "GET":
            self._list_prepared_capacity()
            return True
        if path == "/v1/capacity/prepare" and self.command == "POST":
            self._prepare_capacity()
            return True
        prepare_id = prepare_id_from_path(path)
        if prepare_id is not None and self.command == "DELETE":
            self._delete_prepared_capacity(prepare_id)
            return True
        if path == "/v1/builders/prepare" and self.command == "GET":
            self._list_prepared_builders()
            return True
        if path == "/v1/builders/prepare" and self.command == "POST":
            self._prepare_builder()
            return True
        builder_prepare_id = builder_prepare_id_from_path(path)
        if builder_prepare_id is not None and self.command == "DELETE":
            self._delete_prepared_builder(builder_prepare_id)
            return True
        return False

    def _route_image_request(self, path: str) -> bool:
        if path == "/v1/images" and self.command == "GET":
            self._write_json(self.services.images.inventory(self))
            return True
        if path == "/v1/images/builds" and self.command == "GET":
            self._list_image_builds_across_nodes()
            return True
        if path == "/v1/image-recipes" and self.command == "POST":
            self._register_image_recipes()
            return True
        if path == "/v1/images/ensure" and self.command == "POST":
            self._ensure_images()
            return True
        if path.startswith("/v1/image-index") and self.command == "GET":
            self._read_image_index(path)
            return True
        cancel_build_key = image_build_cancel_key_from_path(path)
        if cancel_build_key is not None and self.command == "POST":
            self._cancel_image_build(cancel_build_key)
            return True
        build_key = image_build_key_from_path(path)
        if build_key is not None and self.command == "GET":
            self._get_image_build(build_key)
            return True
        if path == "/v1/images/build" and self.command == "POST":
            self._route_image_build()
            return True
        if path == "/v1/images/pull" and self.command == "POST":
            self._route_image_pull()
            return True
        return False

    def _route_sandbox_resource_request(self, path: str) -> bool:
        migration_sandbox_id = sandbox_migration_id_from_path(path)
        if migration_sandbox_id is not None and self.command == "POST":
            self._migrate_sandbox_on_node(migration_sandbox_id)
            return True
        if migration_sandbox_id is not None and self.command == "DELETE":
            self._cancel_sandbox_migration(migration_sandbox_id)
            return True
        detach_sandbox_id = sandbox_detach_id_from_path(path)
        if detach_sandbox_id is not None and self.command == "POST":
            self._detach_sandbox_from_worker(detach_sandbox_id)
            return True
        sandbox_id = sandbox_id_from_path(path)
        if sandbox_id is not None:
            self._route_sandbox_request(sandbox_id, path)
            return True
        session_id = exec_session_id_from_path(path)
        if session_id is not None:
            self._route_exec_request(session_id)
            return True
        return False

    def _route_to_nodes_unchecked(self, path: str) -> bool:
        return (
            self._route_sandbox_collection_request(path)
            or self._route_operator_and_capacity_request(path)
            or self._route_image_request(path)
            or self._route_sandbox_resource_request(path)
        )

    def _detach_sandbox_from_worker(self, sandbox_id: str) -> None:
        self.services.migrations.detach_sandbox(
            self,
            sandbox_id,
            publish_for_detach=self._publish_route_for_detach,
            finish_detach=self._finish_sandbox_detach,
        )

    def _publish_route_for_detach(
        self,
        route: SandboxRoute,
    ) -> tuple[SandboxRoute | None, str]:
        return self.services.migrations.publish_route_for_detach(self, route)

    def _finish_sandbox_detach(
        self,
        route: SandboxRoute,
    ) -> tuple[SandboxRoute | None, str]:
        return self.services.migrations.finish_sandbox_detach(self, route)

    def _migrate_sandbox_on_node(self, sandbox_id: str) -> None:
        self.services.migrations.migrate_sandbox(
            self,
            sandbox_id,
            publish_for_detach=self._publish_route_for_detach,
            select_destination=self._select_migration_destination,
            relocate=self._relocate_sandbox,
        )

    def _select_migration_destination(
        self,
        source: SandboxRoute,
        *,
        requested_node_id: str,
        require_active_resources: bool = False,
    ) -> NodeHeartbeat | None:
        return self.services.migrations.select_destination(
            self,
            source,
            requested_node_id=requested_node_id,
            require_active_resources=require_active_resources,
        )

    def _prepare_migration_destination_image(
        self, source: SandboxRoute, destination: NodeHeartbeat
    ) -> None:
        self.services.migrations.prepare_destination_image(self, source, destination)

    def _relocate_sandbox(
        self,
        source: SandboxRoute,
        destination: NodeHeartbeat,
        *,
        migration_id: str = "",
        timings_ms: dict[str, float] | None = None,
        wake_on_complete: bool = False,
    ) -> SandboxRoute:
        return self.services.migrations.relocate_sandbox(
            self,
            source,
            destination,
            migration_id=migration_id,
            timings_ms=timings_ms,
            wake_on_complete=wake_on_complete,
            publish_for_detach=self._publish_route_for_detach,
            finish_detach=self._finish_sandbox_detach,
            prepare_destination_image=self._prepare_migration_destination_image,
        )

    def _cancel_sandbox_migration(self, sandbox_id: str) -> None:
        self.services.migrations.cancel_migration(self, sandbox_id)

    def _write_routing_store_unavailable(self, _exc: sqlite3.DatabaseError) -> None:
        self._write_json(
            {
                "error": "routing state unavailable",
                "retryable": True,
            },
            status=HTTPStatus.SERVICE_UNAVAILABLE,
        )

    def _demand_payload(self) -> dict[str, Any]:
        demand = self.routing_store.pending_demand()
        pending_image_builds = self.routing_store.pending_image_build_count()
        prepared_builders = self.routing_store.prepared_builders()
        prepared_builder_count = sum(item.count for item in prepared_builders)
        return {
            "pending_resources": demand.pending_resources.to_dict(),
            "suppressed_pending_resources": (
                demand.suppressed_pending_resources.to_dict()
            ),
            "pending_count": demand.pending_count,
            "suppressed_pending_count": demand.suppressed_pending_count,
            "prepared_resources": demand.prepared_resources.to_dict(),
            "desired_resources": demand.desired_resources.to_dict(),
            "oldest_pending_seconds": demand.oldest_pending_seconds,
            "pending_image_builds": pending_image_builds,
            "prepared_builder_count": prepared_builder_count,
            "desired_builders": max(
                1 if pending_image_builds > 0 else 0,
                prepared_builder_count,
            ),
            "pending": [
                item.to_dict() for item in self.routing_store.pending_sandboxes()
            ],
            "prepared": [
                item.to_dict() for item in self.routing_store.prepared_capacity()
            ],
            "prepared_builders": [item.to_dict() for item in prepared_builders],
        }

    def _metrics_response_bytes(
        self,
        *,
        full: bool,
        refresh_registry: bool,
    ) -> bytes:
        cacheable = not full and not refresh_registry

        def compute() -> tuple[bytes, bytes]:
            load_metrics = getattr(self.routing_store, "load_metrics", None)
            routing_state = (
                self.routing_store.load() if load_metrics is None else load_metrics()
            )
            events = self.metrics_store.load_events(
                max_events=(
                    FULL_METRICS_EVENT_LIMIT if full else DEFAULT_METRICS_EVENT_LIMIT
                )
            )
            # High-rate heartbeats must not crowd the sparse provisioning
            # and autoscaler records out of the snapshot.
            supplemental = self.metrics_store.load_events(
                max_events=2_000 if full else 500,
                kinds=(
                    "vm_submitted",
                    "node_first_heartbeat",
                    "sandbox_scheduled",
                    "autoscaler_cycle",
                ),
                since_seconds=7 * 24 * 60 * 60,
            )
            keyed = {
                (
                    event.timestamp,
                    event.kind,
                    json.dumps(event.data, sort_keys=True),
                ): event
                for event in [*events, *supplemental]
            }
            events = sorted(
                keyed.values(),
                key=lambda event: event.timestamp,
            )
            snapshot = build_metrics_snapshot(
                self.services.fleet.store.load_heartbeats(),
                routing_state,
                events,
                heartbeat_ttl_seconds=self.services.fleet.heartbeat_ttl_seconds,
                program_requests=self.routing_store.program_requests_readonly(),
            )
            snapshot["telemetry"] = (
                self.telemetry.health()
                if self.telemetry is not None
                else {"enabled": False}
            )
            snapshot.setdefault("images", {})["active_builds"] = int(
                snapshot.get("resources", {}).get("fresh", {}).get("active_image_builds")
                or 0
            )
            snapshot["registry"] = self.services.images.registry_status_cached(
                force_refresh=full or refresh_registry
            )
            body = json.dumps(
                snapshot,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
            if not cacheable:
                return body, body
            cached_registry = dict(snapshot.get("registry") or {})
            cached_registry["cached"] = True
            snapshot["registry"] = cached_registry
            cached_body = json.dumps(
                snapshot,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
            return body, cached_body

        return self.runtime_state.metrics_cache.get_or_compute(
            ttl_seconds=METRICS_RESPONSE_CACHE_TTL_SECONDS,
            cacheable=cacheable,
            compute=compute,
        )

    def _list_prepared_capacity(self) -> None:
        self._write_json(
            {
                "prepared": [
                    item.to_dict() for item in self.routing_store.prepared_capacity()
                ],
                "demand": self._demand_payload(),
            }
        )

    def _prepare_capacity(self) -> None:
        try:
            raw = self._read_json_body()
            if not isinstance(raw, dict):
                raise ValueError("prepare payload must be a JSON object")
            unsupported = sorted(
                set(raw)
                - {
                    "count",
                    "cpus",
                    "disk_mb",
                    "id",
                    "image",
                    "memory_mb",
                    "parkable",
                    "ttl_seconds",
                }
            )
            if unsupported:
                raise ValueError(
                    "unsupported prepare fields: " + ", ".join(unsupported)
                )
            prepare_id = str(raw.get("id") or f"prep-{uuid4().hex[:16]}").strip()
            if not prepare_id or "/" in prepare_id:
                raise ValueError("prepare id must be non-empty and cannot contain '/'.")
            count = strict_positive_integer(raw.get("count", 1), "count")
            if count > MAX_PREPARED_CAPACITY_COUNT:
                raise ValueError(f"count cannot exceed {MAX_PREPARED_CAPACITY_COUNT}.")
            ttl_seconds = strict_positive_integer(
                raw.get("ttl_seconds", 900),
                "ttl_seconds",
            )
            resources = prepared_resources_from_payload(raw)
            image = str(raw.get("image") or "").strip()
            if count <= 0:
                raise ValueError("count must be positive.")
            if ttl_seconds <= 0:
                raise ValueError("ttl_seconds must be positive.")
            validate_prepared_resources(resources)
        except (TypeError, ValueError) as exc:
            self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return

        if image:
            image, image_error = self._resolve_request_image_reference(image)
            if image_error is not None:
                self._write_image_resolution_error(image_error)
                return
            # Start an import early; creates wait for it, preparation does not.
            image, _ = self._external_image_import(image, wait=False)

        item = self.routing_store.upsert_prepared_capacity(
            prepare_id,
            resources,
            count=count,
            ttl_seconds=ttl_seconds,
            image=image,
        )
        self._write_json(
            {
                "prepare": item.to_dict(),
                "demand": self._demand_payload(),
            },
            status=HTTPStatus.CREATED,
        )

    def _delete_prepared_capacity(self, prepare_id: str) -> None:
        deleted = self.routing_store.delete_prepared_capacity(prepare_id)
        self._write_json(
            {
                "ok": True,
                "deleted": deleted.to_dict() if deleted is not None else None,
                "demand": self._demand_payload(),
            }
        )

    def _list_prepared_builders(self) -> None:
        self._write_json(
            {
                "prepared_builders": [
                    item.to_dict() for item in self.routing_store.prepared_builders()
                ],
                "demand": self._demand_payload(),
            }
        )

    def _prepare_builder(self) -> None:
        try:
            raw = self._read_json_body()
            if not isinstance(raw, dict):
                raise ValueError("builder prepare payload must be a JSON object")
            unsupported = sorted(set(raw) - {"count", "id", "ttl_seconds"})
            if unsupported:
                raise ValueError(
                    "unsupported builder prepare fields: " + ", ".join(unsupported)
                )
            prepare_id = str(
                raw.get("id") or f"builder-prep-{uuid4().hex[:16]}"
            ).strip()
            if not prepare_id or "/" in prepare_id:
                raise ValueError("prepare id must be non-empty and cannot contain '/'.")
            count = strict_positive_integer(raw.get("count", 1), "count")
            ttl_seconds = strict_positive_integer(
                raw.get("ttl_seconds", 900),
                "ttl_seconds",
            )
            if count <= 0:
                raise ValueError("count must be positive.")
            if ttl_seconds <= 0:
                raise ValueError("ttl_seconds must be positive.")
        except (TypeError, ValueError) as exc:
            self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return

        item = self.routing_store.upsert_prepared_builder(
            prepare_id,
            count=count,
            ttl_seconds=ttl_seconds,
        )
        self._write_json(
            {
                "prepare": item.to_dict(),
                "demand": self._demand_payload(),
            },
            status=HTTPStatus.CREATED,
        )

    def _delete_prepared_builder(self, prepare_id: str) -> None:
        deleted = self.routing_store.delete_prepared_builder(prepare_id)
        self._write_json(
            {
                "ok": True,
                "deleted": deleted.to_dict() if deleted is not None else None,
                "demand": self._demand_payload(),
            }
        )

    def _list_sandboxes_from_cache(self) -> None:
        # Concurrent public polls need the same observation. Share the scan
        # and JSON encoding, not merely a lock that makes every waiter rescan.
        # There is no TTL: a request after completion takes a new snapshot.
        payload = self.runtime_state.fleet_list.run(None, self._sandbox_list_response)
        self._write_bytes(payload, "application/json")

    def _sandbox_list_response(self) -> bytes:
        reader = getattr(type(self), "fleet_snapshot_reader", None)
        if reader is not None:
            return reader.read()
        fleet = self.services.fleet
        return _sandbox_list_bytes(fleet.store, self.routing_store, fleet.heartbeat_ttl_seconds)

    def _list_sandbox_statuses(self, sandbox_ids: tuple[str, ...]) -> None:
        # Coalesce identical in-flight projections only; full reads and other
        # filters must never receive this response. Completion retains no TTL.
        handler_cls = type(self)

        def compute() -> bytes:
            reader = getattr(handler_cls, "fleet_snapshot_reader", None)
            if reader is not None:
                return reader.read_status(sandbox_ids)
            return _sandbox_list_bytes(
                self.services.fleet.store,
                self.routing_store,
                self.services.fleet.heartbeat_ttl_seconds,
                status_only=True,
                sandbox_ids=sandbox_ids,
            )

        payload = self.runtime_state.fleet_status.run(sandbox_ids, compute)
        self._write_bytes(payload, "application/json")

    def _list_sandboxes_across_nodes(self) -> None:
        sandboxes: list[dict[str, Any]] = []
        observed_ids: set[str] = set()
        reconciled_node_urls: set[str] = set()
        heartbeats = self.services.fleet.ready_sandbox_heartbeats()
        heartbeats_by_node_id = {
            heartbeat.node_id: heartbeat for heartbeat in heartbeats
        }
        for heartbeat in heartbeats:
            observed_at = utc_now().isoformat()
            response = self._proxy_request(
                heartbeat.node_url or "",
                "/v1/sandboxes",
                method="GET",
                timeout_seconds=NODE_RECONCILE_PROXY_TIMEOUT_SECONDS,
            )
            if response.status >= 400:
                continue
            reconciled_node_urls.add((heartbeat.node_url or "").rstrip("/"))
            payload = response.json()
            raw_sandboxes = payload.get("sandboxes")
            if not isinstance(raw_sandboxes, list):
                continue
            observations: list[SandboxInventoryEntry] = []
            reported_ids: set[str] = set()
            records_by_id: dict[str, dict[str, Any]] = {}
            for record in raw_sandboxes:
                if not isinstance(record, dict):
                    continue
                spec = record.get("spec")
                sandbox_id = spec.get("id") if isinstance(spec, dict) else None
                if isinstance(sandbox_id, str) and sandbox_id:
                    reported_ids.add(sandbox_id)
                    try:
                        observation = sandbox_inventory_from_record(record)
                    except (TypeError, ValueError):
                        # Protect a known route from absence reconciliation, but do
                        # not publish malformed node state as a gateway record.
                        continue
                    observed_ids.add(sandbox_id)
                    observations.append(observation)
                    records_by_id[sandbox_id] = record
            removed_routes, stale_snapshot_routes = (
                self.routing_store.reconcile_sandboxes_for_node(
                    heartbeat.node_url or "",
                    observations,
                    node_id=heartbeat.node_id,
                    job_id=heartbeat.job_id,
                    reported_sandbox_ids=reported_ids,
                    observed_at=observed_at,
                    node_epoch=heartbeat.node_epoch,
                    activity_epoch=heartbeat.activity_epoch,
                )
            )
            for route in stale_snapshot_routes:
                self.services.registry_refs.release_snapshot_reference(route)
            for route in removed_routes:
                self.services.registry_refs.release_route_reference(route)
            for sandbox_id in reported_ids:
                stored_route = self.routing_store.get_sandbox_readonly(sandbox_id)
                record = records_by_id.get(sandbox_id)
                if stored_route is None or record is None:
                    continue
                if route_targets_node(stored_route, heartbeat):
                    try:
                        # The record was sampled after this heartbeat revision,
                        # not after whichever route happens to be current when
                        # the network response arrives. Preserve that fence so
                        # a delayed RUNNING/PARKED record cannot inherit and
                        # overwrite a newer lifecycle revision.
                        observed_route = replace(
                            stored_route,
                            node_epoch=heartbeat.node_epoch,
                            activity_epoch=heartbeat.activity_epoch,
                        )
                        confirmed = route_with_sandbox_record(
                            observed_route,
                            record,
                        )
                    except (TypeError, ValueError):
                        continue
                    if (
                        confirmed.generation == stored_route.generation
                        and confirmed.create_operation_id
                        == stored_route.create_operation_id
                        and confirmed.spec_hash == stored_route.spec_hash
                    ):
                        try:
                            self.services.registry_refs.ensure_route_reference(
                                confirmed,
                                touch=True,
                            )
                        except RegistryImageReferenceUnavailable:
                            current_route = self.routing_store.get_sandbox_readonly(
                                sandbox_id
                            )
                            self.services.registry_refs.release_route_reference(
                                confirmed,
                                keep_route=current_route,
                            )
                            continue
                        try:
                            stored_route = self.routing_store.confirm_sandbox_observation(
                                confirmed,
                                allow_node_epoch_adoption=False,
                            )
                        except BaseException:
                            # A failed commit acknowledgement is ambiguous. Keep
                            # only the owner required by durable route read-back;
                            # if read-back fails, retain it conservatively.
                            try:
                                current_route = self.routing_store.get_sandbox_readonly(
                                    sandbox_id
                                )
                            except BaseException:
                                raise
                            self.services.registry_refs.release_route_reference(
                                confirmed,
                                keep_route=current_route,
                            )
                            raise
                        self.services.registry_refs.release_route_reference(
                            confirmed,
                            keep_route=stored_route,
                        )
                        if stored_route is not None:
                            self.services.sandbox_proxy.cache_parked_job(
                            self, stored_route, record
                        )
                if stored_route is None:
                    continue
                sandboxes.append(_enrich_sandbox_record(record, heartbeat))
                self.services.registry_refs.ensure_route_reference(stored_route, touch=True)
        for route in self.routing_store.sandbox_routes_readonly():
            if route.sandbox_id in observed_ids:
                continue
            if route.node_url.rstrip("/") in reconciled_node_urls:
                continue
            sandboxes.append(
                _route_only_sandbox_record(
                    route,
                    heartbeats_by_node_id.get(route.node_id),
                    heartbeat_ttl_seconds=self.services.fleet.heartbeat_ttl_seconds,
                )
            )
        self._write_json({"sandboxes": sandboxes, "cached": False})

    def _list_image_builds_across_nodes(self) -> None:
        self._write_json({"builds": self._image_build_records_across_nodes()})

    def _get_image_build(self, build_key: str) -> None:
        self.services.builds.get_build(
            self,
            build_key,
            records_for_key=self._image_build_records_for_key,
            record_successful_image=self._record_successful_build_image,
        )

    def _cancel_image_build(self, build_key: str) -> None:
        self.services.builds.cancel_build(
            self,
            build_key,
            records_for_key=self._image_build_records_for_key,
            record_successful_image=self._record_successful_build_image,
        )

    def _image_build_records_for_key(self, build_key: str) -> list[dict[str, Any]]:
        return self.services.builds.records_for_key(self, build_key)

    def _image_build_records_across_nodes(self) -> list[dict[str, Any]]:
        return self.services.builds.records_across_nodes(
            self,
            record_successful_image=self._record_successful_build_image,
        )

    def _record_terminal_build_metrics(self, build: dict[str, Any]) -> None:
        self.services.builds.record_terminal_metrics(self, build)

    def _record_successful_build_image(self, build: dict[str, Any]) -> None:
        self.services.builds.record_successful_image(
            self,
            build,
            record_terminal_metrics=self._record_terminal_build_metrics,
        )

    @contextmanager
    def _startup_request_admission(self, *, creating: bool = False, weight: int = 1):
        # Queue before reading a body. Uploads reserve bytes independently of
        # creates; wakes and streamed/control requests do not use either lane.
        limiter = (self.sandbox_create_limiter if creating else self.upload_memory_limiter)
        if limiter is not None and not limiter.acquire(
            timeout=self.admission_wait_seconds, weight=weight
        ):
            if creating:
                self.sandbox_create_busy_sampler.record(
                    max_concurrent_sandbox_creates=self.max_concurrent_sandbox_creates,
                )
            # An unread request body must never become a second request on a
            # reused reverse-proxy connection.
            self.close_connection = True
            self._write_json(
                {
                    "error": "gateway admission wait deadline exceeded",
                    "error_code": "gateway_startup_busy",
                    "retryable": True,
                    "max_concurrent_sandbox_creates": self.max_concurrent_sandbox_creates,
                },
                status=HTTPStatus.SERVICE_UNAVAILABLE,
                headers={"Retry-After": "1", "X-UCloud-Sandbox-Retryable": "true"},
            )
            yield False
            return
        try:
            yield True
        finally:
            if limiter is not None:
                limiter.release(weight=weight)

    def _create_sandbox_on_node(self) -> None:
        with self._startup_request_admission(creating=True) as admitted:
            if admitted:
                self._create_sandbox_admitted()

    def _create_sandbox_admitted(self) -> None:
        try:
            body = self._read_raw_body(max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
            raw = json.loads(body.decode("utf-8")) if body else None
            if not isinstance(raw, dict):
                raise ValueError("sandbox payload must be a JSON object")
            spec = SandboxSpec.from_dict(raw)
            if spec.environment_root is not None:
                raise ValueError("environment_root is set by the gateway, not by clients")
            spec.validate()
            requested = spec.requested_resources()
            if not requested.fits_within(self.max_sandbox_resources):
                raise SandboxShapeUnschedulableError(
                    requested,
                    self.max_sandbox_resources,
                )
        except SandboxShapeUnschedulableError as exc:
            self._write_shape_unschedulable(exc)
            return
        except (json.JSONDecodeError, ValueError) as exc:
            self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return

        if getattr(self,'placement_queue',None) is not None:
            self._defer_placement('create',spec.id,'/v1/sandboxes',body)
            return
        self._create_sandbox_on_node_locked(spec)

    def _write_shape_unschedulable(self, exc: SandboxShapeUnschedulableError) -> None:
        self._write_json(
            {
                "error": str(exc),
                "error_code": "sandbox_shape_unschedulable",
                "retryable": False,
                "requested_resources": exc.requested.to_dict(),
                "maximum_resources": exc.maximum.to_dict(),
            },
            status=HTTPStatus.UNPROCESSABLE_ENTITY,
        )

    def _create_sandbox_group(self) -> None:
        """C3.2: ``count`` sandboxes of one spec (gateway/groups.py)."""
        try:
            body = self._read_raw_body(max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
            group = parse_group_request(json.loads(body.decode("utf-8")) if body else None)
            requested = group.member().requested_resources()
            if not requested.fits_within(self.max_sandbox_resources):
                raise SandboxShapeUnschedulableError(requested, self.max_sandbox_resources)
        except SandboxShapeUnschedulableError as exc:
            self._write_shape_unschedulable(exc)
            return
        except (json.JSONDecodeError, TypeError, ValueError) as exc:
            self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return
        if getattr(self, "placement_queue", None) is not None:
            # As a create: the one placement process places it, durably.
            self._defer_placement("group", group.group_id, GROUP_PATH, body)
            return
        limiter = self.sandbox_create_limiter
        weight = min(group.count, limiter.capacity) if limiter is not None else 1
        with self._startup_request_admission(creating=True, weight=weight) as admitted:
            if admitted:
                self._create_sandbox_group_admitted(group)

    def _create_sandbox_group_admitted(self, group_request: Any) -> None:
        with self.telemetry.span("gateway.sandbox_group_create", attributes={
            "sandbox.group.id": group_request.group_id, "sandbox.group.count": group_request.count,
        }) as root:
            group = self.routing_store.sandbox_group(group_request.group_id)
            if group is None:
                # Resolved once: every retry places members from the stored spec.
                spec = self._resolve_create_spec(group_request.member(), root)
                if spec is None:
                    return
                template = {key: value for key, value in spec.to_dict().items() if key != "id"}
                group = self.routing_store.ensure_sandbox_group(SandboxGroup(
                    group_request.group_id, group_request.request_hash, template, group_request.count))
            if group.request_hash != group_request.request_hash or group.state != "active":
                root.status = "error"
                self._write_json({
                    "error": f"sandbox group {group_request.group_id} " + (
                        "exists with a different request" if group.state == "active" else "was deleted"),
                    "error_code": "sandbox_group_conflict" if group.state == "active" else "sandbox_group_deleted",
                    "retryable": False,
                }, status=HTTPStatus.CONFLICT)
                return
            status, payload, headers = self.services.groups.create(self, group, group_request.policy, root)
            self._write_json(payload, status=status, headers=headers)

    def _loopback_delete(self, sandbox_id: str) -> tuple[int, dict[str, Any]]:
        """A group member's delete through this gateway's own public path."""
        deletion = request.Request(
            self.loopback_origin() + f"/v1/sandboxes/{quote(sandbox_id, safe='')}", method="DELETE",
            headers={"Authorization": f"Bearer {self.gateway_bearer_token}"},
        )
        try:
            with request.urlopen(deletion, timeout=DEFAULT_PROXY_TIMEOUT_SECONDS) as response:
                status, raw = response.status, response.read()
        except error.HTTPError as exc:
            status, raw = exc.code, exc.read()
            exc.close()
        except OSError as exc:
            return HTTPStatus.SERVICE_UNAVAILABLE, {"error": f"loopback delete failed: {exc}"}
        try:
            payload = json.loads(raw) if raw else {}
        except ValueError:
            payload = {}
        return status, payload if isinstance(payload, dict) else {}

    def _create_sandbox_on_node_locked(
        self,
        spec: SandboxSpec,
        *,
        excluded_job_ids: tuple[str, ...] = (),
        last_failure_reason: str = "",
        image_resolved: bool = False,
    ) -> None:
        requested = spec.requested_resources()
        with self.telemetry.span(
            "gateway.sandbox_create",
            attributes={
                "sandbox.id": spec.id,
                "container.image.name": spec.image,
                "sandbox.request.vcpu": requested.vcpu,
                "sandbox.request.memory_mb": requested.memory_mb,
                "sandbox.request.disk_mb": requested.disk_mb,
                "sandbox.placement.excluded_jobs": len(excluded_job_ids),
            },
        ) as root:
            if not image_resolved:
                resolved = self._resolve_create_spec(spec, root)
                if resolved is None:
                    return
                spec = resolved

            with self.telemetry.span(
                "gateway.sandbox_existing_route_check",
            ) as span:
                existing = self.routing_store.get_sandbox_readonly(spec.id)
                span.set_attribute("existing_route", existing is not None)
                if existing is not None:
                    if existing.spec and spec.environment_root != existing.spec.get("environment_root"):
                        # A retry keeps the root its route pinned, even across a switch.
                        spec = replace(spec, environment_root=existing.spec.get("environment_root"))
                    pinned_toolkits = tuple(existing.spec.get("toolkits") or ()) if existing.spec else ()
                    if spec.toolkits and [ref.split("@")[0] for ref in pinned_toolkits] == [
                            ref.split("@")[0] for ref in spec.toolkits]:
                        # And the toolkits it pinned, even after a tag moved.
                        spec = replace(spec, toolkits=pinned_toolkits)
                    requested_hash = sandbox_spec_fingerprint(spec)
                    existing_spec_matches = True
                    if existing.spec:
                        try:
                            existing_spec_matches = sandbox_specs_match(
                                SandboxSpec.from_dict(existing.spec), spec
                            )
                        except (TypeError, ValueError):
                            existing_spec_matches = False
                    if (
                        existing.spec_hash and existing.spec_hash != requested_hash
                    ) or not existing_spec_matches:
                        root.status = "error"
                        root.set_attribute("outcome", "generation_spec_conflict")
                        self._write_json(
                            {
                                "error": (
                                    f"sandbox already exists with different spec: {spec.id}"
                                )
                            },
                            status=HTTPStatus.CONFLICT,
                        )
                        return
                    if self._send_existing_sandbox_response(
                        existing,
                        spec,
                        status=HTTPStatus.OK,
                    ):
                        root.set_attribute("outcome", "recovered_existing")
                        return
                    if (
                        existing.spec_hash == requested_hash
                        and existing.state.lower() in {"creating", "unknown"}
                    ):
                        root.set_attribute("outcome", "retry_same_generation")
                        self._retry_sandbox_create_on_assigned_node(existing, spec)
                        return
                    # Age and aggregate active counts cannot fence a delayed
                    # create. Only generation-aware complete inventory or a
                    # successful same-generation delete may remove this route.
                    root.status = "error"
                    root.set_attribute("outcome", "route_pending")
                    self._write_create_in_progress_response(spec.id)
                    return

            if existing is not None:
                root.status = "error"
                root.set_attribute("outcome", "duplicate")
                self._write_json(
                    {"error": f"sandbox already exists: {spec.id}"},
                    status=HTTPStatus.CONFLICT,
                )
                return

            self.services.creates.create(
                self, spec, root, excluded_job_ids=excluded_job_ids,
                last_failure_reason=last_failure_reason,
            )

    def _gpu_target_uses_environment_roots(self, spec: SandboxSpec) -> bool:
        """Return False for GPU sandboxes targeting container-pod workers that
        cannot mount RAFS environment roots (e.g. ucloud-podworker on UCloud/HPC)."""
        if spec.gpu is None or spec.environment_root is not None or spec.toolkits:
            return True
        from .capabilities import ENVIRONMENT_ROOT_CAPABILITY, GPU_CAPABILITY, has_capability

        heartbeats = self.services.heartbeats.store.load_heartbeats()
        now = utc_now()
        ttl = self.services.heartbeats.heartbeat_ttl_seconds
        return any(
            hb.is_fresh(now, ttl)
            and has_capability(hb.capabilities, GPU_CAPABILITY)
            and has_capability(hb.capabilities, ENVIRONMENT_ROOT_CAPABILITY)
            for hb in heartbeats.values()
        )

    def _resolve_create_spec(self, spec: SandboxSpec, root: Any) -> SandboxSpec | None:
        """Image reference, external import and root dispatch, once per create
        or group; None once an error response is written."""
        if not self._gpu_target_uses_environment_roots(spec):
            return spec
        if self.image_recipes is not None and self.image_recipes.has(spec.image):
            status = self._recipe_ensurer().ensure([spec.image])[spec.image]
            root.set_attribute("image_recipe_state", status["state"])
            if status["state"] != "ready":
                root.status = "error"
                root.set_attribute("outcome", "image_recipe_" + status["state"])
                if status["state"] == "failed":
                    self._write_json({"error": f"image {spec.image} failed to build: {status.get('error')}",
                                      "error_code": "image_build_failed", "image_id": status.get("image_id")},
                                     status=HTTPStatus.CONFLICT)
                else:
                    self._write_json({"error": f"image {spec.image} is being built ({status['state']})",
                                      "error_code": "image_building", "retryable": True,
                                      "image_id": status.get("image_id")},
                                     status=HTTPStatus.SERVICE_UNAVAILABLE,
                                     headers={"Retry-After": "15", "X-UCloud-Sandbox-Retryable": "true"})
                return None
            spec = replace(spec, image=status["reference"])
        with self.telemetry.span(
            "gateway.sandbox_resolve_image",
            attributes={"container.image.name": spec.image},
        ) as span:
            resolved_image, image_error = self._resolve_request_image_reference(
                spec.image
            )
            span.set_attribute("resolved_image", resolved_image)
            if image_error is not None:
                span.status = "error"
                root.status = "error"
                root.set_attribute("outcome", "image_reference_unavailable")
                self._write_image_resolution_error(image_error)
                return None
            if resolved_image != spec.image:
                spec = replace(spec, image=resolved_image)
                root.set_attribute("resolved_image", resolved_image)
        imported_image, import_error = self._external_image_import(
            spec.image, wait=True,
        )
        if import_error is not None:
            root.set_attribute("outcome", str(import_error.get("error_code")))
            self._write_image_import_error(import_error)
            return None
        if imported_image != spec.image:
            spec = replace(spec, image=imported_image)
            root.set_attribute("imported_image", imported_image)
        if self.dispatch_environment_roots and spec.environment_root is None:
            # Chunk store M2: pin the root for the sandbox's life (plan §3.1).
            dispatched = self.services.registry_refs.dependency_resolver.root(spec.image)
            if dispatched is not None:
                spec = replace(spec, environment_root=dispatched)
                root.set_attribute("environment_root", dispatched)
        if spec.toolkits:
            spec = self._compose_toolkits(spec, root)
        return spec

    def _compose_toolkits(self, spec: SandboxSpec, root: Any) -> SandboxSpec | None:
        """Pin the requested toolkits and dispatch the image's root with them on
        top (docs/images.md); None after writing the refusal."""
        from .gateway.toolkits import ToolkitError
        composer = self.toolkit_composer
        if composer is None:
            self._write_json({"error": "toolkits are not available on this deployment",
                              "error_code": "toolkits_unavailable"}, status=HTTPStatus.BAD_REQUEST)
            return None
        try:
            pinned = composer.pin(spec.toolkits)
            image_root = spec.environment_root or self.services.registry_refs.dependency_resolver.root(spec.image)
            if image_root is None:
                raise ToolkitError("toolkits need an image with a signed environment")
            composed = composer.compose(image_root, pinned)
        except ToolkitError as exc:
            root.set_attribute("outcome", "toolkit_refused")
            self._write_json({"error": str(exc), "error_code": "toolkit_refused"}, status=HTTPStatus.BAD_REQUEST)
            return None
        except Exception as exc:  # noqa: BLE001 - registry trouble: the caller may retry.
            root.set_attribute("outcome", "toolkit_composition_unavailable")
            self._write_json({"error": f"toolkit composition is unavailable: {exc}",
                              "error_code": "toolkit_composition_unavailable", "retryable": True},
                             status=HTTPStatus.SERVICE_UNAVAILABLE,
                             headers={"Retry-After": "1", "X-UCloud-Sandbox-Retryable": "true"})
            return None
        root.set_attribute("environment_root", composed)
        return replace(spec, toolkits=pinned, environment_root=composed)

    def _write_no_ready_node(self, demand: Any, error_code: str) -> None:
        self._write_json(
            {
                "error": "no ready node has resources for sandbox request",
                "error_code": error_code,
                "retryable": True,
                "pending_resources": demand.pending_resources.to_dict(),
                "oldest_pending_seconds": demand.oldest_pending_seconds,
            },
            status=HTTPStatus.SERVICE_UNAVAILABLE,
            headers={
                "Retry-After": str(SANDBOX_CREATE_BUSY_RETRY_AFTER_SECONDS),
                "X-UCloud-Sandbox-Retryable": "true",
            },
        )

    def _persist_failed_sandbox_demand(
        self,
        spec: SandboxSpec,
        route: SandboxRoute,
        *,
        failure_reason: str,
    ) -> None:
        self.routing_store.upsert_pending(
            spec.id,
            spec.requested_resources(),
            generation=route.generation,
            operation_id=route.create_operation_id,
            spec_hash=route.spec_hash,
            failure_reason=failure_reason,
        )

    def _write_image_pull_failed(self, image_response: ProxiedResponse) -> None:
        self._write_json({
            "error": (
                "image is not available on selected sandbox node; pull failed. "
                "For gateway-managed images, resubmit the build by image id "
                "before creating sandboxes."
            ),
            "pull": image_response.json(),
        }, status=HTTPStatus.BAD_GATEWAY)

    def _write_invalid_create_confirmation(self) -> None:
        self._write_json({
            "error": "node create response did not confirm the assigned sandbox generation and spec hash",
            "retryable": True,
        }, status=HTTPStatus.BAD_GATEWAY)

    def _confirm_sandbox_observation(self,route,confirm=None):
        confirmed=(confirm or self.routing_store.confirm_sandbox_observation)(route)
        if confirmed is None:
            self._write_json({'error':'sandbox ownership ended before worker confirmation',
                'error_code':'sandbox_observation_superseded','retryable':False},status=HTTPStatus.GONE)
            self._delete_unowned_create(route)
        return confirmed

    def _delete_unowned_create(self, created: SandboxRoute) -> None:
        """Delete a create's incarnation that lost its route while the worker made it.

        A DELETE that reached the worker before it registered the sandbox found
        nothing to delete (2026-11-04), so nothing else removes it. Fenced to its
        generation, so a newer incarnation on the same worker stays.
        """
        if not create_incarnation_unowned(self.routing_store.get_sandbox_readonly(created.sandbox_id), created):
            return
        operation_id = "unowned-" + hashlib.sha256(
            f"{created.sandbox_id}\0{created.generation}".encode()).hexdigest()[:32]
        response = self._proxy_request(
            created.node_url, f"/v1/sandboxes/{quote(created.sandbox_id, safe='')}", method="DELETE",
            timeout_seconds=REBOOT_REAP_TIMEOUT_SECONDS,
            extra_headers={SANDBOX_GENERATION_HEADER: str(created.generation),
                           SANDBOX_OPERATION_ID_HEADER: operation_id},
        )
        self.metrics_store.append("sandbox_unowned_create_delete", {
            "sandbox_id": created.sandbox_id, "generation": created.generation,
            "job_id": created.job_id, "status": int(response.status)})

    def _send_existing_sandbox_response(
        self,
        route: SandboxRoute,
        spec: SandboxSpec,
        *,
        status: HTTPStatus,
        pending: PendingSandboxDemand | None = None,
    ) -> bool:
        if not self._route_worker_is_fresh(route):
            return False
        record = self._sandbox_record_on_node(route.node_url, spec.id)
        if (
            record is None
            or not sandbox_record_matches_route(record, route, spec)
            or not _sandbox_record_is_ready(record)
        ):
            return False
        route = route_with_sandbox_record(route, record)
        route=self._confirm_sandbox_observation(route)
        if route is None:
            return True
        self.services.registry_refs.ensure_route_reference(route, touch=True)
        if pending is not None:
            record_sandbox_scheduled(
                self.metrics_store,
                sandbox_id=spec.id,
                route=route,
                resources=spec.requested_resources(),
                pending=pending,
            )
        self.services.registry_refs.record_image_used(spec.image)
        self._write_json({"sandbox": record, "recovered": True}, status=status)
        return True

    def _retry_sandbox_create_on_assigned_node(
        self,
        route: SandboxRoute,
        spec: SandboxSpec,
    ) -> None:
        """Replay an ambiguous create without changing its node or identity."""

        if route.spec_hash != sandbox_spec_fingerprint(spec):
            self._write_json(
                {"error": f"sandbox already exists with different spec: {spec.id}"},
                status=HTTPStatus.CONFLICT,
            )
            return
        if not self._route_worker_is_fresh(route, pull=True):
            self._write_route_worker_unreachable(route)
            return
        self.services.registry_refs.ensure_route_reference(route, touch=True)
        heartbeat = self._heartbeat_for_route(job_id=route.job_id)
        if heartbeat is None:
            self._write_route_worker_unreachable(route)
            return
        image_response = self._ensure_image_for_create(heartbeat, spec.image, spec.environment_root)
        if image_response is not None and image_response.status >= 400:
            self._send_proxied_response(image_response)
            return
        response = self._proxy_request(
            route.node_url,
            "/v1/sandboxes",
            method="POST",
            body=sandbox_create_request_body(spec, route),
            timeout_seconds=SANDBOX_CREATE_PROXY_TIMEOUT_SECONDS,
        )
        payload = response.json()
        record = payload.get("sandbox")
        if 200 <= response.status < 300:
            if not isinstance(record, dict) or not sandbox_record_matches_route(
                record, route, spec
            ):
                self._write_invalid_create_confirmation()
                return
            stored = self._confirm_sandbox_observation(route_with_sandbox_record(route, record))
            if stored is None:
                return
            self.services.registry_refs.ensure_route_reference(stored, touch=True)
            self.services.registry_refs.record_image_used(spec.image)
            self._write_json(
                {"sandbox": record, "recovered": True},
                status=HTTPStatus.OK,
            )
            return
        if is_duplicate_sandbox_response(response, spec.id) and (
            self._send_existing_sandbox_response(
                route,
                spec,
                status=HTTPStatus.OK,
            )
        ):
            return
        rejection_reason = node_create_rejection_reason(response)
        if rejection_reason is not None:
            removed = self.routing_store.delete_sandbox_if_current(
                spec.id,
                generation=route.generation,
                create_operation_id=route.create_operation_id,
            )
            if removed is not None:
                self.services.registry_refs.release_route_reference(removed)
                self._persist_failed_sandbox_demand(
                    spec,
                    route,
                    failure_reason=rejection_reason,
                )
                excluded_job_ids = (route.job_id,)
                self._create_sandbox_on_node_locked(
                    spec,
                    excluded_job_ids=excluded_job_ids,
                    last_failure_reason=rejection_reason,
                    image_resolved=True,
                )
                return
        # Ambiguous failures retain the identity fence for another identical
        # replay. A closed admission gate is synchronous and definitive, so its
        # route was removed above and the request can be placed elsewhere.
        self._send_proxied_response(response)

    def _write_registry_lease_unavailable(
        self,
        _exc: RegistryImageReferenceUnavailable,
    ) -> None:
        self._write_json(
            {
                "error": "registry image-use state is unavailable",
                "retryable": True,
            },
            status=HTTPStatus.SERVICE_UNAVAILABLE,
            headers={"Retry-After": "2"},
        )

    def _write_create_in_progress_response(self, sandbox_id: str) -> None:
        self._write_json(
            {
                "error": "sandbox creation is already in progress",
                "retryable": True,
                "sandbox_id": sandbox_id,
            },
            status=HTTPStatus.SERVICE_UNAVAILABLE,
            headers={
                "Retry-After": str(SANDBOX_CREATE_IN_PROGRESS_RETRY_AFTER_SECONDS),
                "X-UCloud-Sandbox-Retryable": "true",
            },
        )

    def _sandbox_record_on_node(
        self,
        node_url: str,
        sandbox_id: str,
    ) -> dict[str, Any] | None:
        response = self._proxy_request(
            node_url,
            f"/v1/sandboxes?sandbox_id={quote(sandbox_id, safe='')}",
            method="GET",
            timeout_seconds=NODE_RECOVERY_PROXY_TIMEOUT_SECONDS,
        )
        if response.status >= 400:
            return None
        raw_sandboxes = response.json().get("sandboxes")
        if not isinstance(raw_sandboxes, list):
            return None
        for record in raw_sandboxes:
            if not isinstance(record, dict):
                continue
            spec = record.get("spec")
            existing_id = spec.get("id") if isinstance(spec, dict) else None
            if existing_id == sandbox_id:
                return record
        return None

    def _register_image_recipes(self) -> None:
        """POST /v1/image-recipes {"recipes": [{name, context_archive_digest,
        context_archive_size, dockerfile?, build_args?, retention?}], "partial"?}:
        names a trainer will ask for, with the recipe that builds each (contexts
        are uploaded first through /v1/image-contexts) or the prepared image
        (prepared_reference), and their environment, tasks and source. A refused
        name refuses the request, unless "partial": the rest register and the
        refused come back with their reasons."""
        from .gateway.image_recipes import MAX_RECIPES_PER_REQUEST, RecipeError, keep_context, validate_recipe
        if self.image_recipes is None:
            self._write_json({"error": "image recipes are not available on this deployment",
                              "error_code": "image_recipes_unavailable"}, status=HTTPStatus.BAD_REQUEST)
            return
        try:
            raw = self._read_json_body()
            rows = raw.get("recipes") if isinstance(raw, dict) and set(raw) <= {"recipes", "partial"} else None
            partial = raw.get("partial") is True if isinstance(raw, dict) else False
            if not isinstance(rows, list) or not 0 < len(rows) <= MAX_RECIPES_PER_REQUEST:
                raise RecipeError(f"payload must be {{\"recipes\": [...]}} with 1-{MAX_RECIPES_PER_REQUEST} recipes")
            recipes = [validate_recipe(row) for row in rows]
            missing, unprepared, baseless = [], [], []
            for recipe in recipes:
                if recipe.get("prepared_reference"):
                    if self._prepared_image_reference(recipe["prepared_reference"]) is None:
                        unprepared.append(recipe["name"])
                    continue
                digest, size = recipe["context_archive_digest"], recipe["context_archive_size"]
                try:
                    uploaded_build_context_reference({"context_archive_digest": digest, "context_archive_size": size,
                                                      "context_archive_format": "tar.gz", "context_path": "."},
                                                     self.build_context_store)
                    keep_context(self.build_context_store, self.image_recipe_contexts, digest, size)
                except (FileNotFoundError, ValueError):
                    missing.append(recipe["name"])
                    continue
                if recipe.get("environment"):  # An index name: only what builds on a prepared image.
                    recipe["base"] = self._prepared_base(recipe)
                    if recipe["base"] is None:
                        baseless.append(recipe["name"])
            refused = ([{"name": name, "error_code": "build_context_missing"} for name in missing]
                       + [{"name": name, "error_code": "image_not_prepared",
                           "error": "the prepared image is not in the chunk store"} for name in unprepared]
                       + [{"name": name, "error_code": "image_not_prepared",
                           "error": "the recipe builds on no prepared image"} for name in baseless])
            if partial:
                skip = {row["name"] for row in refused}
                registered = self.image_recipes.register([r for r in recipes if r["name"] not in skip])
                self._write_json({"registered": len(registered), "changed": sum(row["changed"] for row in registered),
                                  "recipes": registered, "refused": refused})
                return
            if missing:
                self._write_json({"error": "build contexts are not uploaded", "error_code": "build_context_missing",
                                  "names": missing[:100]}, status=HTTPStatus.BAD_REQUEST)
                return
            if unprepared or baseless:
                self._write_json({"error": "prepared images are not in the chunk store" if unprepared else
                                  "these recipes build on no prepared image",
                                  "error_code": "image_not_prepared", "names": (unprepared + baseless)[:100]},
                                 status=HTTPStatus.BAD_REQUEST)
                return
            registered = self.image_recipes.register(recipes)
        except (json.JSONDecodeError, ValueError) as exc:
            self._write_json({"error": str(exc), "error_code": "invalid_image_recipe"}, status=HTTPStatus.BAD_REQUEST)
            return
        self._write_json({"registered": len(registered), "changed": sum(row["changed"] for row in registered),
                          "recipes": registered})

    def _ensure_images(self) -> None:
        """POST /v1/images/ensure {"names": [...]}: each registered name's state
        (ready with its reference, building, queued, failed, unknown); missing
        images are submitted for building. Idempotent: callers poll it."""
        from .gateway.image_recipes import RecipeError
        if self.image_recipes is None:
            self._write_json({"error": "image recipes are not available on this deployment",
                              "error_code": "image_recipes_unavailable"}, status=HTTPStatus.BAD_REQUEST)
            return
        try:
            raw = self._read_json_body()
            names = raw.get("names") if isinstance(raw, dict) and set(raw) == {"names"} else None
            if not isinstance(names, list) or not names or not all(isinstance(n, str) and n for n in names):
                raise RecipeError('payload must be {"names": [non-empty strings]}')
            images = self._recipe_ensurer().ensure(names)
        except (json.JSONDecodeError, ValueError) as exc:
            self._write_json({"error": str(exc), "error_code": "invalid_ensure_request"},
                             status=HTTPStatus.BAD_REQUEST)
            return
        counts: dict[str, int] = {}
        for status in images.values():
            counts[status["state"]] = counts.get(status["state"], 0) + 1
        self._write_json({"images": images, "counts": counts})

    def _prepared_image_reference(self, reference: str) -> str | None:
        """repository@digest of a prepared image -> the reference a sandbox
        creates from (this registry's host), while the chunk store holds it."""
        repository, _, digest = reference.partition("@")
        roots = getattr(self.services.registry_refs.dependency_resolver, "image_roots", None)
        host = urlparse(self.services.images.registry_url or "").netloc
        row = roots.get(repository, digest) if roots is not None and host else None
        if row is None or row["state"] not in ("switched", "released"):
            return None
        return f"{host}/{repository}@{digest}"

    def _prepared_base(self, recipe: dict[str, Any]) -> dict[str, str] | None:
        """The prepared image a recipe builds on, {kind, reference} (the build
        path's own match: prepared_images.choose), while the chunk store holds
        it; None when the recipe builds on nothing prepared."""
        from .managed_registry import manifest_digest_from_image_ref, registry_repository_tag_from_image_ref
        from .prepared_images import MAX_TEXT_BYTES, read_context
        catalog = getattr(self, "prepared_image_catalog", None)
        if catalog is None or recipe["build_args"]:
            return None
        try:
            _members, files = read_context(self.build_context_store, recipe["context_archive_digest"])
            text = files.get(recipe["dockerfile"], b"")
            decision = catalog.choose(text.decode(), files) if 0 < len(text) <= MAX_TEXT_BYTES else None
        except (ValueError, OSError, EOFError, UnicodeError):
            return None
        if not decision or decision.get("kind") not in ("foundation", "source", "complete_recipe"):
            return None
        coordinates = registry_repository_tag_from_image_ref(decision["reference"])
        digest = manifest_digest_from_image_ref(decision["reference"])
        if coordinates is None or not digest or self._prepared_image_reference(f"{coordinates[0]}@{digest}") is None:
            return None
        return {"kind": decision["kind"], "reference": f"{coordinates[0]}@{digest}"}

    def _read_image_index(self, path: str) -> None:
        """GET /v1/image-index: names per environment and state.
        GET /v1/image-index/names?environment=&state=&after=&limit=: a page of names.
        GET /v1/image-index/name?name=: one name in full.
        GET /v1/image-index/task-ids?environment=: the tasks a trainer may sample."""
        from .gateway.image_recipes import RecipeError
        if self.image_recipes is None:
            self._write_json({"error": "image recipes are not available on this deployment",
                              "error_code": "image_recipes_unavailable"}, status=HTTPStatus.BAD_REQUEST)
            return
        query = {key: values[-1] for key, values in parse_qs(urlparse(self.path).query).items()}
        try:
            # Builds that finished since their last ensure read as ready, not building.
            self._recipe_ensurer().settle()
        except Exception:  # noqa: BLE001 - the index still answers from its rows.
            import logging
            logging.getLogger(__name__).warning("image index: settling finished builds failed", exc_info=True)
        try:
            if path == "/v1/image-index":
                summary = self.image_recipes.summary()
                totals: dict[str, int] = {}
                for row in summary.values():
                    for key in ("names", "tasks", "prepared", "recipes"):
                        totals[key] = totals.get(key, 0) + row[key]
                self._write_json({"environments": summary, "totals": totals})
            elif path == "/v1/image-index/names":
                names, cursor = self.image_recipes.names(
                    environment=query.get("environment"), state=query.get("state"), after=query.get("after", ""),
                    limit=int(query.get("limit", 500)))
                self._write_json({"names": names, "next": cursor})
            elif path == "/v1/image-index/name":
                detail = self.image_recipes.detail(query.get("name", ""))
                if detail is None:
                    self._write_json({"error": "name is not registered", "error_code": "image_name_unknown"},
                                     status=HTTPStatus.NOT_FOUND)
                else:
                    self._write_json(detail)
            elif path == "/v1/image-index/task-ids":
                environment = query.get("environment")
                if not environment:
                    raise RecipeError("environment is required")
                task_ids, excluded = self.image_recipes.task_ids(environment)
                self._write_json({"environment": environment, "task_ids": task_ids, "excluded": excluded})
            else:
                self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)
        except ValueError as exc:
            self._write_json({"error": str(exc), "error_code": "invalid_image_index_request"},
                             status=HTTPStatus.BAD_REQUEST)

    def _recipe_ensurer(self) -> Any:
        from .gateway.image_recipes import RecipeEnsurer, Submission, restore_context

        def resolve(image_id: str) -> str | None:
            reference, error = self.services.images.resolve(self, image_id, reference_kind="name")
            return None if error is not None or reference == image_id else reference

        def build_status(build_id: str) -> tuple[str | None, dict[str, Any] | None]:
            if self.sandbox_builds is not None and build_id.startswith("sandbox:"):
                return self.sandbox_builds.status(build_id)
            try:
                records = self._image_build_records_for_key(build_id)
            except Exception:  # noqa: BLE001 - builders unreachable: unknown for now, not lost.
                return "unknown", None
            if not records:
                return None, None
            build = records[0]
            status = str(build.get("status") or "")
            return (status if status in {"succeeded", "failed"} else "running"), build

        def adopt(build: dict[str, Any]) -> None:
            image = build.get("image")
            if build.get("sandbox_build") and self.sandbox_builds is not None:
                image = self.sandbox_builds.adopt(build)
            if isinstance(image, dict) and image_record_available_to_sandboxes(image):
                image = self.services.images.record_with_digest(image)
                try:
                    self.image_manager.store.upsert(ImageRecord.from_dict(image))
                except ValueError:
                    return
                self.services.images.invalidate_inventory()

        def submit(payload: dict[str, Any]) -> Any:
            restore_context(self.image_recipe_contexts, self.build_context_store,
                            payload["context_archive_digest"], payload["context_archive_size"])
            if self.sandbox_builds is not None:
                build_id = self.sandbox_builds.submit(payload)
                if build_id is not None:
                    return Submission("building", build_id=build_id)
            result = self._dispatch_image_build(payload)
            body = result.response.json() if result.response is not None else (result.payload or {})
            if 200 <= int(result.status) < 300 and isinstance(body.get("build"), dict):
                build = body["build"]
                if build.get("status") == "failed":
                    return Submission("failed", error=str(build.get("error") or "build failed")[:2000])
                return Submission("building", build_id=str(build.get("build_id") or payload["id"]))
            error = str(body.get("error") or f"build dispatch answered {int(result.status)}")[:2000]
            if int(result.status) >= 500 or body.get("retryable"):
                return Submission("queued", error=error)
            return Submission("failed", error=error)

        def protect(image_id: str) -> None:
            reference = resolve(image_id)
            if reference is not None:
                self.services.registry_refs.ensure_image_reference(reference, f"image-recipe-pinned:{image_id}")

        return RecipeEnsurer(self.image_recipes, resolve=resolve, build_status=build_status, adopt=adopt,
                             submit=submit, protect=protect, release=self._release_recipe_images,
                             resolve_prepared=self._prepared_image_reference)

    def _release_recipe_images(self, references: dict[str, str]) -> dict[str, str]:
        """{image_id: reference} -> {image_id: released | kept | pending}. An image
        built into the chunk store gets its image_roots row (born there: old and
        new root are one) and loses its OCI manifest through release_oci's
        fences; one held by a lease or a route waits for a later call."""
        import logging
        from .chunk_migrate import release_oci
        from .environment_artifact import RafsEnvironmentComponent, load_image_environment
        from .managed_registry import RegistryClient, manifest_digest_from_image_ref, registry_repository_tag_from_image_ref
        refs = self.services.registry_refs
        resolver = refs.dependency_resolver
        roots = getattr(resolver, "image_roots", None)
        if roots is None or refs.usage_store is None or not self.services.images.registry_url:
            return {}
        outcome, keys = {}, {}
        for image_id, reference in references.items():
            coordinates = registry_repository_tag_from_image_ref(reference)
            digest = manifest_digest_from_image_ref(reference)
            if coordinates is None or not digest:
                continue
            key = (coordinates[0], digest)
            try:
                row = roots.get(*key)
                if row is None:
                    root, environment = load_image_environment(resolver.registry, *key)
                    if type(resolver.registry.load(environment.environment.base)) is not RafsEnvironmentComponent:
                        outcome[image_id] = "kept"  # An EROFS build: its OCI copy is its image.
                        continue
                    roots.record_converted(*key, config_digest=environment.source_image, old_root=root,
                                           new_root=root, wave="recipe", build_input=False,
                                           detail="built into the chunk store from an image recipe")
                    row = roots.get(*key)
                for state in {"converted": ("switched", "released"), "switched": ("released",)}.get(row["state"], ()):
                    roots.transition(*key, state, detail="image recipe")
                keys[key] = image_id
            except Exception as exc:  # noqa: BLE001 - registry trouble: retried on a later ensure.
                logging.getLogger(__name__).warning("image recipe %s: not released yet: %s", image_id, exc)
        if not keys:
            return outcome
        summary = release_oci(roots, RegistryClient(self.services.images.registry_url), refs.usage_store, "recipe",
                              catalog_file=self.prepared_image_catalog.path, routing_store=self.routing_store,
                              keys=set(keys), execute=True)
        done = roots.oci_released()
        released = {key for key in keys if key in done}
        for key, image_id in keys.items():
            outcome[image_id] = "released" if key in released else "pending"
        if summary.get("errors"):
            logging.getLogger(__name__).warning("image recipe release errors: %s", summary["errors"])
        return outcome

    def _route_image_build(self) -> None:
        try:
            body = self._read_raw_body(max_bytes=self.max_json_body_bytes)
            raw = json.loads(body.decode("utf-8")) if body else None
            if not isinstance(raw, dict):
                raise ValueError("image build payload must be a JSON object")
        except (json.JSONDecodeError, ValueError) as exc:
            self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return
        self._write_build_dispatch(self._dispatch_image_build(raw))

    def _write_build_dispatch(self, result: BuildDispatch) -> None:
        if result.response is not None:
            self._send_proxied_response(result.response)
        else:
            self._write_json(result.payload, status=result.status, headers=result.headers)

    def _dispatch_image_build(self, raw: dict[str, Any]) -> BuildDispatch:
        return self.services.builds.dispatch_build(
            self,
            raw,
            select_builder=self._select_builder_node,
            ensure_context=self._ensure_node_build_context,
            record_terminal_metrics=self._record_terminal_build_metrics,
        )

    def _ensure_node_build_context(
        self,
        node_url: str,
        reference: tuple[str, int],
    ) -> ProxiedResponse:
        return self.services.builds.ensure_node_build_context(self, node_url, reference)

    def _route_image_pull(self) -> None:
        self.services.builds.route_image_pull(
            self,
            warm_image=self._warm_image_on_ready_nodes,
        )

    def _route_sandbox_request(self, sandbox_id: str, path: str) -> None:
        self.services.sandbox_proxy.route_sandbox_request(
            self,
            sandbox_id,
            path,
            warm_wake_route=self._warm_wake_route,
            route_admitted=self._route_sandbox_request_admitted,
        )

    def _warm_wake_route(self, sandbox_id: str, generation: int) -> bool:
        return self.services.sandbox_proxy.warm_wake_route(self, sandbox_id, generation)

    def _write_missing_sandbox_route(self, sandbox_id: str) -> None:
        self.services.sandbox_proxy.write_missing_sandbox_route(self, sandbox_id)

    def _write_absent_route(self, sandbox_id: str) -> None:
        self.services.sandbox_proxy.write_absent_route(self, sandbox_id)

    def _route_sandbox_request_admitted(self, sandbox_id: str, path: str) -> None:
        self.services.sandbox_proxy.route_sandbox_request_admitted(
            self,
            sandbox_id,
            path,
            parse_lifecycle=self._parse_lifecycle_request,
            prepare_program=self._prepare_program_lifecycle,
            prepare_forwarding=self._prepare_route_for_forwarding,
            lifecycle_body=self._lifecycle_proxy_body,
            finalize_response=self._finalize_sandbox_proxy_response,
        )

    def _prepare_route_for_forwarding(
        self,
        sandbox_id: str,
        route: SandboxRoute,
        sandbox_http_route: SandboxHttpRoute | None,
        lifecycle_action: str,
        lifecycle_payload: dict[str, Any],
    ) -> tuple[SandboxRoute, bool] | None:
        return self.services.sandbox_proxy.prepare_route_for_forwarding(
            self,
            sandbox_id,
            route,
            sandbox_http_route,
            lifecycle_action,
            lifecycle_payload,
            prepare_wake_placement=self._prepare_wake_placement,
            record_program_transition=self._record_program_request_transition,
            prepare_delete=self._prepare_delete_route,
            perform_implicit_wake=self._perform_implicit_wake,
        )

    def _finalize_sandbox_proxy_response(
        self,
        route: SandboxRoute,
        sandbox_http_route: SandboxHttpRoute | None,
        lifecycle_action: str,
        lifecycle_payload: dict[str, Any],
        transport_reset: bool,
        response: ProxiedResponse,
    ) -> None:
        self.services.sandbox_proxy.finalize_sandbox_proxy_response(
            self,
            route,
            sandbox_http_route,
            lifecycle_action,
            lifecycle_payload,
            transport_reset,
            response,
            handle_lifecycle_response=self._handle_lifecycle_proxy_response,
        )

    def _prepare_program_lifecycle(
        self,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
    ) -> None:
        self.services.sandbox_proxy.prepare_program_lifecycle(
            self,
            route,
            action,
            payload,
            record_program_transition=self._record_program_request_transition,
        )

    def _prepare_wake_placement(
        self, route: SandboxRoute
    ) -> tuple[SandboxRoute, bool] | None:
        return self.services.sandbox_proxy.prepare_wake_placement(
            self,
            route,
            wake_placement=self._wake_placement,
            write_wake_unavailable=self._write_wake_unavailable,
        )

    def _lifecycle_proxy_body(
        self,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
    ) -> bytes | None:
        return self.services.sandbox_proxy.lifecycle_proxy_body(
            self, route, action, payload
        )

    def _parse_lifecycle_request(
        self,
        route: SandboxRoute,
        action: str,
        body: bytes | None,
    ) -> dict[str, Any] | None:
        return self.services.sandbox_proxy.parse_lifecycle_request(
            self, route, action, body
        )

    def _prepare_delete_route(self, route: SandboxRoute) -> SandboxRoute | None:
        return self.services.sandbox_proxy.prepare_delete_route(
            self,
            route,
            finish_detach=self._finish_sandbox_detach,
        )

    def _perform_implicit_wake(self, route: SandboxRoute) -> SandboxRoute | None:
        return self.services.sandbox_proxy.perform_implicit_wake(
            self,
            route,
            commit_lifecycle=self._commit_lifecycle_response,
        )

    def _handle_lifecycle_proxy_response(
        self,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
        response: ProxiedResponse,
    ) -> SandboxRoute | None:
        return self.services.sandbox_proxy.handle_lifecycle_proxy_response(
            self,
            route,
            action,
            payload,
            response,
            record_program_transition=self._record_program_request_transition,
            commit_lifecycle=self._commit_lifecycle_response,
            record_completed=self._record_completed_program_lifecycle,
        )

    def _commit_lifecycle_response(
        self,
        route: SandboxRoute,
        action: str,
        response: ProxiedResponse,
        *,
        lifecycle_payload: dict[str, Any] | None = None,
    ) -> SandboxRoute | None:
        return self.services.sandbox_proxy.commit_lifecycle_response(
            self,
            route,
            action,
            response,
            lifecycle_payload=lifecycle_payload,
            record_completed=self._record_completed_program_lifecycle,
        )

    def _record_completed_program_lifecycle(
        self,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
        *,
        committed=None,
    ) -> None:
        self.services.sandbox_proxy.record_completed_program_lifecycle(
            self,
            route,
            action,
            payload,
            committed=committed,
            record_program_transition=self._record_program_request_transition,
        )

    def _record_program_request_transition(
        self,
        route: SandboxRoute,
        lifecycle_payload: dict[str, Any],
        *,
        state: str,
        parked_at: str | None = None,
        response_ready: bool = False,
        last_error: str = "",
        clear_error: bool = False,
    ) -> tuple[ProgramRequestState | None, bool]:
        return self.services.sandbox_proxy.record_program_request_transition(
            self,
            route,
            lifecycle_payload,
            state=state,
            parked_at=parked_at,
            response_ready=response_ready,
            last_error=last_error,
            clear_error=clear_error,
        )

    def _read_worker_heartbeat(self, node_url: str) -> Any:
        return self.services.sandbox_proxy.read_worker_heartbeat(self, node_url)

    def _refresh_worker(self, heartbeat: NodeHeartbeat) -> NodeHeartbeat | None:
        return self.services.sandbox_proxy.refresh_worker(self, heartbeat)

    def _refresh_wake_capacity(self, route: SandboxRoute) -> None:
        self.services.sandbox_proxy.refresh_wake_capacity(self, route)

    def _wake_placement(self) -> WakePlacement:
        return self.services.sandbox_proxy.wake_placement(
            self,
            select_destination=lambda route: self._select_migration_destination(
                route, requested_node_id="", require_active_resources=True
            ),
            finish_detach=self._finish_sandbox_detach,
            relocate=self._relocate_sandbox,
            refresh_capacity=self._refresh_wake_capacity,
            reserve_local=self._reserve_local_wake,
        )

    def _reserve_local_wake(self, route):
        return self.services.sandbox_proxy.reserve_local_wake(self, route)

    def _write_wake_unavailable(self, outcome: WakeUnavailable) -> None:
        self.services.sandbox_proxy.write_wake_unavailable(self, outcome)

    def _wake_admission(self) -> WakeAdmission:
        return self.services.sandbox_proxy.wake_admission(self)

    def _reserve_local_wake_batch(self, batch):
        return self.services.sandbox_proxy.reserve_local_wake_batch(self, batch)

    def _route_exec_request(self, session_id: str) -> None:
        try:
            route, heartbeat = self.exec_routing.resolve(session_id, refresh=self._refresh_worker)
        except ExecRouteUnavailable as exc:
            self._write_json(exc.payload, status=exc.status, headers=exc.headers)
            return
        self._pooled_node_body_origin = heartbeat.node_url.rstrip("/")
        try:
            body = (
                self._read_raw_body(max_bytes=DEFAULT_MAX_PROXY_BODY_BYTES)
                if self.command in {"POST", "PUT", "PATCH"}
                else None
            )
        except ValueError as exc:
            self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return
        if (self.command == "GET" and urlparse(self.path).path.endswith("/events")
                and self.async_responses is not None):
            # This route has one transport selected at server bootstrap. After
            # parsing/auth/authoritative resolution, only asynchronous I/O remains.
            if self.headers.get("Transfer-Encoding") or self.headers.get("Content-Length", "0") != "0":
                self._write_json({"error": "event polls must not contain a request body"},
                                 status=HTTPStatus.BAD_REQUEST)
                return
            self._defer_node_response(route.node_url, self.path, method="GET", event_poll=True)
            return
        response = self._proxy_request(
            route.node_url,
            self.path,
            method=self.command,
            body=body,
        )
        self._send_proxied_response(response)

    def _defer_node_response(self, node_url, path, *, method, body=None,
                             extra_headers=None, event_poll=False) -> bool:
        """Detach only an authorized RPC with no gateway response projection.

        Buffered upload bytes move from the bounded HTTP handler to the existing
        memory budget. If that budget is occupied, retain the handler's bounded
        synchronous path; never queue/replay a mutation after dispatch.
        """
        if self.async_responses is None:
            return False
        weight = max(1, len(body)) if body is not None else 0
        limiter = self.upload_memory_limiter
        if weight and not limiter.acquire(blocking=False, weight=weight):
            return False
        release = (lambda: limiter.release(weight=weight)) if weight else None
        try:
            proxied = self._build_proxy_request(
                node_url, path, method=method, body=body, extra_headers=extra_headers,
            )
            headers = node_request_headers(proxied, allow_body_keep_alive=(
                getattr(self, "_pooled_node_body_origin", None) == node_url.rstrip("/")
            ))
            self.server.defer_proxy_response(
                self.request, url=proxied.full_url, headers=headers,
                trace_headers=self.telemetry.current_trace_headers(), telemetry=self.telemetry,
                method=method, body=body, event_poll=event_poll, release=release,
            )
            self.close_connection = True
            return True
        except BaseException as exc:
            if release is not None:
                release()
            if not isinstance(exc, (OSError, error.URLError, RuntimeError)):
                raise
            self._send_proxied_response(node_transport_error_response(exc))
            return True

    def _heartbeat_for_route(self, *, job_id: str, include_inventory: bool = True) -> NodeHeartbeat | None:
        # Last lookup wins: the next node RPC of this request may keep its
        # connection after a framed body only for the worker just resolved.
        fleet = self.services.fleet
        heartbeat = fleet.heartbeat_for_route(job_id=job_id, include_inventory=include_inventory)
        self._pooled_node_body_origin = fleet.body_keepalive_origin(heartbeat)
        return heartbeat

    def _route_worker_is_fresh(self, route: SandboxRoute | ExecRoute, *, pull: bool = False) -> bool:
        heartbeat = self._heartbeat_for_route(
            job_id=route.job_id,
            include_inventory=False,
        )
        fleet = self.services.fleet
        if pull and heartbeat is not None and not heartbeat.is_fresh(utc_now(), fleet.heartbeat_ttl_seconds):
            # Silence is never loss: every sandbox_worker_unreachable answer
            # follows one shared pull of the worker (HeartbeatIngest.refresh).
            heartbeat = self._refresh_worker(heartbeat)
            self._pooled_node_body_origin = fleet.body_keepalive_origin(heartbeat)
        return bool(
            heartbeat is not None
            and heartbeat.node_url
            and heartbeat.is_fresh(utc_now(), fleet.heartbeat_ttl_seconds)
        )

    def _write_route_worker_unreachable(self, route: SandboxRoute | ExecRoute) -> None:
        self._write_json(
            {
                "error": "sandbox worker heartbeat is stale or unavailable",
                "error_code": "sandbox_worker_unreachable",
                "retryable": True,
                "node_id": route.node_id,
                "job_id": route.job_id,
            },
            status=HTTPStatus.SERVICE_UNAVAILABLE,
            headers={
                "Retry-After": "1",
                "X-UCloud-Sandbox-Retryable": "true",
            },
        )

    def _external_image_import(
        self, image: str, *, wait: bool,
    ) -> tuple[str, dict[str, Any] | None]:
        """Map an external image to its imported managed copy (docs/images.md).

        Only fleets whose workers run immutable environments import; their
        workers cannot run an image without a signed attachment. Returns the
        pinned managed reference once the import is published. Otherwise it
        submits the import and, when ``wait`` is set, returns a pending error.
        """

        submitter = getattr(self, "image_import_submitter", None)
        image = image.strip()
        if submitter is None or not image:
            return image, None
        images = self.services.images
        if images.is_managed(image):
            return image, None
        import_id = import_image_id(image)
        resolved, resolution_error = images.resolve(self, import_id, reference_kind="name")
        if resolution_error is None and manifest_digest_from_image_ref(resolved):
            return resolved, None
        pressure = images.disk_refusal()
        if pressure is not None:
            # The import would push its layers and environment into a full
            # registry; the create retries once retention has freed space.
            return image, (
                registry_disk_pressure_payload(pressure, action="image imports")
                | {"image": image, "import_id": import_id}
                if wait else None
            )
        failure = self._image_import_failure(import_id)
        submitter.ensure_submitted(import_id, image)
        if not wait:
            return image, None
        if failure:
            return image, {
                "error": f"importing {image} failed: {failure}",
                "error_code": "image_import_failed",
                "retryable": False,
                "image": image,
                "import_id": import_id,
            }
        return image, {
            "error": f"image {image} is being imported for immutable workers",
            "error_code": "image_import_pending",
            "retryable": True,
            "image": image,
            "import_id": import_id,
        }

    def _image_import_failure(self, import_id: str) -> str:
        try:
            records = self._image_build_records_for_key(import_id)
        except Exception:
            return ""
        if not records:
            return ""
        latest = sorted(
            records,
            key=lambda item: (str(item.get("created_at") or ""), str(item.get("build_id") or "")),
        )[-1]
        if str(latest.get("status") or "") != "failed":
            return ""
        return str(latest.get("error") or latest.get("log_tail") or "build failed")[-500:]

    def _write_image_import_error(self, payload: dict[str, Any]) -> None:
        retryable = payload.get("retryable") is True
        retry_after = (
            REGISTRY_DISK_RETRY_AFTER_SECONDS
            if payload.get("error_code") == REGISTRY_DISK_PRESSURE_ERROR_CODE
            else IMPORT_RETRY_AFTER_SECONDS
        )
        self._write_json(
            payload,
            status=HTTPStatus.SERVICE_UNAVAILABLE if retryable else HTTPStatus.BAD_REQUEST,
            headers=(
                {"Retry-After": str(retry_after), "X-UCloud-Sandbox-Retryable": "true"}
                if retryable else None
            ),
        )

    def _write_image_resolution_error(self, payload: dict[str, Any]) -> None:
        transient = payload.get("error_code") in TRANSIENT_IMAGE_RESOLUTION_ERROR_CODES
        self._write_json(
            payload,
            status=HTTPStatus.SERVICE_UNAVAILABLE
            if transient
            else HTTPStatus.BAD_REQUEST,
            headers=(
                {"Retry-After": "1", "X-UCloud-Sandbox-Retryable": "true"}
                if transient
                else None
            ),
        )

    def _resolve_request_image_reference(self, image: str) -> tuple[str, dict[str, Any] | None]:
        """Resolve with the reference kind this request's header selects."""
        try:
            reference_kind = image_reference_kind_from_headers(self.headers)
        except ValueError as exc:
            return image, {
                "error": str(exc),
                "error_code": "invalid_image_reference_kind",
                "retryable": False,
            }
        return self.services.images.resolve(self, image, reference_kind=reference_kind)

    def _image_cache_candidates(
        self,
        *,
        resources: ResourceQuantity,
        sandbox_nodes_only: bool,
    ) -> list[NodeHeartbeat]:
        return self.services.builds.image_cache_candidates(
            self,
            resources=resources,
            sandbox_nodes_only=sandbox_nodes_only,
        )

    def _select_builder_node(
        self, *, image_id: str = "", reserve: bool = False,
    ) -> NodeHeartbeat | None:
        return self.services.builds.select_builder_node(
            self, image_id=image_id, reserve=reserve
        )

    def _nodes_with_image(
        self,
        image: str,
        heartbeats: list[NodeHeartbeat],
        *,
        image_id: str = "",
        use_heartbeat_cache: bool = True,
        probe_uncached: bool = True,
    ) -> set[str]:
        return self.services.builds.nodes_with_image(
            self,
            image,
            heartbeats,
            image_id=image_id,
            use_heartbeat_cache=use_heartbeat_cache,
            probe_uncached=probe_uncached,
        )

    def _node_has_image(
        self,
        heartbeat: NodeHeartbeat,
        image: str,
        *,
        image_id: str = "",
        use_heartbeat_cache: bool = True,
    ) -> bool:
        return self.services.builds.node_has_image(
            self,
            heartbeat,
            image,
            image_id=image_id,
            use_heartbeat_cache=use_heartbeat_cache,
            nodes_with_image=self._nodes_with_image,
        )

    def _ensure_image_for_create(
        self, heartbeat: NodeHeartbeat, image: str, environment_root: str | None = None,
    ) -> ProxiedResponse | None:
        if environment_root and self._dispatched_root(image) == environment_root:
            # The create attaches its pinned chunk-store root itself. The node's
            # pull would resolve the annotation, the released old root (M2 §3.3).
            return None
        if not image.strip() or heartbeat_has_image(
            heartbeat,
            image,
            require_digest=self.services.registry_refs.requires_digest_identity(image),
        ):
            return None

        def pull() -> ProxiedResponse | None:
            # The route can be canceled while this task runs. Protect the
            # registry image independently of that route's lifetime.
            self.services.registry_refs.ensure_image_lease(
                image,
                registry_operation_lease_owner("create-image-pull", key),
                touch=True,
            )
            return self._ensure_image_on_node(heartbeat, image, environment_root)

        key = (
            heartbeat.job_id,
            heartbeat.node_epoch,
            heartbeat.node_url or "",
            image,
            environment_root,
        )
        return self.create_image_pull_tasks.run(key, pull)

    def _ensure_image_on_node(
        self,
        heartbeat: NodeHeartbeat,
        image: str,
        environment_root: str | None = None,
    ) -> ProxiedResponse | None:
        return self.services.builds.ensure_image_on_node(
            self,
            heartbeat,
            image,
            environment_root,
            node_has_image=self._node_has_image,
            pull_image=self._pull_image_on_node,
        )

    def _warm_image_on_ready_nodes(
        self,
        image: str,
        *,
        count: int,
        resources: ResourceQuantity,
        sandbox_nodes_only: bool,
        image_id: str = "",
    ) -> dict[str, Any]:
        return self.services.builds.warm_image_on_ready_nodes(
            self,
            image,
            count=count,
            resources=resources,
            sandbox_nodes_only=sandbox_nodes_only,
            image_id=image_id,
            node_has_image=self._node_has_image,
            pull_image=self._pull_image_on_node,
        )

    def _pull_image_on_node(
        self,
        heartbeat: NodeHeartbeat,
        image: str,
        *,
        image_id: str = "",
        environment_root: str | None = None,
    ) -> ProxiedResponse:
        return self.services.builds.pull_image_on_node(
            self,
            heartbeat,
            image,
            image_id=image_id,
            environment_root=environment_root,
            dispatched_root=self._dispatched_root,
        )

    def _dispatched_root(self, image: str) -> str | None:
        if not self.dispatch_environment_roots:
            return None
        roots = getattr(self.services.registry_refs.dependency_resolver, "image_roots", None)
        coordinates = registry_repository_tag_from_image_ref(image)
        digest = manifest_digest_from_image_ref(image)
        return roots.dispatch_root(coordinates[0], digest) if roots is not None and coordinates and digest else None

    def _proxy_request(
        self, node_url: str, path: str, *, method: str, body: Any = None,
        timeout_seconds: float = DEFAULT_PROXY_TIMEOUT_SECONDS,
        extra_headers: dict[str, str] | None = None,
    ) -> ProxiedResponse:
        # Transport flags stay on this request: the body-reuse origin it last
        # resolved, and whether a streamed upload consumed the request body.
        def upload_consumed() -> None:
            self._request_body_consumed = True

        return node_rpc.proxy(
            self._build_proxy_request(
                node_url, path, method=method, body=body, extra_headers=extra_headers,
            ),
            node_url, path, method=method, body=body, timeout_seconds=timeout_seconds,
            telemetry=self.telemetry, on_upload_consumed=upload_consumed,
            allow_body_keep_alive=(
                getattr(self, "_pooled_node_body_origin", None) == node_url.rstrip("/")
            ),
        )

    def _build_proxy_request(
        self, node_url: str, path: str, *, method: str, body: Any = None,
        extra_headers: dict[str, str] | None = None,
    ) -> request.Request:
        return node_rpc.build_request(
            node_url, path, method=method, body=body, forwarded_headers=self.headers,
            extra_headers=extra_headers, node_token=self.node_control_bearer_token,
            telemetry=self.telemetry,
        )

    def _stream_proxy_request(
        self,
        node_url: str,
        path: str,
        *,
        method: str,
        body: Any = None,
        timeout_seconds: float = DEFAULT_PROXY_TIMEOUT_SECONDS,
        extra_headers: dict[str, str] | None = None,
        on_success: Callable[[], None] | None = None,
    ) -> None:
        proxied = self._build_proxy_request(
            node_url,
            path,
            method=method,
            body=body,
            extra_headers=extra_headers,
        )
        try:
            response = node_rpc._open_node_request(
                proxied,
                timeout=timeout_seconds,
                authenticated=True,
            )
        except error.HTTPError as exc:
            try:
                response_body = read_bounded_proxy_body(
                    exc,
                    max_bytes=DEFAULT_MAX_PROXY_ERROR_BYTES,
                )
            except ProxyResponseTooLargeError:
                proxied_error = proxy_response_too_large(DEFAULT_MAX_PROXY_ERROR_BYTES)
            else:
                proxied_error = ProxiedResponse(exc.code, exc.headers, response_body)
            self._send_proxied_response(proxied_error)
            return
        except error.URLError as exc:
            self._send_proxied_response(node_transport_error_response(exc.reason))
            return
        except OSError as exc:
            self._send_proxied_response(node_transport_error_response(exc))
            return

        with response:
            if response.status >= 400:
                try:
                    response_body = read_bounded_proxy_body(
                        response,
                        max_bytes=DEFAULT_MAX_PROXY_ERROR_BYTES,
                    )
                except ProxyResponseTooLargeError:
                    proxied_error = proxy_response_too_large(
                        DEFAULT_MAX_PROXY_ERROR_BYTES
                    )
                else:
                    proxied_error = ProxiedResponse(
                        response.status,
                        response.headers,
                        response_body,
                    )
                self._send_proxied_response(proxied_error)
                return
            try:
                content_length = proxy_content_length(response.headers)
            except ValueError as exc:
                self._write_json(
                    {"error": f"invalid upstream node response: {exc}"},
                    status=HTTPStatus.BAD_GATEWAY,
                )
                return
            if on_success is not None:
                on_success()
            self.send_response(response.status)
            self._copy_streaming_response_headers(
                response.headers,
                content_length=content_length,
            )
            self.end_headers()
            while chunk := response.read(PROXY_STREAM_CHUNK_BYTES):
                self.wfile.write(chunk)

    def _send_proxied_response(
        self,
        response: ProxiedResponse,
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        structured_error = structured_proxy_error(response)
        if structured_error is not None:
            self._write_json(structured_error, status=response.status)
            return
        self.send_response(response.status)
        self._copy_response_headers(
            response.headers,
            len(response.body),
            extra_headers=extra_headers,
        )
        self.end_headers()
        self.wfile.write(response.body)

    def _copy_response_headers(
        self,
        headers: Any,
        content_length: int,
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        overridden = {key.lower() for key in (extra_headers or {})}
        for key, value in headers.items():
            if key.lower() in {
                "connection",
                "transfer-encoding",
                "content-length",
                *overridden,
            }:
                continue
            self.send_header(key, value)
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(content_length))

    def _copy_streaming_response_headers(
        self,
        headers: Any,
        *,
        content_length: int | None,
    ) -> None:
        for key, value in headers.items():
            if key.lower() in {"connection", "transfer-encoding", "content-length"}:
                continue
            self.send_header(key, value)
        if content_length is None:
            self.close_connection = True
        else:
            self.send_header("Content-Length", str(content_length))

    def _check_authorized(self) -> bool:
        if token_matches(self.headers, self.gateway_bearer_token, allow_ucloud_sandbox_header=True):
            return True
        if token_matches(self.headers, self.sandbox_api_token, allow_ucloud_sandbox_header=True):
            if is_sdk_api_request(self.command, urlparse(self.path).path):
                return True
            self._write_json(
                {"error": "sandbox API key is not authorized for this endpoint"},
                status=HTTPStatus.FORBIDDEN,
            )
            return False
        return self._write_unauthorized()

    def _check_heartbeat_authorized(self) -> bool:
        if token_matches(self.headers, self.heartbeat_bearer_token, allow_ucloud_sandbox_header=False):
            return True
        return self._write_unauthorized()

    def _write_unauthorized(self) -> bool:
        self._write_json(
            {"error": "unauthorized"},
            status=HTTPStatus.UNAUTHORIZED,
            headers={"WWW-Authenticate": "Bearer"},
        )
        return False


def build_server(
    host: str,
    port: int,
    control_state_file: Path,
    *,
    gateway_bearer_token: str,
    sandbox_api_token: str,
    heartbeat_bearer_token: str,
    node_control_bearer_token: str,
    deployment_id: str,
    routing_file: Path,
    image_file: Path,
    metrics_file: Path,
    heartbeat_ttl_seconds: int = 120,
    isolate_fleet_reads: bool = False,
    async_proxy_responses: bool = True,
    queue_placement: bool = False,
    placement_worker: bool = False,
    registry_url: str | None = None,
    registry_worker_url: str | None = None,
    registry_usage_file: Path | None = None,
    environment_registry: object | None = None,
    dispatch_environment_roots: bool = False,
    environment_signing_key_file: str = "",
    base_regeneration: object | None = None,
    sandbox_builds: dict[str, Any] | None = None,
    import_external_images: bool = False,
    registry_disk_monitor: RegistryDiskMonitor | None = None,
    max_concurrent_sandbox_creates: int = DEFAULT_MAX_CONCURRENT_SANDBOX_CREATES,
    create_target_concurrency_per_node: int = (
        ScalePolicy().create_target_concurrency_per_node
    ),
    max_http_request_threads: int = DEFAULT_MAX_GATEWAY_HTTP_REQUEST_THREADS,
    build_context_store_dir: Path | None = None,
    max_sandbox_resources: ResourceQuantity | None = None,
    wake_consolidation_policy: ScalePolicy | None = None,
    telemetry: Telemetry | None = None,
    process_count: int = 1,
    reuse_port: bool = False,
    create_claim_budget: int | None = None,
    pull_targets_manifest: Path | None = None,
    pull_heartbeat_interval_seconds: float = 10.0,
    gpu_jobs_signer: Any | None = None,
    gpu_jobs_reap_interval_seconds: float = 10.0,
) -> HighBacklogThreadingHTTPServer:
    """One gateway process; ``process_count`` replicas share budgets and port.

    With a placement queue, it runs ``create_claim_budget`` queued creates at
    once (default: its ``create_concurrency`` share under the scale policy).
    """
    credentials = {
        "gateway bearer token": gateway_bearer_token.strip(),
        "sandbox API token": sandbox_api_token.strip(),
        "heartbeat bearer token": heartbeat_bearer_token.strip(),
        "node control bearer token": node_control_bearer_token.strip(),
    }
    for label, credential in credentials.items():
        if not credential.strip():
            raise ValueError(f"{label} cannot be empty")
    if len(set(credentials.values())) != len(credentials):
        raise ValueError(
            "gateway, sandbox API, heartbeat, and node control tokens must be distinct"
        )
    gateway_bearer_token = credentials["gateway bearer token"]
    sandbox_api_token = credentials["sandbox API token"]
    heartbeat_bearer_token = credentials["heartbeat bearer token"]
    node_control_bearer_token = credentials["node control bearer token"]
    deployment_id = deployment_id.strip()
    if not deployment_id:
        raise ValueError("deployment id cannot be empty")
    if create_target_concurrency_per_node < 1:
        raise ValueError("create target concurrency per node must be positive")
    resolved_telemetry = telemetry or Telemetry.disabled("ucloud-sandbox-gateway")
    store = ControlStateStore(control_state_file)
    # Validate persisted worker state before creating threads or binding HTTP.
    # Otherwise /healthz can succeed while every fleet request fails decoding.
    store.load_heartbeats()
    routing_store = open_routing_store(routing_file)
    routing_store.telemetry = resolved_telemetry
    metrics_store = BufferedMetricsStore(metrics_file)
    from .build_history import BuildHistoryStore
    build_history = BuildHistoryStore(metrics_file.with_name("build-history.sqlite"))
    registry_usage_store = (
        RegistryUsageStore(registry_usage_file)
        if registry_usage_file is not None
        else None
    )
    image_manager = ImageManager(
        ImageStore(image_file),
        DockerImageRuntime(dry_run=True),
        telemetry=resolved_telemetry,
    )
    build_context_store = BuildContextBlobStore(
        build_context_store_dir or image_file.parent / f"{image_file.stem}-contexts",
        max_blob_bytes=DEFAULT_MAX_PROXY_BODY_BYTES,
        max_total_bytes=DEFAULT_MAX_BUILD_CONTEXT_STORE_BYTES,
        max_entries=DEFAULT_MAX_BUILD_CONTEXT_ENTRIES,
        max_age_seconds=DEFAULT_MAX_BUILD_CONTEXT_AGE_SECONDS,
    )

    class BoundHandler(ControlPlaneHandler):
        pass

    BoundHandler.wake_consolidation_policy = wake_consolidation_policy or ScalePolicy()
    BoundHandler.exec_routing = ExecRoutingService(
        store,
        routing_store,
        heartbeat_ttl_seconds,
        session_routes=ExecSessionRoutes(gateway_bearer_token),
    )
    # UCloud ingress owns public client connection reuse. Do not let its idle
    # upstream HTTP/1.1 pool consume gateway request threads between requests.
    # Private gateway-to-worker clients retain pooled keep-alives.
    BoundHandler.allow_http_keep_alive = False
    BoundHandler.routing_store = routing_store
    BoundHandler.placement_worker = placement_worker
    placement_queue=None
    if queue_placement:
        if not async_proxy_responses or placement_worker:
            raise ValueError('queued placement requires asynchronous public responses')
        from .shared_control.placement_queue import (
            IsolatedPlacementResponses, PlacementQueue, PlacementQueueClient)
        from .shared_control.database import postgres_transaction_observer, process_pool_share
        placement_queue=IsolatedPlacementResponses(
            PlacementQueueClient(PlacementQueue(routing_store.pool.conninfo,
                deployment_id,schema=routing_store.schema,
                max_connections=process_pool_share(16),
                observe=postgres_transaction_observer(resolved_telemetry))),
            on_loop_started=(
                (lambda loop: resolved_telemetry.observe_event_loop_lag(loop, "placement-queue-io"))
                if resolved_telemetry.enabled else None))
    BoundHandler.placement_queue=placement_queue
    BoundHandler.placement_claims=None
    BoundHandler.gateway_bearer_token = gateway_bearer_token
    BoundHandler.sandbox_api_token = sandbox_api_token
    BoundHandler.heartbeat_bearer_token = heartbeat_bearer_token
    BoundHandler.node_control_bearer_token = node_control_bearer_token
    BoundHandler.image_manager = image_manager
    BoundHandler.runtime_state = GatewayRuntimeState()
    BoundHandler.build_context_store = build_context_store
    from .prepared_images import PreparedImageCatalog, catalog_path
    BoundHandler.prepared_image_catalog = PreparedImageCatalog(catalog_path(image_file))
    BoundHandler.base_regeneration = base_regeneration
    BoundHandler.metrics_store = metrics_store
    BoundHandler.build_history = build_history
    from .fleet_reader import FleetSnapshotReader
    fleet_reader = (FleetSnapshotReader(control_state_file, routing_file, heartbeat_ttl_seconds)
                    if isolate_fleet_reads else None)
    BoundHandler.fleet_snapshot_reader = fleet_reader
    loopback = ["127.0.0.1" if host in {"", "0.0.0.0", "::"} else host, port]
    BoundHandler.loopback_origin = staticmethod(lambda: f"http://{loopback[0]}:{loopback[1]}")
    BoundHandler.image_import_submitter = (
        ImageImportSubmitter(_loopback_image_import(
            BoundHandler.build_context_store,
            gateway_bearer_token,
            lambda: f"http://{loopback[0]}:{loopback[1]}",
        ))
        if import_external_images else None
    )
    dependency_resolver = None
    if environment_registry is not None:
        from .environment_dependencies import EnvironmentDependencyResolver
        from .gateway.image_roots import ImageRootsStore, roots_path
        dependency_resolver = EnvironmentDependencyResolver(
            environment_registry, image_roots=ImageRootsStore(roots_path(image_file)))
    BoundHandler.dispatch_environment_roots = bool(dispatch_environment_roots and dependency_resolver is not None)
    BoundHandler.sandbox_builds = None
    if sandbox_builds is not None and dependency_resolver is not None:
        # Recipes on a chunk-store base build in sandboxes (docs/images.md).
        from .gateway.sandbox_builds import SandboxBuilds
        from .sandbox_build import Spool
        BoundHandler.sandbox_builds = SandboxBuilds(
            Spool(sandbox_builds["spool"]), catalog=BoundHandler.prepared_image_catalog,
            contexts=build_context_store, roots=dependency_resolver.image_roots, environments=environment_registry,
            tag_for=lambda image_id: managed_registry_build_tag(image_id, registry_worker_url or ""),
            apt_proxy=sandbox_builds.get("apt_proxy"))
    from .gateway.image_recipes import ImageRecipeStore, recipes_path
    BoundHandler.image_recipes = ImageRecipeStore(recipes_path(image_file))
    BoundHandler.image_recipe_contexts = BuildContextBlobStore(
        image_file.parent / f"{image_file.stem}-recipe-contexts", max_blob_bytes=DEFAULT_MAX_PROXY_BODY_BYTES)
    BoundHandler.toolkit_composer = None
    if dependency_resolver is not None and environment_signing_key_file:
        from .environment_config import load_signing_key
        from .gateway.toolkits import ToolkitComposer, ToolkitStore, toolkits_path
        try:
            BoundHandler.toolkit_composer = ToolkitComposer(
                environment_registry, ToolkitStore(toolkits_path(image_file)),
                load_signing_key(environment_signing_key_file))
        except (OSError, ValueError) as exc:
            # Toolkit requests are refused; the gateway serves everything else.
            import logging
            logging.getLogger(__name__).warning("toolkit layers are unavailable: %s", exc)
    BoundHandler.services = build_services(
        store=store, routing_store=routing_store, metrics_store=metrics_store,
        telemetry=resolved_telemetry, heartbeat_ttl_seconds=heartbeat_ttl_seconds,
        registry_url=registry_url, registry_worker_url=registry_worker_url,
        registry_usage_store=registry_usage_store, registry_disk_monitor=registry_disk_monitor,
        image_manager=image_manager, deployment_id=deployment_id,
        dependency_resolver=dependency_resolver,
        create_target_concurrency_per_node=int(create_target_concurrency_per_node),
        delete_on_worker=_worker_delete(node_control_bearer_token, resolved_telemetry),
        api_processes=max(1, int(process_count)),
    )
    BoundHandler.gpu_jobs_service, gpu_jobs_pg_store = _build_gpu_jobs_service(
        routing_store,
        deployment_id,
        signer=gpu_jobs_signer,
        base_url=lambda: f"http://{loopback[0]}:{loopback[1]}",
        gateway_bearer_token=gateway_bearer_token,
    )
    gpu_jobs_reaper_stop, gpu_jobs_reaper_thread = _start_gpu_jobs_reaper_thread(
        BoundHandler.gpu_jobs_service,
        interval_seconds=gpu_jobs_reap_interval_seconds,
    )
    pull_stop_event, pull_thread = _start_pull_heartbeat_thread(
        pull_targets_manifest,
        ingest_heartbeat=BoundHandler.services.heartbeats.receive,
        node_control_token=node_control_bearer_token,
        interval_seconds=pull_heartbeat_interval_seconds,
    )
    BoundHandler.max_concurrent_sandbox_creates = max(
        0,
        int(max_concurrent_sandbox_creates),
    )
    BoundHandler.max_sandbox_resources = (
        max_sandbox_resources or ScalePolicy().default_node_resources
    )
    BoundHandler.sandbox_create_limiter = (
        FairCapacity(BoundHandler.max_concurrent_sandbox_creates)
        if BoundHandler.max_concurrent_sandbox_creates > 0
        else None
    )
    # Replicas divide the host's buffered-upload memory budget.
    BoundHandler.upload_memory_limiter = FairCapacity(
        max(1, DEFAULT_MAX_PROXY_BODY_BYTES // max(1, process_count))
    )
    BoundHandler.sandbox_create_busy_sampler = GatewayBusySampler(metrics_store)
    BoundHandler.create_image_pull_tasks = CreateImagePullTasks(ENVIRONMENT_ATTACH_WAIT_SECONDS)
    BoundHandler.telemetry = resolved_telemetry
    from .gateway_response_proxy import AsyncGatewayResponses
    async_responses = (AsyncGatewayResponses(
        response_policy=async_proxy_response,
        response_limit=node_rpc.DEFAULT_MAX_PROXY_RESPONSE_BYTES,
        timeout=DEFAULT_PROXY_TIMEOUT_SECONDS,
        connect_timeout=NODE_CONNECT_TIMEOUT_SECONDS,
    ) if async_proxy_responses else None)
    BoundHandler.async_responses = async_responses
    if resolved_telemetry.enabled:
        from .node_http_async import node_http_pool
        node_http_pool.call_soon(lambda: resolved_telemetry.observe_event_loop_lag(
            asyncio.get_running_loop(), "node-http-io"))
    class GatewayHTTPServer(HighBacklogThreadingHTTPServer):
        def __init__(self, *args, **kwargs):
            self._detached_proxy_requests = {}
            super().__init__(*args, **kwargs)

        def defer_proxy_response(self, request, **kwargs):
            with self._overload_lock:
                self._detached_proxy_requests[request] = kwargs

        def shutdown_request(self, request):
            with self._overload_lock:
                deferred = self._detached_proxy_requests.pop(request, None)
                if deferred is not None:
                    self._consumed_requests.discard(request)
            if deferred is not None:
                # finish_request has closed handler reader/writer wrappers.
                # Transfer the original descriptor now: no duplicated fd and no
                # overlap between blocking parser and asynchronous socket I/O.
                try:
                    async_responses.start(request, **deferred)
                except (OSError, RuntimeError):
                    pass  # start owns/cleans the socket even on submission failure.
                return
            super().shutdown_request(request)

        def server_close(self):
            if async_responses is not None:
                async_responses.close()
            try:
                super().server_close()
            finally:
                if pull_stop_event is not None:
                    pull_stop_event.set()
                if pull_thread is not None:
                    pull_thread.join(timeout=2.0)
                if gpu_jobs_reaper_stop is not None:
                    gpu_jobs_reaper_stop.set()
                if gpu_jobs_reaper_thread is not None:
                    gpu_jobs_reaper_thread.join(timeout=2.0)
                if gpu_jobs_pg_store is not None:
                    gpu_jobs_pg_store.close()
                if BoundHandler.services.heartbeats.reaper is not None:
                    BoundHandler.services.heartbeats.reaper.close()
                if fleet_reader is not None:
                    fleet_reader.close()
                if placement_queue is not None:
                    from .node_http_async import node_http_pool
                    node_http_pool.submit(placement_queue.close()).result(timeout=10)
                metrics_store.close()

    GatewayHTTPServer.reuse_port = bool(reuse_port)
    try:
        server = GatewayHTTPServer(
            (host, port), BoundHandler, max_request_threads=max_http_request_threads,
        )
        loopback[1] = server.server_address[1]
        if placement_queue is not None:
            # Creates leave the loopback: every API process claims queued
            # creates and groups; the placement process claims wakes only.
            # Closing the queue's loop cancels the claim loop.
            from .shared_control.placement_queue import InProcessPlacementWorker, create_concurrency
            BoundHandler.placement_claims = InProcessPlacementWorker(
                PlacementQueue(routing_store.pool.conninfo, deployment_id, schema=routing_store.schema,
                               max_connections=process_pool_share(16)),
                dispatch=_command_dispatch(BoundHandler, server),
                create_concurrency=create_concurrency(BoundHandler.wake_consolidation_policy, max(1, process_count))
                if create_claim_budget is None else create_claim_budget)
            placement_queue.start(BoundHandler.placement_claims.run(asyncio.Event()))
        return server
    except BaseException:
        metrics_store.close()
        raise


def _gpu_job_lifecycle_notifier(
    action: str,
    *,
    base_url: Callable[[], str],
    gateway_bearer_token: str,
) -> Callable[[Any], None]:
    from threading import Thread

    def _notify(record: Any) -> None:
        sandbox_id = str(getattr(record, "caller_sandbox_id", "") or "").strip()
        generation = int(getattr(record, "caller_sandbox_generation", 0) or 0)
        if not sandbox_id or generation <= 0:
            return
        payload = json.dumps(
            {
                "generation": generation,
                "operation_id": f"gpu-job-{action}:{record.job_id}",
                "request_id": str(record.job_id),
                "durable_lifecycle": True,
            }
        ).encode("utf-8")
        target = f"{base_url().rstrip('/')}/v1/sandboxes/{quote(sandbox_id, safe='')}/{action}"

        def _send() -> None:
            req = request.Request(
                target,
                data=payload,
                method="POST",
                headers={
                    "Authorization": f"Bearer {gateway_bearer_token}",
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
            )
            try:
                with request.urlopen(req, timeout=30.0) as response:
                    response.read()
            except Exception:
                pass

        Thread(
            target=_send,
            name=f"gpu-job-{action}-{sandbox_id[:16]}",
            daemon=True,
        ).start()

    return _notify


def _build_gpu_jobs_service(
    routing_store: Any,
    deployment_id: str,
    *,
    signer: Any | None = None,
    base_url: Callable[[], str] | None = None,
    gateway_bearer_token: str = "",
) -> tuple[Any, Any]:
    from .gpu_jobs import GpuJobService, InMemoryGpuJobStore, PostgresGpuJobStore

    accepted_notifier = (
        _gpu_job_lifecycle_notifier(
            "park", base_url=base_url, gateway_bearer_token=gateway_bearer_token
        )
        if base_url is not None and gateway_bearer_token
        else None
    )
    result_notifier = (
        _gpu_job_lifecycle_notifier(
            "wake", base_url=base_url, gateway_bearer_token=gateway_bearer_token
        )
        if base_url is not None and gateway_bearer_token
        else None
    )
    if hasattr(routing_store, "pool") and getattr(routing_store.pool, "conninfo", None):
        pg_store = PostgresGpuJobStore(
            routing_store.pool.conninfo,
            deployment_id=deployment_id,
            schema=getattr(routing_store, "schema", "public"),
        )
        return (
            GpuJobService(
                pg_store,
                signer=signer,
                accepted_notifier=accepted_notifier,
                result_notifier=result_notifier,
            ),
            pg_store,
        )
    return (
        GpuJobService(
            InMemoryGpuJobStore(deployment_id),
            signer=signer,
            accepted_notifier=accepted_notifier,
            result_notifier=result_notifier,
        ),
        None,
    )


def _start_gpu_jobs_reaper_thread(
    service: Any,
    *,
    interval_seconds: float,
) -> tuple[Any, Any]:
    from threading import Event, Thread

    if service is None or interval_seconds <= 0:
        return None, None
    stop_event = Event()

    def _reap_loop() -> None:
        interval = max(1.0, float(interval_seconds))
        while not stop_event.wait(interval):
            try:
                service.reap_expired_leases()
            except Exception:
                pass

    thread = Thread(target=_reap_loop, name="gpu-jobs-reaper", daemon=True)
    thread.start()
    return stop_event, thread


def _start_pull_heartbeat_thread(
    manifest: Path | None,
    *,
    ingest_heartbeat: Any,
    node_control_token: str,
    interval_seconds: float,
) -> tuple[Any, Any]:
    import os
    from threading import Event, Thread
    from .pull_heartbeats import PullHeartbeatPoller

    resolved = manifest
    if resolved is None and os.environ.get("UCLOUD_PULL_TARGETS_MANIFEST"):
        resolved = Path(os.environ["UCLOUD_PULL_TARGETS_MANIFEST"])
    if resolved is None:
        return None, None
    stop_event = Event()
    poller = PullHeartbeatPoller(
        ingest_heartbeat=ingest_heartbeat,
        node_control_token=node_control_token,
    )

    def _pull_loop() -> None:
        interval = max(1.0, float(interval_seconds))
        while not stop_event.is_set():
            try:
                poller.sync_from_manifest(resolved)
                poller.poll_once()
            except Exception:
                pass
            stop_event.wait(interval)

    thread = Thread(target=_pull_loop, name="pull-heartbeats", daemon=True)
    thread.start()
    return stop_event, thread


def _command_dispatch(handler_class, server):
    """Run a claimed placement command on this process's own handler.

    It is the placement process's handler: it enters the command fence and
    never queues again. Only the socket differs: the request is read from
    memory and the answer is parsed from memory.
    """
    from http.client import HTTPResponse
    from io import BytesIO
    from types import SimpleNamespace
    from .shared_control.placement_queue import CLAIM_HEADER, COMMAND_HEADER

    class CommandHandler(handler_class):
        placement_worker = True
        placement_queue = None
        async_responses = None

        def setup(self) -> None:
            self.rfile, self.wfile = self.request

        def finish(self) -> None:
            pass

    def dispatch(command: dict[str, Any]) -> tuple[int, dict[str, str], bytes]:
        body = bytes(command["body"])
        headers = {
            **command["headers"], "Host": "placement",
            "Authorization": "Bearer " + handler_class.gateway_bearer_token,
            COMMAND_HEADER: str(command["command_id"]), CLAIM_HEADER: str(command["claim_token"]),
            "Content-Type": "application/json", "Content-Length": str(len(body)),
        }
        head = f"POST {command['path']} HTTP/1.1\r\n" + "".join(
            f"{key}: {value}\r\n" for key, value in headers.items()) + "\r\n"
        written = BytesIO()
        try:
            CommandHandler((BytesIO(head.encode("latin-1") + body), written), ("127.0.0.1", 0), server)
            response = HTTPResponse(SimpleNamespace(  # type: ignore[arg-type]
                makefile=lambda _mode: BytesIO(written.getvalue())))
            response.begin()
            return response.status, dict(response.getheaders()), response.read()
        except Exception as exc:
            # As a loopback handler's crash dropped its connection: the queue
            # retries the command until its deadline.
            raise ConnectionError("placement command failed in process") from exc

    return dispatch


def _loopback_image_import(build_context_store, gateway_bearer_token, base_url):
    """Submit an image import as an ordinary managed build through this gateway."""

    def submit(import_id: str, image: str) -> None:
        archive = import_build_context(image)
        digest = "sha256:" + hashlib.sha256(archive).hexdigest()
        from io import BytesIO
        build_context_store.put_with_status(digest, BytesIO(archive), content_length=len(archive))
        payload = {
            "id": import_id,
            "context_path": ".",
            "dockerfile": "Dockerfile",
            "context_archive_digest": digest,
            "context_archive_format": "tar.gz",
            "context_archive_size": len(archive),
            "labels": {"org.ucloud.import-source": image[:512]},
        }
        submission = request.Request(
            base_url() + "/v1/images/build",
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={
                "Authorization": f"Bearer {gateway_bearer_token}",
                "Content-Type": "application/json",
            },
        )
        try:
            with request.urlopen(submission, timeout=300) as response:
                response.read()
        except error.HTTPError as exc:
            body = exc.read()[:500]
            exc.close()
            # No builder yet: the build is queued and the autoscaler boots one;
            # the next create retry resubmits.
            if exc.code != HTTPStatus.SERVICE_UNAVAILABLE:
                raise RuntimeError(f"import build rejected ({exc.code}): {body!r}") from exc

    return submit


def _sandbox_list_bytes(store, routing_store, heartbeat_ttl_seconds, *, renderer=None,
                        status_only=False, sandbox_ids=()) -> bytes:
    from .fleet_reader import FleetResponseRenderer

    # Rendering only reads heartbeat data; retain inventory for absence checks
    # without copying every sandbox descriptor on each fleet-list request.
    heartbeats = store.load_heartbeats(shared=True)
    heartbeats_by_node_id = {
        heartbeat.node_id: heartbeat for heartbeat in heartbeats.values()
    }
    rows = (routing_store.sandbox_status_rows_readonly(sandbox_ids) if status_only else
            routing_store.sandbox_route_rows_readonly())
    return (renderer or FleetResponseRenderer(status_only=status_only)).render(
        rows,
        heartbeats_by_node_id, heartbeat_ttl_seconds,
    )


def _sandbox_record_is_ready(
    record: dict[str, Any],
) -> bool:
    """Return true only for externally usable lifecycle states."""

    return sandbox_route_state_from_observation(record.get("state")) is not None










def _enrich_sandbox_record(
    record: dict[str, Any],
    heartbeat: NodeHeartbeat,
) -> dict[str, Any]:
    enriched = dict(record)
    enriched["node"] = node_metadata(heartbeat)
    return enriched


def _route_only_sandbox_record(
    route: SandboxRoute,
    heartbeat: NodeHeartbeat | None,
    *,
    heartbeat_ttl_seconds: int = 120,
) -> dict[str, Any]:
    spec = dict(route.spec)
    if spec.get("id") != route.sandbox_id:
        raise ValueError("sandbox route spec does not match its id")
    image = str(spec.get("image") or "")
    labels = spec.get("labels")
    labels = dict(labels) if isinstance(labels, dict) else {}
    node_fresh = heartbeat is not None and heartbeat.is_fresh(
        utc_now(), heartbeat_ttl_seconds
    )
    cached_state = route.state or "unknown"
    route_absent = _heartbeat_proves_route_absent(
        heartbeat,
        sandbox_id=route.sandbox_id,
        route_created_at=route.created_at,
        route_updated_at=route.updated_at,
        heartbeat_ttl_seconds=heartbeat_ttl_seconds,
    )
    visible_state = (
        "parked"
        if route.worker_state == "detached" and is_portable_parked_route(route)
        else cached_state
        if cached_state == "creating" or (node_fresh and not route_absent)
        else "unknown"
    )
    record: dict[str, Any] = {
        "id": route.sandbox_id,
        "state": visible_state,
        "cached_state": cached_state,
        "cached": True,
        "route_only": visible_state != "running",
        "spec": spec,
        "resources": route.resources.to_dict(),
        "labels": {str(key): str(value) for key, value in labels.items()},
        "node": {
            "node_id": route.node_id,
            "job_id": route.job_id,
            "node_url": route.node_url,
            "fresh": node_fresh,
            "attached": route.worker_state == "attached",
        },
        "created_at": route.created_at,
        "updated_at": route.updated_at,
    }
    if image:
        record["image"] = image
    if heartbeat is not None:
        node = node_metadata(heartbeat)
        node["fresh"] = node_fresh
        node["attached"] = route.worker_state == "attached"
        record["node"] = node
    return record



def _worker_delete(node_token: str, telemetry: Telemetry):
    """The fenced worker DELETE a gateway issues on its own, outside a request."""

    def delete(node_url: str, sandbox_id: str, generation: int, operation_id: str):
        path = f"/v1/sandboxes/{quote(sandbox_id, safe='')}"
        response = node_rpc.proxy(
            node_rpc.build_request(
                node_url, path, method="DELETE", body=None, forwarded_headers={},
                extra_headers={SANDBOX_GENERATION_HEADER: str(generation),
                               SANDBOX_OPERATION_ID_HEADER: operation_id},
                node_token=node_token, telemetry=telemetry,
            ),
            node_url, path, method="DELETE", body=None,
            timeout_seconds=REBOOT_REAP_TIMEOUT_SECONDS, telemetry=telemetry,
            allow_body_keep_alive=False, on_upload_consumed=lambda: None,
        )
        return response.status, response.json()

    return delete



