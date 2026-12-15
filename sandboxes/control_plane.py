from __future__ import annotations

import asyncio
from concurrent.futures import Future, TimeoutError as FutureTimeoutError
import hashlib
from http import HTTPStatus
import json
from pathlib import Path
from threading import RLock, Thread
from typing import Any, Callable
from urllib.parse import quote

from .admission import FairCapacity
from .build_context_store import BuildContextBlobStore
from .control_state import ControlStateStore
from .exec_routing import ExecRoutingService
from .exec_session_routes import ExecSessionRoutes
from .gateway import node_rpc
from .gateway.asgi import (
    UvicornGatewayServer,
    dispatch_placement_command,
    run_sandbox_proxy_sync,
)
from .gateway.create import SandboxShapeUnschedulableError  # noqa: F401
from .gateway.fleet import (
    route_only_sandbox_record as _route_only_sandbox_record,  # noqa: F401
    sandbox_list_bytes as _sandbox_list_bytes,  # noqa: F401
)
from .gateway.heartbeats import REBOOT_REAP_TIMEOUT_SECONDS
from .gateway.image_resolution import GatewayImageStore
from .gateway.node_rpc import ProxiedResponse
from .gateway.services import build_services
from .gateway.state import GatewayRuntimeState, GatewayState
from .http_contract import SANDBOX_GENERATION_HEADER, SANDBOX_OPERATION_ID_HEADER
from .image_import import ImageImportSubmitter, import_build_context
from .managed_registry import RegistryUsageStore
from .metrics import GatewayBusySampler, MetricsStore
from .models import ResourceQuantity, ScalePolicy, utc_now  # noqa: F401
from .registry_disk import RegistryDiskMonitor
from .routing import open_routing_store
from .telemetry import Telemetry
from .worker_receipts import route_with_sandbox_record  # noqa: F401


DEFAULT_MAX_CONCURRENT_SANDBOX_CREATES = 0
DEFAULT_MAX_GATEWAY_HTTP_REQUEST_THREADS = 2048
# A create's "pull" is the image's attach on an immutable-environment worker
# (resolve and mount its components): seconds, not an OCI pull's minutes. A
# create waits for it, up to the admission wait, instead of polling the
# durable queue every 2 s (a warm 512 burst deferred ~100 creates/10 s so).
ENVIRONMENT_ATTACH_WAIT_SECONDS = 30.0
DEFAULT_MAX_PROXY_BODY_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_BUILD_CONTEXT_STORE_BYTES = 2 * 1024 * 1024 * 1024
# Contexts are usually tiny (a Dockerfile); a harness with hundreds of task
# images must not evict the one it was just told exists. Bytes still bound it.
DEFAULT_MAX_BUILD_CONTEXT_ENTRIES = 8192
DEFAULT_MAX_BUILD_CONTEXT_AGE_SECONDS = 24 * 60 * 60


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


def build_server(
    host: str,
    port: int,
    *,
    gateway_bearer_token: str,
    sandbox_api_token: str,
    heartbeat_bearer_token: str,
    node_control_bearer_token: str,
    deployment_id: str,
    routing_file: Path,
    image_file: Path,
    heartbeat_ttl_seconds: int = 120,
    isolate_fleet_reads: bool = False,
    queue_placement: bool = False,
    placement_worker: bool = False,
    registry_url: str | None = None,
    registry_worker_url: str | None = None,
    registry_usage_file: Path | None = None,
    environment_registry: object | None = None,
    dispatch_environment_roots: bool = False,
    environment_signing_key_file: str = "",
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
) -> UvicornGatewayServer:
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
    routing_store = open_routing_store(routing_file)
    routing_store.telemetry = resolved_telemetry
    store = ControlStateStore(routing_store)
    # Validate persisted worker state before creating threads or binding HTTP.
    # Otherwise /healthz can succeed while every fleet request fails decoding.
    store.load_heartbeats()
    metrics_store = MetricsStore(routing_store)
    registry_usage_store = (
        RegistryUsageStore(routing_store)
        if registry_usage_file is not None
        else None
    )
    image_manager = GatewayImageStore(routing_store)
    build_context_store = BuildContextBlobStore(
        build_context_store_dir or image_file.parent / f"{image_file.stem}-contexts",
        max_blob_bytes=DEFAULT_MAX_PROXY_BODY_BYTES,
        max_total_bytes=DEFAULT_MAX_BUILD_CONTEXT_STORE_BYTES,
        max_entries=DEFAULT_MAX_BUILD_CONTEXT_ENTRIES,
        max_age_seconds=DEFAULT_MAX_BUILD_CONTEXT_AGE_SECONDS,
    )
    resolved_wake_policy = wake_consolidation_policy or ScalePolicy()
    exec_routing = ExecRoutingService(
        store,
        routing_store,
        heartbeat_ttl_seconds,
        session_routes=ExecSessionRoutes(gateway_bearer_token),
    )
    placement_queue = None
    if queue_placement:
        if placement_worker:
            raise ValueError("placement_worker cannot also enqueue placements")
        from .shared_control.database import postgres_transaction_observer, process_pool_share
        from .shared_control.placement_queue import (
            IsolatedPlacementResponses,
            PlacementQueue,
            PlacementQueueClient,
        )
        placement_queue = IsolatedPlacementResponses(
            PlacementQueueClient(
                PlacementQueue(
                    routing_store.pool.conninfo,
                    deployment_id,
                    schema=routing_store.schema,
                    max_connections=process_pool_share(16),
                    observe=postgres_transaction_observer(resolved_telemetry),
                )
            ),
            on_loop_started=(
                (lambda loop: resolved_telemetry.observe_event_loop_lag(loop, "placement-queue-io"))
                if resolved_telemetry.enabled
                else None
            ),
        )
    from .fleet_reader import FleetSnapshotReader
    fleet_reader = (
        FleetSnapshotReader(routing_file, heartbeat_ttl_seconds)
        if isolate_fleet_reads
        else None
    )
    server_holder: list[Any] = [None]
    state_holder: list[Any] = [None]
    image_import_submitter = (
        ImageImportSubmitter(_in_process_image_import(build_context_store, lambda: state_holder[0]))
        if import_external_images
        else None
    )
    dependency_resolver = None
    if environment_registry is not None:
        from .environment_dependencies import EnvironmentDependencyResolver
        from .gateway.image_roots import ImageRootsStore
        dependency_resolver = EnvironmentDependencyResolver(
            environment_registry, image_roots=ImageRootsStore(routing_store),
        )
    from .gateway.image_recipes import ImageRecipeStore
    image_recipes = ImageRecipeStore(routing_store)
    image_recipe_contexts = BuildContextBlobStore(
        image_file.parent / f"{image_file.stem}-recipe-contexts",
        max_blob_bytes=DEFAULT_MAX_PROXY_BODY_BYTES,
    )
    toolkit_composer = None
    if dependency_resolver is not None and environment_signing_key_file:
        from .environment_config import load_signing_key
        from .gateway.toolkits import ToolkitComposer, ToolkitStore
        try:
            toolkit_composer = ToolkitComposer(
                environment_registry,
                ToolkitStore(routing_store),
                load_signing_key(environment_signing_key_file),
            )
        except (OSError, ValueError) as exc:
            # Toolkit requests are refused; the gateway serves everything else.
            import logging
            logging.getLogger(__name__).warning("toolkit layers are unavailable: %s", exc)
    services = build_services(
        store=store,
        routing_store=routing_store,
        metrics_store=metrics_store,
        telemetry=resolved_telemetry,
        heartbeat_ttl_seconds=heartbeat_ttl_seconds,
        registry_url=registry_url,
        registry_worker_url=registry_worker_url,
        registry_usage_store=registry_usage_store,
        registry_disk_monitor=registry_disk_monitor,
        image_manager=image_manager,
        deployment_id=deployment_id,
        dependency_resolver=dependency_resolver,
        create_target_concurrency_per_node=int(create_target_concurrency_per_node),
        delete_on_worker=_worker_delete(node_control_bearer_token, resolved_telemetry),
        api_processes=max(1, int(process_count)),
    )
    gpu_jobs_service, gpu_jobs_pg_store = _build_gpu_jobs_service(
        routing_store,
        deployment_id,
        signer=gpu_jobs_signer,
        get_state=lambda: state_holder[0],
        get_server=lambda: server_holder[0],
    )
    gpu_jobs_reaper_stop, gpu_jobs_reaper_thread = _start_gpu_jobs_reaper_thread(
        gpu_jobs_service,
        interval_seconds=gpu_jobs_reap_interval_seconds,
    )
    pull_stop_event, pull_thread = _start_pull_heartbeat_thread(
        pull_targets_manifest,
        ingest_heartbeat=services.heartbeats.receive,
        node_control_token=node_control_bearer_token,
        interval_seconds=pull_heartbeat_interval_seconds,
    )
    resolved_max_creates = max(0, int(max_concurrent_sandbox_creates))
    # UCloud ingress owns public client connection reuse. Do not let its idle
    # upstream HTTP/1.1 pool consume gateway request threads between requests.
    # Private gateway-to-worker clients retain pooled keep-alives.
    state = GatewayState(
        routing_store=routing_store,
        services=services,
        exec_routing=exec_routing,
        image_manager=image_manager,
        build_context_store=build_context_store,
        metrics_store=metrics_store,
        runtime_state=GatewayRuntimeState(),
        telemetry=resolved_telemetry,
        gateway_bearer_token=gateway_bearer_token,
        sandbox_api_token=sandbox_api_token,
        heartbeat_bearer_token=heartbeat_bearer_token,
        node_control_bearer_token=node_control_bearer_token,
        wake_consolidation_policy=resolved_wake_policy,
        max_concurrent_sandbox_creates=resolved_max_creates,
        max_sandbox_resources=max_sandbox_resources or ScalePolicy().default_node_resources,
        sandbox_create_limiter=(
            FairCapacity(resolved_max_creates) if resolved_max_creates > 0 else None
        ),
        # Replicas divide the host's buffered-upload memory budget.
        upload_memory_limiter=FairCapacity(
            max(1, DEFAULT_MAX_PROXY_BODY_BYTES // max(1, process_count))
        ),
        sandbox_create_busy_sampler=GatewayBusySampler(metrics_store),
        create_image_pull_tasks=CreateImagePullTasks(ENVIRONMENT_ATTACH_WAIT_SECONDS),
        fleet_snapshot_reader=fleet_reader,
        image_import_submitter=image_import_submitter,
        dispatch_environment_roots=bool(dispatch_environment_roots and dependency_resolver is not None),
        image_recipes=image_recipes,
        image_recipe_contexts=image_recipe_contexts,
        toolkit_composer=toolkit_composer,
        gpu_jobs_service=gpu_jobs_service,
        placement_worker=placement_worker,
        placement_queue=placement_queue,
        placement_claims=None,
        allow_http_keep_alive=False,
    )
    state_holder[0] = state

    def _cleanup_resources() -> None:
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
        if services.heartbeats.reaper is not None:
            services.heartbeats.reaper.close()
        if fleet_reader is not None:
            fleet_reader.close()
        if placement_queue is not None:
            asyncio.run(placement_queue.close())
        metrics_store.close()

    try:
        server = UvicornGatewayServer(
            host,
            port,
            state,
            reuse_port=bool(reuse_port),
            max_request_threads=max_http_request_threads,
            on_close=_cleanup_resources,
        )
        server_holder[0] = server
        if placement_queue is not None:
            from .shared_control.placement_queue import InProcessPlacementWorker, create_concurrency
            claims = InProcessPlacementWorker(
                PlacementQueue(
                    routing_store.pool.conninfo,
                    deployment_id,
                    schema=routing_store.schema,
                    max_connections=process_pool_share(16),
                ),
                dispatch=lambda command: dispatch_placement_command(state, server, command),
                create_concurrency=(
                    create_concurrency(state.wake_consolidation_policy, max(1, process_count))
                    if create_claim_budget is None
                    else create_claim_budget
                ),
            )
            state.placement_claims = claims
            placement_queue.start(claims.run(asyncio.Event()))
        return server
    except BaseException:
        _cleanup_resources()
        raise


def _start_periodic_thread(
    name: str,
    interval_seconds: float,
    tick: Callable[[], None],
    *,
    immediate: bool = False,
) -> tuple[Any, Any]:
    from threading import Event

    stop_event = Event()
    interval = max(1.0, float(interval_seconds))

    def _loop() -> None:
        while not stop_event.is_set():
            if not immediate and stop_event.wait(interval):
                break
            try:
                tick()
            except Exception:
                pass
            if immediate and stop_event.wait(interval):
                break

    thread = Thread(target=_loop, name=name, daemon=True)
    thread.start()
    return stop_event, thread


def _gpu_job_lifecycle_notifier(
    action: str,
    *,
    get_state: Callable[[], Any],
    get_server: Callable[[], Any],
) -> Callable[[Any], None]:
    def _notify(record: Any) -> None:
        sandbox_id = str(getattr(record, "caller_sandbox_id", "") or "").strip()
        generation = int(getattr(record, "caller_sandbox_generation", 0) or 0)
        if not sandbox_id or generation <= 0:
            return
        payload = json.dumps({
            "generation": generation,
            "operation_id": f"gpu-job-{action}:{record.job_id}",
            "request_id": str(record.job_id),
            "durable_lifecycle": True,
        }).encode("utf-8")
        path = f"/v1/sandboxes/{quote(sandbox_id, safe='')}/{action}"

        def _send() -> None:
            state, server = get_state(), get_server()
            if state is None or server is None:
                return
            try:
                run_sandbox_proxy_sync(
                    state,
                    server,
                    method="POST",
                    path=path,
                    sandbox_id=sandbox_id,
                    body=payload,
                )
            except Exception:
                pass

        Thread(target=_send, name=f"gpu-job-{action}-{sandbox_id[:16]}", daemon=True).start()

    return _notify


def _build_gpu_jobs_service(
    routing_store: Any,
    deployment_id: str,
    *,
    signer: Any | None = None,
    get_state: Callable[[], Any] | None = None,
    get_server: Callable[[], Any] | None = None,
) -> tuple[Any, Any]:
    from .gpu_jobs import GpuJobService, PostgresGpuJobStore

    def notifier(action: str):
        if get_state is None or get_server is None:
            return None
        return _gpu_job_lifecycle_notifier(
            action, get_state=get_state, get_server=get_server,
        )

    pg_store = PostgresGpuJobStore(
        routing_store.pool.conninfo,
        deployment_id=deployment_id,
        schema=getattr(routing_store, "schema", "public"),
    )
    return (
        GpuJobService(
            pg_store,
            signer=signer,
            accepted_notifier=notifier("park"),
            result_notifier=notifier("wake"),
        ),
        pg_store,
    )


def _start_gpu_jobs_reaper_thread(service: Any, *, interval_seconds: float) -> tuple[Any, Any]:
    if service is None or interval_seconds <= 0:
        return None, None
    return _start_periodic_thread("gpu-jobs-reaper", interval_seconds, service.reap_expired_leases)


def _start_pull_heartbeat_thread(
    manifest: Path | None,
    *,
    ingest_heartbeat: Any,
    node_control_token: str,
    interval_seconds: float,
) -> tuple[Any, Any]:
    import os
    from .pull_heartbeats import PullHeartbeatPoller

    resolved = manifest or (
        Path(os.environ["UCLOUD_PULL_TARGETS_MANIFEST"])
        if os.environ.get("UCLOUD_PULL_TARGETS_MANIFEST")
        else None
    )
    if resolved is None:
        return None, None
    poller = PullHeartbeatPoller(
        ingest_heartbeat=ingest_heartbeat,
        node_control_token=node_control_token,
    )
    return _start_periodic_thread(
        "pull-heartbeats",
        interval_seconds,
        lambda: (poller.sync_from_manifest(resolved), poller.poll_once()),
        immediate=True,
    )


def _in_process_image_import(build_context_store, get_state):
    """Submit an image import as an ordinary managed build in-process."""

    def submit(import_id: str, image: str) -> None:
        from io import BytesIO

        archive = import_build_context(image)
        digest = "sha256:" + hashlib.sha256(archive).hexdigest()
        build_context_store.put_with_status(digest, BytesIO(archive), content_length=len(archive))
        state = get_state()
        result = state.services.builds.dispatch_build(
            state,
            {
                "id": import_id,
                "context_path": ".",
                "dockerfile": "Dockerfile",
                "context_archive_digest": digest,
                "context_archive_format": "tar.gz",
                "context_archive_size": len(archive),
                "labels": {"org.ucloud.import-source": image[:512]},
            },
            if_absent=True,
            direct_rafs=True,
        )
        body = result.response.body if result.response is not None else json.dumps(result.payload or {}).encode("utf-8")
        # No builder yet: the build is queued and the autoscaler boots one;
        # the next create retry resubmits.
        if int(result.status) >= 400 and int(result.status) != HTTPStatus.SERVICE_UNAVAILABLE:
            raise RuntimeError(f"import build rejected ({int(result.status)}): {body[:500]!r}")

    return submit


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
