"""Sandbox request routing, lifecycle proxying, and wake placement."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial
import hashlib
from http import HTTPStatus
import json
import math
from pathlib import Path
from threading import RLock, Thread
from typing import Any, Callable
from urllib.parse import quote
from uuid import uuid4

from ..exec_session_routes import EXEC_SESSION_PREFIX_HEADER
from ..http_contract import (
    SANDBOX_GENERATION_HEADER,
    SANDBOX_OPERATION_ID_HEADER,
    UPLOAD_ACTIONS,
    SandboxHttpRoute,
    match_sandbox_http_route,
)
from ..http_server import (
    DEFAULT_MAX_JSON_BODY_BYTES,
    RequestBodyStream,
    TRANSFER_CHUNK_BYTES,
    request_content_length,
)
from ..lifecycle_commit import (
    InvalidLifecycleReceipt,
    LifecycleCommitter,
    LifecycleRouteChanged,
    SnapshotReferences,
)
from ..models import (
    NodeHeartbeat,
    sandbox_route_state_from_observation,
    utc_now,
)
from ..placement_accounting import node_available_resources, node_has_storage_device_capacity
from ..routing import (
    ProgramRequestState,
    RoutingUnavailable,
    SandboxRoute,
    SandboxRouteConflictError,
)
from ..sandbox import SandboxSpec
from ..wake_admission import WakeAdmission
from ..wake_placement import WakePlaced, WakePlacement, WakePlacementPorts, WakeUnavailable
from ..worker_receipts import (
    record_generation,
    matching_sandbox_route,
)
from .state import (
    GatewayError, GatewayResponse, GatewayState, PlacementWait,
    create_in_progress_error, missing_sandbox_route_error, route_worker_unreachable_error, wake_unavailable_error,
)
from .fleet import FleetView
from .heartbeats import HeartbeatIngest, PULL_TIMEOUT_SECONDS
from .job_reads import (
    cache_parked_job,
    cached_job_logs_response,
    cached_job_status_response,
    job_read_timeout_seconds,
    job_read_wait_ms,
    project_job_response,
)
from .migration_service import SandboxMigrations
from .node_rpc import (
    DEFAULT_PROXY_TIMEOUT_SECONDS, ProxiedResponse, node_request_headers, node_transport_error_response,
)
from .placement import Placement, node_can_fit_available
from .registry_refs import RegistryReferences


DEFAULT_MAX_PROXY_BODY_BYTES = 256 * 1024 * 1024
SANDBOX_TRANSPORT_RESET_HEADER = "X-UCloud-Sandbox-Transport-Reset"
SANDBOX_TRANSPORT_EPOCH_HEADER = "X-UCloud-Sandbox-Transport-Epoch"
GATEWAY_FRONT_DOOR_HEADER = "X-UCloud-Gateway-Front-Door"
GATEWAY_ROUTE_HINT_HEADER = "X-UCloud-Gateway-Route"


def gateway_route_hint_headers(ex: Any, route: SandboxRoute | None) -> dict[str, str] | None:
    """Emit an internal live-route hint only when fronted by ucloud-gatewayd."""
    headers = ex if hasattr(ex, "get") else getattr(ex, "headers", None)
    if route is None or headers is None or headers.get(GATEWAY_FRONT_DOOR_HEADER) != "1":
        return None
    if (
        not route.delete_operation_id
        and route.worker_state == "attached"
        and (route.state or "").lower() == "running"
        and route.node_id
        and route.job_id
        and route.node_url
        and route.generation > 0
    ):
        return {
            GATEWAY_ROUTE_HINT_HEADER: (
                f"{route.sandbox_id}|{route.node_id}|{route.job_id}|"
                f"{route.generation}|{route.node_url}"
            )
        }
    return None


# ---------------------------------------------------------------------------
# Functional core (pure functions, no I/O or clocks)
# ---------------------------------------------------------------------------


def is_warm_wake_route(
    route: SandboxRoute | None,
    generation: int | None = None,
) -> bool:
    """A resident owner needs no placement; its worker fences the wake itself."""
    return bool(
        route is not None
        and not route.delete_operation_id
        and route.worker_state == "attached"
        and (route.state or "").lower() in {"running", "waking"}
        and (generation is None or route.generation == generation)
    )


def sandbox_supports_managed_lifecycle(spec: dict[str, Any]) -> bool:
    """Return whether request-bound relay park/wake is valid for this spec."""
    try:
        parsed = SandboxSpec.from_dict(spec)
    except (TypeError, ValueError):
        return False
    return parsed.parkable and parsed.managed_process


def sandbox_transport_epoch(route: SandboxRoute) -> str:
    """Hash this sandbox incarnation and monotonic route_epoch for transport fencing."""
    return hashlib.sha256(
        "\0".join(
            (
                route.sandbox_id,
                str(route.generation),
                route.create_operation_id,
                str(route.route_epoch),
            )
        ).encode("utf-8")
    ).hexdigest()


def sandbox_record_is_ready(record: dict[str, Any]) -> bool:
    """Return true only for externally usable lifecycle states."""
    return sandbox_route_state_from_observation(record.get("state")) is not None


def lifecycle_node_payload(
    generation: int,
    action: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """The worker's body for a parsed park or wake request on this route generation."""
    node_payload: dict[str, Any] = {"operation_id": str(payload["operation_id"]).strip()}
    if payload.get("durable_lifecycle"):
        node_payload["relay_request_id"] = payload["request_id"]
        node_payload["generation"] = generation
    if action == "wake":
        node_payload["generation"] = generation
    elif "background" in payload:
        if not isinstance(payload["background"], bool):
            raise ValueError("park background must be a boolean")
        node_payload["background"] = payload["background"]
    return node_payload


def lifecycle_proxy_error(response: ProxiedResponse) -> str:
    detail = str(response.json().get("error") or "").strip()
    if not detail:
        detail = response.body[:500].decode("utf-8", errors="replace").strip()
    prefix = f"HTTP {int(response.status)}"
    return f"{prefix}: {detail}" if detail else prefix


def classify_buffered_bulk_request(
    method: str,
    weight: int,
    action: SandboxHttpRoute | None,
) -> bool:
    """Return whether a sandbox request body must wait for bulk upload admission."""
    return (
        method in {"POST", "PUT", "PATCH"}
        and (weight > 64 * 1024 or (action is not None and action.action == "files"))
        and not (method == "PUT" and action is not None and action.action in UPLOAD_ACTIONS)
    )


def validate_lifecycle_payload(
    route: SandboxRoute,
    action: str,
    body: bytes | None,
) -> tuple[dict[str, Any] | None, tuple[int, dict[str, Any]] | None]:
    """Pure parser and validator for explicit park/wake payloads.

    Returns ``(payload, None)`` on success or ``(None, (http_status, body))``
    when the request is malformed or does not match the current route.
    """
    try:
        payload = json.loads((body or b"{}").decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("sandbox lifecycle payload must be an object")
        request_id = str(payload.get("request_id") or "").strip()
        rollout_id = str(payload.get("rollout_id") or "").strip()
        if "durable_lifecycle" in payload and (
            payload["durable_lifecycle"] is not True or not request_id
        ):
            raise ValueError("durable lifecycle requires a request binding")
        if bool(request_id) != bool(rollout_id):
            raise ValueError("program lifecycle requires both request_id and rollout_id")
        generation = payload.get("generation")
        operation_id = str(payload.get("operation_id") or "").strip()
        if not operation_id:
            raise ValueError("sandbox lifecycle operation_id is required")
        if action == "wake" and generation is None:
            raise ValueError("wake generation is required")
        if generation is not None and int(generation) != route.generation:
            return None, (HTTPStatus.CONFLICT, {
                "error": f"{action} generation does not own the current sandbox route", "retryable": False,
            })
    except (TypeError, ValueError, OverflowError) as exc:
        return None, (HTTPStatus.BAD_REQUEST, {"error": str(exc)})
    if request_id and not sandbox_supports_managed_lifecycle(route.spec):
        return None, (HTTPStatus.CONFLICT, {
            "error": f"request-bound {action} requires a parkable managed_process sandbox", "retryable": False,
        })
    return payload, None


def build_program_request_transition_args(
    route: SandboxRoute,
    lifecycle_payload: dict[str, Any],
    *,
    state: str,
    now_iso: str,
    warm_observation: tuple[str, str, int, str] | None = None,
    parked_at: str | None = None,
    response_ready: bool = False,
    last_error: str = "",
    clear_error: bool = False,
) -> dict[str, Any] | None:
    """Build keyword arguments for ``upsert_program_request_transition_with_change``."""
    request_id = str(lifecycle_payload.get("request_id") or "").strip()
    rollout_id = str(lifecycle_payload.get("rollout_id") or "").strip()
    if not request_id or not rollout_id:
        return None
    warm_started_at = (
        warm_observation[3]
        if warm_observation is not None
        and warm_observation[:3] == (request_id, route.sandbox_id, route.generation)
        and state in {"waking", "acting"}
        else None
    )
    accepted_at = ""
    try:
        raw_created_at = float(lifecycle_payload.get("request_created_at"))
        if math.isfinite(raw_created_at) and raw_created_at >= 0:
            accepted_at = datetime.fromtimestamp(
                raw_created_at,
                tz=timezone.utc,
            ).isoformat()
    except (TypeError, ValueError, OverflowError, OSError):
        pass
    return dict(
        request_id=request_id,
        rollout_id=rollout_id,
        state=state,
        accepted_at=accepted_at or None,
        parked_at=parked_at,
        response_ready_at=warm_started_at or (now_iso if response_ready else None),
        **({"wake_started_at": warm_started_at} if warm_started_at else {}),
        last_error=last_error,
        clear_error=clear_error,
    )


def build_wake_unavailable_response(
    outcome: WakeUnavailable,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Build JSON payload and retry headers for a ``WakeUnavailable`` outcome."""
    payload: dict[str, Any] = {
        "error": outcome.message,
        "retryable": True,
        **outcome.details,
    }
    if outcome.error_code:
        payload["error_code"] = outcome.error_code
    if outcome.pending_resources is not None:
        payload["pending_resources"] = outcome.pending_resources.to_dict()
    if outcome.migration is not None:
        payload["migration"] = outcome.migration.to_dict()
    headers = {
        "Retry-After": str(outcome.retry_after),
        "X-UCloud-Sandbox-Retryable": "true",
    }
    return payload, headers


# ---------------------------------------------------------------------------
# Local wake batcher (coalesces concurrent local wake admissions per owner)
# ---------------------------------------------------------------------------


class LocalWakeBatcher:
    """Coalesce waiting local admissions without a timer or a concurrency cap."""

    def __init__(self) -> None:
        self.lock = RLock()
        self.pending: list[tuple[Any, SandboxRoute, Future]] = []
        self.running = False

    def reserve(self, handler: Any, route: SandboxRoute):
        future: Future = Future()
        with self.lock:
            self.pending.append((handler, route, future))
            if not self.running:
                self.running = True
                Thread(
                    target=self._drain,
                    name="local-wake-admission",
                    daemon=True,
                ).start()
        observation = (
            handler.telemetry.span("gateway.wake.await_admission")
            if getattr(handler, "telemetry", None) is not None
            else nullcontext()
        )
        with observation:
            return future.result()

    def _drain(self) -> None:
        while True:
            with self.lock:
                if not self.pending:
                    self.running = False
                    return
                leader = self.pending[0][0]
            batch: list[tuple[Any, SandboxRoute, Future]] = []
            try:
                with self.lock:
                    batch, self.pending = self.pending, []
                results = leader.services.placement.atomic(
                    lambda: leader.services.sandbox_proxy.reserve_local_wake_batch(leader, batch),
                    worker_id=batch[0][1].job_id,
                )
                for (_, _, future), result in zip(batch, results, strict=True):
                    future.set_result(result)
            except BaseException as exc:
                if not batch:
                    with self.lock:
                        batch, self.pending = self.pending, []
                for _, _, future in batch:
                    if not future.done():
                        future.set_exception(exc)


class LocalWakeBatcherPool:
    def __init__(self) -> None:
        self._lock = RLock()
        self._batchers: dict[tuple[Path, str], LocalWakeBatcher] = {}

    def for_owner(self, path: Path, *, owner: str = "") -> LocalWakeBatcher:
        key = (path.resolve(), owner)
        with self._lock:
            return self._batchers.setdefault(key, LocalWakeBatcher())


@dataclass(frozen=True)
class DeferredNodeRpc:
    """Worker I/O the HTTP adapter can finish without holding an admission thread."""

    url: str
    method: str
    headers: dict[str, str]
    body: bytes | None = None
    timeout: float = DEFAULT_PROXY_TIMEOUT_SECONDS
    stream: bool = False
    project: Callable[[ProxiedResponse], ProxiedResponse | None] | None = None
    release: Callable[[], None] | None = None


type ProxyResult = GatewayResponse | PlacementWait | DeferredNodeRpc


@dataclass
class ProxyCall:
    """One HTTP request or in-process command, including its worker connection policy."""

    state: GatewayState
    command: str
    path: str
    headers: Any
    rfile: Any
    placement_worker: bool = False
    pooled_origin: str | None = None
    warm_observation: tuple[str, str, int, str] | None = None

    def __post_init__(self) -> None:
        self.telemetry = self.state.telemetry
        self.services = self.state.services
        self.routing_store = self.state.routing_store
        self.metrics_store = self.state.metrics_store
        self.dispatched_root = self.state.dispatched_root

    def read_body(self, *, max_bytes: int, stream_upload: bool = False) -> bytes | RequestBodyStream:
        try:
            length = request_content_length(self.headers, max_bytes=max_bytes)
            if stream_upload and length > TRANSFER_CHUNK_BYTES:
                return RequestBodyStream(self.rfile, length)
            body = self.rfile.read(length) if length else b""
            if len(body) != length:
                raise ValueError("request body ended before Content-Length bytes were read")
            return body
        except ValueError as exc:
            raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc

    def heartbeat_for_route(self, *, job_id: str, include_inventory: bool = True) -> NodeHeartbeat | None:
        heartbeat = self.state.heartbeat_for_route(job_id=job_id, include_inventory=include_inventory)
        self.pooled_origin = self.services.fleet.body_keepalive_origin(heartbeat)
        return heartbeat

    def worker_is_fresh(self, route: SandboxRoute, *, pull: bool = False) -> bool:
        heartbeat = self.state.fresh_route_worker(route, pull=pull)
        self.pooled_origin = self.services.fleet.body_keepalive_origin(heartbeat)
        return heartbeat is not None

    def proxy_request(
        self, node_url: str, path: str, *, method: str, body: Any = None,
        timeout_seconds: float = DEFAULT_PROXY_TIMEOUT_SECONDS, extra_headers: dict[str, str] | None = None,
    ) -> ProxiedResponse:
        return self.state.proxy_request(
            node_url, path, method=method, body=body, timeout_seconds=timeout_seconds,
            forwarded_headers=self.headers, extra_headers=extra_headers,
            allow_body_keep_alive=self.pooled_origin == node_url.rstrip("/"),
        )

    def defer(
        self, node_url: str, *, body: bytes | None = None, extra_headers: dict[str, str] | None = None,
        timeout: float = DEFAULT_PROXY_TIMEOUT_SECONDS, stream: bool = False,
        project: Callable[[ProxiedResponse], ProxiedResponse | None] | None = None,
    ) -> DeferredNodeRpc | GatewayResponse | None:
        try:
            headers = node_request_headers(
                node_token=self.state.node_control_bearer_token, telemetry=self.telemetry,
                forwarded_headers=self.headers, extra_headers=extra_headers, body=body,
                allow_body_keep_alive=self.pooled_origin == node_url.rstrip("/"),
            )
        except (OSError, RuntimeError) as exc:
            return GatewayResponse.from_proxied(node_transport_error_response(exc))

        release = None
        if body is not None:
            limiter = self.state.upload_memory_limiter
            weight = max(1, len(body))
            if not limiter.acquire(blocking=False, weight=weight):
                return None  # Keep the upload on this thread until the worker acknowledges it.
            release = partial(limiter.release, weight=weight)
        return DeferredNodeRpc(
            node_url.rstrip("/") + self.path, self.command, headers, body,
            timeout=timeout, stream=stream, project=project, release=release,
        )


class SandboxProxy:
    """Imperative shell for sandbox traffic routing, lifecycle proxying, and wake placement."""

    def __init__(
        self,
        *,
        fleet: FleetView,
        placement: Placement,
        registry_refs: RegistryReferences,
        heartbeats: HeartbeatIngest,
        migrations: SandboxMigrations,
        batchers: LocalWakeBatcherPool | None = None,
    ) -> None:
        self.fleet = fleet
        self.placement = placement
        self.registry_refs = registry_refs
        self.heartbeats = heartbeats
        self.migrations = migrations
        self.batchers = batchers or LocalWakeBatcherPool()

    def route_sandbox_request(self, ex: ProxyCall, sandbox_id: str, path: str) -> ProxyResult:
        routing = ex.routing_store
        http_route = match_sandbox_http_route(ex.command, path)
        action = http_route.action if http_route else ""
        if action == "delete":
            routing.cancel_create_commands(sandbox_id)

        try:
            weight = max(1, int(ex.headers.get("Content-Length", "0")))
            if weight > DEFAULT_MAX_PROXY_BODY_BYTES:
                raise ValueError("request exceeds gateway body limit")
        except ValueError as exc:
            return GatewayResponse.json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST, close_connection=True)
        bulk = classify_buffered_bulk_request(ex.command, weight, http_route)
        admission = ex.state.startup_request_admission(weight=weight) if bulk else nullcontext()
        if action == "wake" and not ex.placement_worker and ex.state.placement_queue is not None:
            body = ex.read_body(max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
            assert isinstance(body, bytes)
            try:
                raw = json.loads(body)
                if not isinstance(raw, dict) or not raw.get("operation_id") or int(raw.get("generation", 0)) < 1:
                    raise ValueError("wake requires operation_id and generation")
            except (TypeError, ValueError, OverflowError) as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc

            def warm_owner() -> SandboxRoute | None:
                try:
                    owner = routing.get_sandbox_readonly(sandbox_id)
                except RoutingUnavailable:
                    return None
                return owner if is_warm_wake_route(owner, int(raw["generation"])) else None

            # Cold wakes always go straight to the queue. Only a wait for bulk
            # admission can separate the warm check from forwarding the request.
            owner = warm_owner()
            if owner is not None:
                with admission:
                    if bulk:
                        owner = warm_owner()
                    if owner is not None:
                        return self.forward(ex, owner, http_route, body)
            return PlacementWait.from_request("wake", sandbox_id, path, ex.headers, body)

        with admission:
            route = routing.get_sandbox(sandbox_id)
            if route is None:
                return self.absent_route(ex, sandbox_id)
            if ex.command != "DELETE":
                if route.delete_operation_id:
                    raise GatewayError(
                        HTTPStatus.CONFLICT, "sandbox deletion is in progress",
                        error_code="sandbox_delete_pending", retryable=False,
                    )
                route = self.reconcile_routable_sandbox(ex, route)
            return self.forward(ex, route, http_route)

    @staticmethod
    def absent_route(ex: ProxyCall, sandbox_id: str) -> GatewayResponse:
        if ex.command != "DELETE":
            raise missing_sandbox_route_error(ex.routing_store, sandbox_id)
        ex.routing_store.delete_sandbox(sandbox_id)
        return GatewayResponse.json({"ok": True, "deleted": False})

    def forward(
        self, ex: ProxyCall, route: SandboxRoute, http_route: SandboxHttpRoute | None,
        body: bytes | RequestBodyStream | None = None,
    ) -> ProxyResult:
        action = http_route.action if http_route else ""
        upload = ex.command == "PUT" and action in UPLOAD_ACTIONS
        if body is None and ex.command in {"POST", "PUT", "PATCH"}:
            body = ex.read_body(max_bytes=DEFAULT_MAX_PROXY_BODY_BYTES, stream_upload=upload)

        wait_ms = job_read_wait_ms(http_route, ex.path)
        sleeping = route.state.lower() in {"parked", "waking"}
        if sleeping and action in {"job_status", "job_logs"}:
            cached = cached_job_status_response(
                ex.routing_store, route, http_route, wait_ms=wait_ms, missing_status=HTTPStatus.NOT_FOUND,
            ) or cached_job_logs_response(ex.routing_store, route, http_route, ex.path, wait_ms=wait_ms)
            if cached is not None:
                return GatewayResponse.from_proxied(cached)

        payload = None
        wake_started = False
        if action in {"park", "wake"}:
            assert isinstance(body, bytes)
            payload = self.parse_lifecycle_request(ex, route, action, body)
            if isinstance(payload, GatewayResponse):
                return payload
            wake_started = self.prepare_program_lifecycle(ex, route, action, payload)

        wakes = http_route is not None and http_route.wakes
        transport_reset = False
        if wakes and route.state.lower() == "parked":
            route, transport_reset = self.prepare_wake_placement(ex, route)
        if action == "wake" and payload and payload.get("request_id") and not wake_started:
            self.record_program_request_transition(ex, route, payload, state="waking")
        if ex.command == "DELETE":
            prepared = self.prepare_delete_route(ex, route)
            if isinstance(prepared, GatewayResponse):
                return prepared
            route = prepared

        if not ex.worker_is_fresh(route, pull=True):
            if ex.routing_store.get_sandbox_readonly(route.sandbox_id) is None:
                return self.absent_route(ex, route.sandbox_id)
            cached = cached_job_status_response(ex.routing_store, route, http_route, wait_ms=wait_ms)
            if cached is not None:
                return GatewayResponse.from_proxied(cached)
            raise route_worker_unreachable_error(route)
        if payload is not None:
            return self.forward_lifecycle(ex, route, action, payload, transport_reset)
        if sleeping and wakes:
            woken = self.perform_implicit_wake(ex, route)
            if isinstance(woken, GatewayResponse):
                return woken
            route = woken

        return self.forward_activity(ex, route, http_route, body, wait_ms)

    def forward_activity(
        self, ex: ProxyCall, route: SandboxRoute, http_route: SandboxHttpRoute | None,
        body: bytes | RequestBodyStream | None, wait_ms: int | None,
    ) -> ProxyResult:
        action = http_route.action if http_route else ""
        headers: dict[str, str] = {}
        timeout = job_read_timeout_seconds(wait_ms)
        deferred = None
        if ex.command == "DELETE":
            headers[SANDBOX_GENERATION_HEADER] = str(route.generation)
            headers[SANDBOX_OPERATION_ID_HEADER] = route.delete_operation_id
        elif action == "exec":
            headers[EXEC_SESSION_PREFIX_HEADER] = ex.state.exec_routing.signed_prefix(route)
        elif ex.command == "PUT" and action in UPLOAD_ACTIONS:
            assert body is not None
            headers["Content-Length"] = str(body.length if isinstance(body, RequestBodyStream) else len(body))
            headers[SANDBOX_GENERATION_HEADER] = str(route.generation)
            if isinstance(body, bytes):
                deferred = ex.defer(route.node_url, body=body, extra_headers=headers)
        elif action == "files":
            deferred = ex.defer(route.node_url, stream=True)
        elif wait_ms is not None and not ex.headers.get("Transfer-Encoding") and ex.headers.get("Content-Length", "0") == "0":
            project = partial(project_job_response, ex.routing_store, route, http_route, ex.path, wait_ms=wait_ms)
            deferred = ex.defer(route.node_url, timeout=timeout, project=project)
        if deferred is not None:
            return deferred

        response = ex.proxy_request(
            route.node_url, ex.path, method=ex.command, body=body, extra_headers=headers, timeout_seconds=timeout,
        )
        projected = project_job_response(ex.routing_store, route, http_route, ex.path, response, wait_ms=wait_ms)
        if projected is not None:
            return GatewayResponse.from_proxied(projected)
        hint = None
        if 200 <= response.status < 300:
            if ex.command == "DELETE":
                self.commit_successful_worker_delete(ex, route, response)
            else:
                hint = gateway_route_hint_headers(ex, route)
        return GatewayResponse.from_proxied(response, extra_headers=hint)

    def forward_lifecycle(
        self, ex: ProxyCall, route: SandboxRoute, action: str, payload: dict[str, Any], transport_reset: bool,
    ) -> GatewayResponse:
        try:
            node_payload = lifecycle_node_payload(route.generation, action, payload)
        except ValueError as exc:
            raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
        response = ex.proxy_request(
            route.node_url, ex.path, method="POST", body=json.dumps(node_payload, separators=(",", ":")).encode(),
            extra_headers={"X-UCloud-Expected-Node-Epoch": route.node_epoch} if route.node_epoch else None,
        )
        if action == "park" and response.status == HTTPStatus.ACCEPTED:
            cache_parked_job(ex.routing_store, route, response.json().get("sandbox"))
            return GatewayResponse.from_proxied(response)
        route = self.handle_lifecycle_proxy_response(ex, route, action, payload, response)
        headers = {SANDBOX_TRANSPORT_EPOCH_HEADER: sandbox_transport_epoch(route)}
        if transport_reset:
            headers[SANDBOX_TRANSPORT_RESET_HEADER] = "true"
        if action == "wake" and 200 <= response.status < 300:
            headers.update(gateway_route_hint_headers(ex, route) or {})
        return GatewayResponse.from_proxied(response, extra_headers=headers)

    def reconcile_routable_sandbox(
        self,
        ex: Any,
        route: SandboxRoute,
    ) -> SandboxRoute:
        """Promote a completed create before forwarding sandbox traffic."""
        if route.state.lower() not in {
            "creating",
            "unknown",
            "planned",
            "quota_ready",
            "rootfs_ready",
        }:
            return route
        try:
            routed_spec = SandboxSpec.from_dict(route.spec)
        except (TypeError, ValueError):
            routed_spec = None
        if not ex.worker_is_fresh(route):
            raise create_in_progress_error(route.sandbox_id)
        record = ex.state.sandbox_record_on_node(route.node_url, route.sandbox_id)
        confirmed = matching_sandbox_route(record, route, routed_spec) if routed_spec is not None else None
        if confirmed is None or not sandbox_record_is_ready(record):
            raise create_in_progress_error(route.sandbox_id)
        return ex.state.confirm_sandbox_observation(confirmed)

    def prepare_program_lifecycle(
        self, ex: ProxyCall, route: SandboxRoute, action: str, payload: dict[str, Any],
    ) -> bool:
        """Return whether the request already has a wake start time."""
        request_id = str(payload.get("request_id") or "").strip()
        if not request_id:
            return False
        if action == "wake" and route.state.lower() == "running" and payload.get("durable_lifecycle"):
            ex.warm_observation = (request_id, route.sandbox_id, route.generation, utc_now().isoformat())
            return True
        warm = action == "wake" and route.state.lower() in {"running", "waking"}
        state = "model_wait" if action == "park" else "waking" if warm else "ready_to_wake"
        program, _ = self.record_program_request_transition(ex, route, payload, state=state, response_ready=warm)
        return warm and program is not None

    def prepare_wake_placement(self, ex: Any, route: SandboxRoute) -> tuple[SandboxRoute, bool]:
        outcome = self.wake_placement(ex).place(route)
        if isinstance(outcome, WakePlaced):
            return outcome.route, outcome.owner_changed
        raise wake_unavailable_error(ex.routing_store, outcome)

    def parse_lifecycle_request(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        body: bytes | None,
    ) -> dict[str, Any] | GatewayResponse:
        """Parse and authorize one explicit lifecycle request."""
        payload, error_response = validate_lifecycle_payload(route, action, body)
        if error_response is not None:
            status, error_payload = error_response
            raise GatewayError(status, payload=error_payload)
        assert payload is not None
        request_id = str(payload.get("request_id") or "").strip()
        rollout_id = str(payload.get("rollout_id") or "").strip()
        if action == "park" and payload.get("durable_lifecycle"):
            program = ex.routing_store.program_request_readonly(request_id)
            if (
                program is not None
                and program.sandbox_id == route.sandbox_id
                and program.sandbox_generation == route.generation
                and program.rollout_id == rollout_id
                and program.state != "model_wait"
            ):
                return GatewayResponse.json({"skipped": True, "reason": "model_result_ready"})
        return payload

    def prepare_delete_route(self, ex: ProxyCall, route: SandboxRoute) -> SandboxRoute | GatewayResponse:
        """Resolve worker detach state before proxying a durable delete."""
        sandbox_id = route.sandbox_id
        routing = ex.routing_store
        routing.prepare_sandbox_delete(sandbox_id)
        route = routing.get_sandbox_readonly(sandbox_id)
        if route is None:
            return GatewayResponse.json({"deleted": None})
        if route.worker_state == "detaching":
            route, error = self.migrations.finish_sandbox_detach(ex, route)
            if route is None:
                raise GatewayError(
                    HTTPStatus.SERVICE_UNAVAILABLE, error or "worker detach is incomplete",
                    retryable=True, headers={"X-UCloud-Sandbox-Retryable": "true"},
                )
        if route.worker_state != "detached":
            return route
        removed = self.delete_if_current(ex, routing.prepare_sandbox_delete(sandbox_id) or route)
        return GatewayResponse.json({"deleted": removed.to_dict() if removed is not None else None})

    def delete_if_current(self, ex: ProxyCall, route: SandboxRoute) -> SandboxRoute | None:
        removed = ex.routing_store.delete_sandbox_if_current(
            route.sandbox_id, generation=route.generation, delete_operation_id=route.delete_operation_id,
        )
        if removed is not None:
            self.registry_refs.release_route_reference(removed)
        return removed

    def commit_successful_worker_delete(self, ex: ProxyCall, route: SandboxRoute, response: ProxiedResponse) -> None:
        deleted = response.json().get("deleted")
        generation = record_generation(deleted)
        if isinstance(deleted, dict) and generation is not None and generation != route.generation:
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY, "node delete response confirmed a different generation", retryable=True,
            )
        self.delete_if_current(ex, route)

    def perform_implicit_wake(self, ex: ProxyCall, route: SandboxRoute) -> SandboxRoute | GatewayResponse:
        headers = {"Content-Type": "application/json"}
        if route.node_epoch:
            headers["X-UCloud-Expected-Node-Epoch"] = route.node_epoch
        response = ex.proxy_request(
            route.node_url, f"/v1/sandboxes/{quote(route.sandbox_id, safe='')}/wake", method="POST",
            body=json.dumps({
                "generation": route.generation, "operation_id": f"activity-wake:{uuid4().hex}",
            }, separators=(",", ":")).encode(),
            extra_headers=headers,
        )
        if response.status < 300:
            return self.commit_lifecycle_response(ex, route, "wake", response)
        failure = response.json()
        self.rollback_wake(ex, route, failure)
        if response.transport_error_kind:
            raise GatewayError(
                HTTPStatus.SERVICE_UNAVAILABLE, "sandbox wake is unavailable; requested operation has not started",
                error_code="node_restore_busy", retryable=True, retry_after=1,
                payload={"cause_code": failure.get("code", "node_transport_error")},
            )
        return GatewayResponse.from_proxied(response)

    def rollback_wake(self, ex: ProxyCall, route: SandboxRoute, failure: dict[str, Any]) -> SandboxRoute:
        if str(failure.get("lifecycle_state") or "").lower() == "parked":
            parked = ex.routing_store.set_sandbox_state_if_current(route, expected_states={"waking"}, state="parked")
            if parked is not None:
                cache_parked_job(ex.routing_store, parked, failure.get("sandbox"))
                return parked
        return route

    def handle_lifecycle_proxy_response(
        self, ex: ProxyCall, route: SandboxRoute, action: str, payload: dict[str, Any], response: ProxiedResponse,
    ) -> SandboxRoute:
        if 200 <= response.status < 300:
            return self.commit_lifecycle_response(ex, route, action, response, lifecycle_payload=payload)
        failure = response.json()
        if (action == "park" and response.status == HTTPStatus.CONFLICT
                and failure.get("error_code") == "park_deferred" and failure.get("retryable") is True):
            return route
        if action == "wake":
            route = self.rollback_wake(ex, route, failure)
        self.record_program_request_transition(
            ex, route, payload, state="waking" if action == "wake" else "model_wait",
            last_error=lifecycle_proxy_error(response),
        )
        return route

    def commit_lifecycle_response(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        response: ProxiedResponse,
        *,
        lifecycle_payload: dict[str, Any] | None = None,
    ) -> SandboxRoute:
        commit = LifecycleCommitter(
            ex.routing_store,
            heartbeat=lambda job_id: ex.heartbeat_for_route(
                job_id=job_id, include_inventory=False
            ),
            snapshots=SnapshotReferences(
                protect=lambda candidate: self.registry_refs.ensure_snapshot_reference(
                    candidate,
                    repository=candidate.snapshot_repository,
                    tag=candidate.snapshot_tag,
                    digest=candidate.snapshot_manifest_digest,
                ),
                release=self.registry_refs.release_snapshot_reference,
            ),
        )
        receipt = response.json()
        try:
            if action == "wake":
                transition = self.program_request_transition_args(
                    ex, route, lifecycle_payload, state="acting", clear_error=True,
                ) if lifecycle_payload is not None else None
                outcome = commit.wake(route, receipt, program_transition=transition)
            else:
                outcome = commit.park(route, receipt)
        except InvalidLifecycleReceipt as exc:
            raise GatewayError(HTTPStatus.BAD_GATEWAY, str(exc)) from exc
        except LifecycleRouteChanged as exc:
            raise GatewayError(
                HTTPStatus.SERVICE_UNAVAILABLE, str(exc), retryable=True, headers={"X-UCloud-Sandbox-Retryable": "true"},
            ) from exc
        if action == "park":
            cache_parked_job(ex.routing_store, outcome.route, receipt.get("sandbox"))
        if lifecycle_payload is not None:
            self.record_completed_program_lifecycle(
                ex, outcome.route, action, lifecycle_payload, committed=outcome.program_transition,
            )
        return outcome.route

    def record_completed_program_lifecycle(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
        *,
        committed=None,
    ) -> None:
        metrics = ex.metrics_store
        if not payload.get("request_id"):
            return
        if action == "park":
            self.record_program_request_transition(
                ex,
                route,
                payload,
                state="model_wait",
                parked_at=utc_now().isoformat(),
                clear_error=True,
            )
            return
        if committed is None:
            _program, changed = self.record_program_request_transition(
                ex, route, payload, state="acting", clear_error=True
            )
        else:
            _program, changed = committed
            if changed:
                metrics.append("program_state_transition", _program.to_dict())
        if not changed:
            return
        metrics.append(
            "program_wake_actual",
            {
                "request_id": str(payload.get("request_id") or "").strip(),
                "rollout_id": str(payload.get("rollout_id") or "").strip(),
                "sandbox_id": route.sandbox_id,
                "sandbox_generation": route.generation,
                "node_id": route.node_id,
                "job_id": route.job_id,
            },
        )

    @staticmethod
    def program_request_transition_args(
        ex: ProxyCall, route: SandboxRoute, payload: dict[str, Any], **transition: Any,
    ) -> dict[str, Any] | None:
        return build_program_request_transition_args(
            route, payload, now_iso=utc_now().isoformat(), warm_observation=ex.warm_observation, **transition,
        )

    def record_program_request_transition(
        self, ex: ProxyCall, route: SandboxRoute, payload: dict[str, Any], *, state: str, **transition: Any,
    ) -> tuple[ProgramRequestState | None, bool]:
        args = self.program_request_transition_args(ex, route, payload, state=state, **transition)
        if args is None:
            return None, False
        metrics = ex.metrics_store
        try:
            program, changed = ex.routing_store.upsert_program_request_transition_with_change(route, **args)
        except (OSError, RoutingUnavailable, ValueError, SandboxRouteConflictError) as exc:
            metrics.append(
                "program_state_projection_error",
                {
                    "request_id": args["request_id"],
                    "rollout_id": args["rollout_id"],
                    "sandbox_id": route.sandbox_id,
                    "sandbox_generation": route.generation,
                    "state": state,
                    "error": str(exc),
                },
            )
            return None, False
        if changed:
            metrics.append("program_state_transition", program.to_dict())
        return program, changed

    def read_worker_heartbeat(self, ex: Any, node_url: str) -> Any:
        response = ex.proxy_request(
            node_url,
            "/v1/heartbeat",
            method="GET",
            timeout_seconds=PULL_TIMEOUT_SECONDS,
        )
        return (
            response.json().get("heartbeat")
            if response.status == HTTPStatus.OK
            else None
        )

    def refresh_worker(self, ex: Any, heartbeat: NodeHeartbeat) -> NodeHeartbeat | None:
        return self.heartbeats.refresh(
            heartbeat, lambda url: self.read_worker_heartbeat(ex, url)
        )

    def refresh_wake_capacity(self, ex: Any, route: SandboxRoute) -> None:
        owner = self.fleet.store.get_heartbeat(route.job_id, include_inventory=False)
        if owner is not None:
            self.refresh_worker(ex, owner)

    def request_wake_publication(
        self,
        ex: Any,
        route: SandboxRoute,
    ) -> dict[str, Any] | None:
        response = ex.proxy_request(
            route.node_url,
            f"/v1/sandboxes/{quote(route.sandbox_id, safe='')}/snapshot/publish",
            method="POST",
            body=json.dumps({"generation": route.generation}).encode(),
            timeout_seconds=2.0,
        )
        return response.json() if response.status < 400 else None

    def decode_wake_publication(
        self,
        ex: Any,
        route: SandboxRoute,
        payload: dict[str, Any],
    ) -> SandboxRoute | None:
        record = payload.get("sandbox")
        if not isinstance(record, dict) or record.get("state") != "parked":
            return None
        confirmed = matching_sandbox_route(record, route, SandboxSpec.from_dict(route.spec))
        if confirmed is not None:
            cache_parked_job(ex.routing_store, route, record)
        return confirmed

    def wake_admission(self, ex: Any) -> WakeAdmission:
        return WakeAdmission(
            ex.routing_store,
            read_owner=self.fleet.store.get_heartbeat,
            read_placement=self.placement.routes_for_node,
            can_admit=lambda owner, routes, requested: (
                node_has_storage_device_capacity(owner, routes)
                and node_can_fit_available(
                    owner, requested, node_available_resources(owner, routes)
                )
            ),
            heartbeat_ttl_seconds=self.fleet.heartbeat_ttl_seconds,
        )

    def reserve_local_wake(self, ex: Any, route: SandboxRoute):
        return self.batchers.for_owner(
            ex.routing_store.path, owner=route.job_id
        ).reserve(ex, route)

    def reserve_local_wake_batch(self, ex: Any, batch: list[tuple[Any, SandboxRoute, Any]]):
        decisions = self.wake_admission(ex).reserve_batch(
            [route for _, route, _ in batch]
        )
        return [decision.route for decision in decisions]

    def wake_placement(self, ex: Any) -> WakePlacement:
        return WakePlacement(
            ex.routing_store,
            self.wake_admission(ex),
            WakePlacementPorts(
                owner=lambda job_id: ex.heartbeat_for_route(job_id=job_id),
                occupants=self.placement.routes_for_node,
                destination=lambda route: self.migrations.select_destination(
                    ex, route, requested_node_id="", require_active_resources=True
                ),
                reserve_local=lambda route: self.reserve_local_wake(ex, route),
                finish_detach=lambda route: self.migrations.finish_sandbox_detach(ex, route),
                relocate=lambda route, destination, **kw: self.migrations.relocate_sandbox(
                    ex, route, destination, **kw
                ),
                refresh_capacity=lambda route: self.refresh_wake_capacity(ex, route),
                publish=lambda route: self.request_wake_publication(ex, route),
                decode_publication=lambda route, payload: self.decode_wake_publication(
                    ex, route, payload
                ),
                atomic=self.placement.atomic,
            ),
        )
