"""Gateway sandbox request routing, lifecycle proxying, and wake placement.

Pure validation, header/payload construction, and transport-epoch hashing live
at the top of the module; ``SandboxProxy`` is the imperative shell wired into
``GatewayServices`` and driven per-request through a ``SandboxProxyExchange``.
"""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import nullcontext
from datetime import datetime, timezone
import hashlib
from http import HTTPStatus
import json
import math
from pathlib import Path
import sqlite3
from threading import RLock, Thread
from typing import Any, Callable, Protocol
from urllib import error
from urllib.parse import quote
from uuid import uuid4

from ..exec_routing import ExecRouteUnavailable
from ..exec_session_routes import EXEC_SESSION_PREFIX_HEADER
from ..http_contract import UPLOAD_ACTIONS, SandboxHttpRoute, match_sandbox_http_route
from ..http_server import (
    DEFAULT_MAX_JSON_BODY_BYTES,
    RequestBodyStream,
    TRANSFER_CHUNK_BYTES,
)
from ..lifecycle_commit import (
    InvalidLifecycleReceipt,
    LifecycleCommitter,
    LifecycleRouteChanged,
    SnapshotReferences,
)
from ..metrics import MetricsStore, record_sandbox_pending_deleted
from ..models import (
    NodeHeartbeat,
    sandbox_route_state_from_observation,
    utc_now,
)
from ..placement_accounting import node_available_resources, node_has_storage_device_capacity
from ..routing import (
    ProgramRequestState,
    RoutingStore,
    SandboxRoute,
    SandboxRouteConflictError,
)
from ..sandbox import SandboxSpec
from ..telemetry import Telemetry
from ..wake_admission import WakeAdmission
from ..wake_placement import WakePlaced, WakePlacement, WakePlacementPorts, WakeUnavailable
from ..worker_receipts import (
    record_generation,
    route_with_sandbox_record,
    sandbox_record_matches_route,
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
    record_job_response,
)
from .migration_service import SandboxMigrations
from .node_rpc import (
    ProxiedResponse,
    node_request_headers,
    node_transport_error_response,
)
from .placement import Placement, node_can_fit_available
from .registry_refs import RegistryImageReferenceUnavailable, RegistryReferences


DEFAULT_MAX_PROXY_BODY_BYTES = 256 * 1024 * 1024
SANDBOX_GENERATION_HEADER = "X-UCloud-Sandbox-Generation"
SANDBOX_OPERATION_ID_HEADER = "X-UCloud-Sandbox-Operation-Id"
SANDBOX_TRANSPORT_RESET_HEADER = "X-UCloud-Sandbox-Transport-Reset"
SANDBOX_TRANSPORT_EPOCH_HEADER = "X-UCloud-Sandbox-Transport-Epoch"
GATEWAY_FRONT_DOOR_HEADER = "X-UCloud-Gateway-Front-Door"
GATEWAY_ROUTE_HINT_HEADER = "X-UCloud-Gateway-Route"


def gateway_route_hint_headers(ex: Any, route: SandboxRoute | None) -> dict[str, str] | None:
    """Emit an internal live-route hint only when fronted by ucloud-gatewayd."""
    headers = getattr(ex, "headers", None)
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


def sandbox_transport_epoch(
    route: SandboxRoute,
    migrations: list[Any],
) -> str:
    """Hash every committed route handoff for this sandbox incarnation."""
    committed = sorted(
        migration.migration_id
        for migration in migrations
        if migration.sandbox_id == route.sandbox_id
        and migration.generation == route.generation
        and migration.create_operation_id == route.create_operation_id
        and migration.phase in {"routed", "activated", "complete"}
    )
    return hashlib.sha256(
        "\0".join(
            (
                route.sandbox_id,
                str(route.generation),
                route.create_operation_id,
                *committed,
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
    detail = ""
    try:
        payload = response.json()
        if isinstance(payload, dict):
            detail = str(payload.get("error") or "").strip()
    except (TypeError, ValueError, json.JSONDecodeError):
        pass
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
            return (
                None,
                (
                    HTTPStatus.CONFLICT,
                    {
                        "error": (
                            f"{action} generation does not own the current "
                            "sandbox route"
                        ),
                        "retryable": False,
                    },
                ),
            )
    except (TypeError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        return None, (HTTPStatus.BAD_REQUEST, {"error": str(exc)})
    if request_id and not sandbox_supports_managed_lifecycle(route.spec):
        return (
            None,
            (
                HTTPStatus.CONFLICT,
                {
                    "error": (
                        f"request-bound {action} requires a parkable "
                        "managed_process sandbox"
                    ),
                    "retryable": False,
                },
            ),
        )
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
                    lambda: leader._reserve_local_wake_batch(batch),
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


# ---------------------------------------------------------------------------
# Imperative shell
# ---------------------------------------------------------------------------


class SandboxProxyExchange(Protocol):
    """Request-scoped I/O surface required by SandboxProxy."""

    command: str
    path: str
    headers: Any
    rfile: Any
    request: Any
    server: Any
    close_connection: bool
    async_responses: Any
    exec_routing: Any
    telemetry: Telemetry

    def _read_raw_body(self, *, max_bytes: int) -> bytes: ...
    def _request_content_length(self, *, max_bytes: int) -> int: ...
    def _write_json(
        self,
        payload: dict[str, Any],
        *,
        status: int = ...,
        headers: dict[str, str] | None = None,
    ) -> None: ...
    def _send_proxied_response(
        self,
        response: ProxiedResponse,
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> None: ...
    def _stream_proxy_request(
        self,
        node_url: str,
        path: str,
        *,
        method: str,
        body: Any = None,
        timeout_seconds: float = ...,
        extra_headers: dict[str, str] | None = None,
        on_success: Callable[[], None] | None = None,
    ) -> None: ...
    def _defer_node_response(
        self,
        node_url: str,
        path: str,
        *,
        method: str,
        body: Any = None,
        extra_headers: dict[str, str] | None = None,
        event_poll: bool = False,
    ) -> bool: ...
    def _defer_placement(
        self, kind: str, sandbox_id: str, path: str, body: bytes
    ) -> None: ...
    def _proxy_request(
        self,
        node_url: str,
        path: str,
        *,
        method: str,
        body: Any = None,
        timeout_seconds: float = ...,
        extra_headers: dict[str, str] | None = None,
    ) -> ProxiedResponse: ...
    def _build_proxy_request(
        self,
        node_url: str,
        path: str,
        *,
        method: str,
        body: Any = None,
        extra_headers: dict[str, str] | None = None,
    ) -> Any: ...
    def _heartbeat_for_route(
        self, *, job_id: str, include_inventory: bool = True
    ) -> NodeHeartbeat | None: ...
    def _startup_request_admission(
        self, *, creating: bool = False, weight: int = 1
    ) -> Any: ...
    def _route_worker_is_fresh(
        self, route: SandboxRoute, *, pull: bool = False
    ) -> bool: ...
    def _write_route_worker_unreachable(self, route: SandboxRoute) -> None: ...
    def _write_create_in_progress_response(self, sandbox_id: str) -> None: ...
    def _write_registry_lease_unavailable(
        self, exc: RegistryImageReferenceUnavailable
    ) -> None: ...
    def _sandbox_record_on_node(
        self, node_url: str, sandbox_id: str
    ) -> dict[str, Any] | None: ...
    def _confirm_sandbox_observation(
        self, route: SandboxRoute
    ) -> SandboxRoute: ...


class SandboxProxy:
    """Imperative shell for sandbox traffic routing, lifecycle proxying, and wake placement."""

    def __init__(
        self,
        *,
        routing_store: RoutingStore | None,
        fleet: FleetView,
        placement: Placement,
        registry_refs: RegistryReferences,
        metrics_store: MetricsStore | None,
        heartbeats: HeartbeatIngest,
        migrations: SandboxMigrations,
        batchers: LocalWakeBatcherPool | None = None,
    ) -> None:
        self.routing_store = routing_store
        self.fleet = fleet
        self.placement = placement
        self.registry_refs = registry_refs
        self.metrics_store = metrics_store
        self.heartbeats = heartbeats
        self.migrations = migrations
        self.batchers = batchers or LocalWakeBatcherPool()

    def _routing(self, ex: Any) -> RoutingStore:
        return self.routing_store if self.routing_store is not None else ex.routing_store

    def _metrics(self, ex: Any) -> MetricsStore:
        return self.metrics_store if self.metrics_store is not None else ex.metrics_store

    def route_sandbox_request(
        self,
        ex: Any,
        sandbox_id: str,
        path: str,
        *,
        warm_wake_route: Callable[[str, int], bool] | None = None,
        route_admitted: Callable[[str, str], None] | None = None,
    ) -> None:
        routing = self._routing(ex)
        check_warm = warm_wake_route or (
            lambda sid, gen: self.warm_wake_route(ex, sid, gen)
        )
        run_admitted = route_admitted or (
            lambda sid, p: self.route_sandbox_request_admitted(ex, sid, p)
        )
        action = match_sandbox_http_route(ex.command, path)
        if action and action.action == "delete":
            routing.cancel_create_commands(sandbox_id)
        if action and action.action == "wake" and getattr(ex, "placement_queue", None) is not None:
            try:
                body = ex._read_raw_body(max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
                raw = json.loads(body)
                if (
                    not isinstance(raw, dict)
                    or not raw.get("operation_id")
                    or int(raw.get("generation", 0)) < 1
                ):
                    raise ValueError("wake requires operation_id and generation")
            except (ValueError, TypeError) as exc:
                ex._write_json({"error": str(exc)}, status=400)
                return
            if not check_warm(sandbox_id, int(raw["generation"])):
                ex._prefetched_route = None
                ex._defer_placement("wake", sandbox_id, path, body)
                return
            ex._placement_request_body = body
            ex._warm_wake_fallback = (path, body)
        try:
            weight = max(1, int(ex.headers.get("Content-Length", "0")))
            if weight > DEFAULT_MAX_PROXY_BODY_BYTES:
                raise ValueError("request exceeds gateway body limit")
        except ValueError as exc:
            ex.close_connection = True
            ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return
        if classify_buffered_bulk_request(ex.command, weight, action):
            with ex._startup_request_admission(weight=weight) as admitted:
                if admitted:
                    run_admitted(sandbox_id, path)
        else:
            run_admitted(sandbox_id, path)

    def warm_wake_route(self, ex: Any, sandbox_id: str, generation: int) -> bool:
        try:
            route = self._routing(ex).get_sandbox_readonly(sandbox_id)
        except sqlite3.DatabaseError:
            return False
        ex._prefetched_route = (sandbox_id, route)
        return is_warm_wake_route(route, generation)

    def write_missing_sandbox_route(self, ex: Any, sandbox_id: str) -> None:
        loss = self._routing(ex).get_sandbox_loss(sandbox_id)
        if loss is not None:
            ex._write_json(
                {
                    "error": "sandbox worker was lost; this sandbox incarnation cannot resume",
                    "error_code": "node_lost",
                    "reason": loss["reason"],
                    "retryable": False,
                    "sandbox_id": sandbox_id,
                    "sandbox_generation": loss["generation"],
                    "lost_at": loss["lost_at"],
                },
                status=HTTPStatus.GONE,
            )
            return
        ex._write_json({"error": "sandbox route not found"}, status=HTTPStatus.NOT_FOUND)

    def write_absent_route(self, ex: Any, sandbox_id: str) -> None:
        if ex.command == "DELETE":
            routing = self._routing(ex)
            pending_before = routing.get_pending(sandbox_id)
            routing.delete_sandbox(sandbox_id)
            record_sandbox_pending_deleted(
                self._metrics(ex),
                sandbox_id=sandbox_id,
                pending=pending_before,
            )
            ex._write_json({"ok": True, "deleted": False})
            return
        self.write_missing_sandbox_route(ex, sandbox_id)

    def resolve_admitted_route(self, ex: Any, sandbox_id: str) -> SandboxRoute | None:
        routing = self._routing(ex)
        prefetched, ex._prefetched_route = getattr(ex, "_prefetched_route", None), None
        if prefetched is not None and prefetched[0] == sandbox_id:
            route = prefetched[1]
        else:
            route = routing.get_sandbox(sandbox_id)
        fallback, ex._warm_wake_fallback = getattr(ex, "_warm_wake_fallback", None), None
        if fallback is not None and not is_warm_wake_route(route):
            ex._placement_request_body = None
            ex._defer_placement("wake", sandbox_id, *fallback)
            return None
        if route is None:
            self.write_absent_route(ex, sandbox_id)
            return None
        if ex.command != "DELETE" and route.delete_operation_id:
            ex._write_json(
                {
                    "error": "sandbox deletion is in progress",
                    "error_code": "sandbox_delete_pending",
                    "retryable": False,
                },
                status=HTTPStatus.CONFLICT,
            )
            return None
        if ex.command != "DELETE":
            return self.reconcile_routable_sandbox(ex, route)
        return route

    def read_admitted_proxy_body(
        self,
        ex: Any,
        sandbox_http_route: SandboxHttpRoute | None,
    ) -> tuple[bool, bytes | RequestBodyStream | None]:
        try:
            if (
                ex.command == "PUT"
                and sandbox_http_route is not None
                and sandbox_http_route.action in UPLOAD_ACTIONS
            ):
                length = ex._request_content_length(max_bytes=DEFAULT_MAX_PROXY_BODY_BYTES)
                body: bytes | RequestBodyStream | None = (
                    ex._read_raw_body(max_bytes=TRANSFER_CHUNK_BYTES)
                    if length <= TRANSFER_CHUNK_BYTES
                    else RequestBodyStream(ex.rfile, length)
                )
            else:
                body = (
                    ex._read_raw_body(max_bytes=DEFAULT_MAX_PROXY_BODY_BYTES)
                    if ex.command in {"POST", "PUT", "PATCH"}
                    else None
                )
        except ValueError as exc:
            ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return False, None
        return True, body

    def try_serve_parked_job_read(
        self,
        ex: Any,
        route: SandboxRoute,
        sandbox_http_route: SandboxHttpRoute | None,
    ) -> bool:
        if (route.state or "unknown").lower() not in {
            "parking",
            "parked",
            "moving",
            "restoring",
            "waking",
        }:
            return False
        if sandbox_http_route is not None and sandbox_http_route.action == "job_status":
            self.serve_cached_job_status(
                ex,
                route,
                sandbox_http_route,
                missing_status=HTTPStatus.NOT_FOUND,
            )
            return True
        return bool(self.serve_cached_job_logs(ex, route, sandbox_http_route))

    def prepare_route_for_forwarding(
        self,
        ex: Any,
        sandbox_id: str,
        route: SandboxRoute,
        sandbox_http_route: SandboxHttpRoute | None,
        lifecycle_action: str,
        lifecycle_payload: dict[str, Any],
        *,
        prepare_wake_placement: Callable[[SandboxRoute], tuple[SandboxRoute, bool] | None] | None = None,
        record_program_transition: Callable[..., tuple[ProgramRequestState | None, bool]] | None = None,
        prepare_delete: Callable[[SandboxRoute], SandboxRoute | None] | None = None,
        perform_implicit_wake: Callable[[SandboxRoute], SandboxRoute | None] | None = None,
    ) -> tuple[SandboxRoute, bool] | None:
        place_wake = prepare_wake_placement or (
            lambda r: self.prepare_wake_placement(ex, r)
        )
        record_transition = record_program_transition or (
            lambda r, p, **kw: self.record_program_request_transition(ex, r, p, **kw)
        )
        prep_delete = prepare_delete or (lambda r: self.prepare_delete_route(ex, r))
        implicit_wake_fn = perform_implicit_wake or (
            lambda r: self.perform_implicit_wake(ex, r)
        )
        request_wakes = bool(
            sandbox_http_route is not None and sandbox_http_route.wakes
        )
        transport_reset = False
        implicit_wake = bool(
            not lifecycle_action
            and request_wakes
            and (route.state or "unknown").lower() in {"parked", "waking"}
        )
        if (route.state or "unknown").lower() == "parked" and request_wakes:
            placed = place_wake(route)
            if placed is None:
                return None
            route, transport_reset = placed
        if (
            lifecycle_action == "wake"
            and lifecycle_payload.get("request_id")
            and not getattr(ex, "_program_wake_started", False)
        ):
            record_transition(route, lifecycle_payload, state="waking")
        if ex.command == "DELETE":
            prepared_delete = prep_delete(route)
            if prepared_delete is None:
                return None
            route = prepared_delete
        if not ex._route_worker_is_fresh(route, pull=True):
            if self._routing(ex).get_sandbox_readonly(sandbox_id) is None:
                self.write_absent_route(ex, sandbox_id)
                return None
            if self.serve_cached_job_status(ex, route, sandbox_http_route):
                return None
            ex._write_route_worker_unreachable(route)
            return None
        if implicit_wake:
            completed_wake = implicit_wake_fn(route)
            if completed_wake is None:
                return None
            route = completed_wake
        return route, transport_reset

    def build_sandbox_proxy_headers(
        self,
        ex: Any,
        route: SandboxRoute,
        sandbox_http_route: SandboxHttpRoute | None,
        body: bytes | RequestBodyStream | None,
    ) -> tuple[bool, dict[str, str] | None]:
        extra_headers: dict[str, str] | None = (
            {
                SANDBOX_GENERATION_HEADER: str(route.generation),
                SANDBOX_OPERATION_ID_HEADER: route.delete_operation_id,
            }
            if ex.command == "DELETE"
            else None
        )
        if (
            ex.command == "PUT"
            and sandbox_http_route is not None
            and sandbox_http_route.action in UPLOAD_ACTIONS
        ):
            assert body is not None
            extra_headers = {
                "Content-Length": str(
                    body.length if isinstance(body, RequestBodyStream) else len(body)
                ),
                SANDBOX_GENERATION_HEADER: str(route.generation),
            }
        if sandbox_http_route is not None and sandbox_http_route.action == "exec":
            try:
                extra_headers = {
                    EXEC_SESSION_PREFIX_HEADER: ex.exec_routing.signed_prefix(route)
                }
            except ExecRouteUnavailable as exc:
                ex._write_json(exc.payload, status=exc.status, headers=exc.headers)
                return False, None
        if (
            sandbox_http_route is not None
            and sandbox_http_route.action in {"park", "wake"}
            and route.node_epoch
        ):
            extra_headers = dict(extra_headers or {})
            extra_headers["X-UCloud-Expected-Node-Epoch"] = route.node_epoch
        return True, extra_headers

    def finalize_sandbox_proxy_response(
        self,
        ex: Any,
        route: SandboxRoute,
        sandbox_http_route: SandboxHttpRoute | None,
        lifecycle_action: str,
        lifecycle_payload: dict[str, Any],
        transport_reset: bool,
        response: ProxiedResponse,
        *,
        handle_lifecycle_response: Callable[..., SandboxRoute | None] | None = None,
    ) -> None:
        handle_lifecycle = handle_lifecycle_response or (
            lambda r, a, p, resp: self.handle_lifecycle_proxy_response(ex, r, a, p, resp)
        )
        if self.serve_cached_transition_job_read(ex, route, sandbox_http_route, response):
            return
        if not self.record_successful_sandbox_proxy_state(
            ex, route, sandbox_http_route, response
        ):
            return
        if lifecycle_action == "park" and response.status == HTTPStatus.ACCEPTED:
            self.cache_parked_job(ex, route, response.json().get("sandbox"))
            ex._send_proxied_response(response)
            return
        if lifecycle_action:
            lifecycle_route = handle_lifecycle(
                route, lifecycle_action, lifecycle_payload, response
            )
            if lifecycle_route is None:
                return
            route = lifecycle_route
        if ex.command == "DELETE" and 200 <= response.status < 300:
            if not self.commit_successful_worker_delete(ex, route, response):
                return
        response_headers: dict[str, str] | None = None
        if lifecycle_action:
            response_headers = {
                SANDBOX_TRANSPORT_EPOCH_HEADER: sandbox_transport_epoch(
                    route,
                    self._routing(ex).sandbox_migrations(
                        active_only=False, sandbox_id=route.sandbox_id
                    ),
                )
            }
            if transport_reset:
                response_headers[SANDBOX_TRANSPORT_RESET_HEADER] = "true"
        if (
            200 <= response.status < 300
            and ex.command != "DELETE"
            and lifecycle_action != "park"
        ):
            hint = gateway_route_hint_headers(ex, route)
            if hint:
                response_headers = {**(response_headers or {}), **hint}
        ex._send_proxied_response(response, extra_headers=response_headers)

    def route_sandbox_request_admitted(
        self,
        ex: Any,
        sandbox_id: str,
        path: str,
        *,
        parse_lifecycle: Callable[[SandboxRoute, str, bytes | None], dict[str, Any] | None] | None = None,
        prepare_program: Callable[[SandboxRoute, str, dict[str, Any]], None] | None = None,
        prepare_forwarding: Callable[..., tuple[SandboxRoute, bool] | None] | None = None,
        lifecycle_body: Callable[[SandboxRoute, str, dict[str, Any]], bytes | None] | None = None,
        finalize_response: Callable[..., None] | None = None,
    ) -> None:
        parse_lc = parse_lifecycle or (
            lambda r, a, b: self.parse_lifecycle_request(ex, r, a, b)
        )
        prep_prog = prepare_program or (
            lambda r, a, p: self.prepare_program_lifecycle(ex, r, a, p)
        )
        prep_fwd = prepare_forwarding or (
            lambda sid, r, hr, la, lp: self.prepare_route_for_forwarding(
                ex, sid, r, hr, la, lp
            )
        )
        lc_body = lifecycle_body or (
            lambda r, a, p: self.lifecycle_proxy_body(ex, r, a, p)
        )
        finalize = finalize_response or (
            lambda r, hr, la, lp, tr, resp: self.finalize_sandbox_proxy_response(
                ex, r, hr, la, lp, tr, resp
            )
        )
        route = self.resolve_admitted_route(ex, sandbox_id)
        if route is None:
            return
        sandbox_http_route = match_sandbox_http_route(ex.command, path)
        body_ok, body = self.read_admitted_proxy_body(ex, sandbox_http_route)
        if not body_ok:
            return
        lifecycle_payload: dict[str, Any] = {}
        lifecycle_action = (
            sandbox_http_route.action
            if sandbox_http_route is not None
            and sandbox_http_route.action in {"park", "wake"}
            else ""
        )
        if lifecycle_action:
            parsed_lifecycle = parse_lc(route, lifecycle_action, body)
            if parsed_lifecycle is None:
                return
            lifecycle_payload = parsed_lifecycle
        job_read_wait = job_read_wait_ms(sandbox_http_route, ex.path)
        if self.try_serve_parked_job_read(ex, route, sandbox_http_route):
            return
        prep_prog(route, lifecycle_action, lifecycle_payload)
        prepared = prep_fwd(
            sandbox_id, route, sandbox_http_route, lifecycle_action, lifecycle_payload
        )
        if prepared is None:
            return
        route, transport_reset = prepared
        headers_ok, extra_headers = self.build_sandbox_proxy_headers(
            ex, route, sandbox_http_route, body
        )
        if not headers_ok:
            return
        if (
            sandbox_http_route is not None
            and sandbox_http_route.action == "files"
            and ex.command == "GET"
        ):
            ex._stream_proxy_request(
                route.node_url,
                ex.path,
                method=ex.command,
                extra_headers=extra_headers,
            )
            return
        proxy_body = body
        if lifecycle_action:
            proxy_body = lc_body(route, lifecycle_action, lifecycle_payload)
            if proxy_body is None:
                return
        if (
            ex.command == "PUT"
            and sandbox_http_route is not None
            and sandbox_http_route.action in UPLOAD_ACTIONS
            and isinstance(proxy_body, bytes)
            and len(proxy_body) <= TRANSFER_CHUNK_BYTES
            and ex._defer_node_response(
                route.node_url,
                ex.path,
                method="PUT",
                body=proxy_body,
                extra_headers=extra_headers,
            )
        ):
            return
        if job_read_wait is not None and self.defer_job_read(
            ex, route, sandbox_http_route, job_read_wait
        ):
            return
        response = ex._proxy_request(
            route.node_url,
            ex.path,
            method=ex.command,
            body=proxy_body,
            extra_headers=extra_headers,
            timeout_seconds=job_read_timeout_seconds(job_read_wait),
        )
        finalize(
            route,
            sandbox_http_route,
            lifecycle_action,
            lifecycle_payload,
            transport_reset,
            response,
        )

    def reconcile_routable_sandbox(
        self,
        ex: Any,
        route: SandboxRoute,
    ) -> SandboxRoute | None:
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
        if not ex._route_worker_is_fresh(route):
            ex._write_create_in_progress_response(route.sandbox_id)
            return None
        record = ex._sandbox_record_on_node(route.node_url, route.sandbox_id)
        if (
            routed_spec is None
            or record is None
            or not sandbox_record_matches_route(record, route, routed_spec)
            or not sandbox_record_is_ready(record)
        ):
            ex._write_create_in_progress_response(route.sandbox_id)
            return None
        return ex._confirm_sandbox_observation(route_with_sandbox_record(route, record))

    def prepare_program_lifecycle(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
        *,
        record_program_transition: Callable[..., tuple[ProgramRequestState | None, bool]] | None = None,
    ) -> None:
        record_transition = record_program_transition or (
            lambda r, p, **kw: self.record_program_request_transition(ex, r, p, **kw)
        )
        ex._program_wake_started = False
        ex._warm_program_wake_observation = None
        request_id = str(payload.get("request_id") or "").strip()
        if not action or not request_id:
            return
        if (
            action == "wake"
            and route.state.lower() == "running"
            and payload.get("durable_lifecycle")
        ):
            ex._warm_program_wake_observation = (
                request_id,
                route.sandbox_id,
                route.generation,
                utc_now().isoformat(),
            )
            ex._program_wake_started = True
            return
        warm_wake = action == "wake" and route.state.lower() in {"running", "waking"}
        transition = {"response_ready": True} if warm_wake else {}
        program, _changed = record_transition(
            route,
            payload,
            state=(
                "waking"
                if warm_wake
                else "model_wait"
                if action == "park"
                else "ready_to_wake"
            ),
            **transition,
        )
        ex._program_wake_started = warm_wake and program is not None

    def prepare_wake_placement(
        self,
        ex: Any,
        route: SandboxRoute,
        *,
        wake_placement: Callable[[], WakePlacement] | None = None,
        write_wake_unavailable: Callable[[WakeUnavailable], None] | None = None,
    ) -> tuple[SandboxRoute, bool] | None:
        wp = (wake_placement or (lambda: self.wake_placement(ex)))()
        write_unavail = write_wake_unavailable or (
            lambda out: self.write_wake_unavailable(ex, out)
        )
        outcome = wp.place(route)
        if isinstance(outcome, WakePlaced):
            return outcome.route, outcome.owner_changed
        write_unavail(outcome)
        return None

    def lifecycle_proxy_body(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
    ) -> bytes | None:
        try:
            node_payload = lifecycle_node_payload(route.generation, action, payload)
        except ValueError as exc:
            ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return None
        return json.dumps(node_payload, separators=(",", ":")).encode("utf-8")

    def parse_lifecycle_request(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        body: bytes | None,
    ) -> dict[str, Any] | None:
        """Parse and authorize one explicit lifecycle request."""
        payload, error_response = validate_lifecycle_payload(route, action, body)
        if error_response is not None:
            status, error_payload = error_response
            ex._write_json(error_payload, status=status)
            return None
        assert payload is not None
        request_id = str(payload.get("request_id") or "").strip()
        rollout_id = str(payload.get("rollout_id") or "").strip()
        if action == "park" and payload.get("durable_lifecycle"):
            program = self._routing(ex).program_request_readonly(request_id)
            if (
                program is not None
                and program.sandbox_id == route.sandbox_id
                and program.sandbox_generation == route.generation
                and program.rollout_id == rollout_id
                and program.state != "model_wait"
            ):
                ex._write_json({"skipped": True, "reason": "model_result_ready"})
                return None
        return payload

    def prepare_delete_route(
        self,
        ex: Any,
        route: SandboxRoute,
        *,
        resolve_migrations: Callable[[str], str] | None = None,
        finish_detach: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]] | None = None,
    ) -> SandboxRoute | None:
        """Resolve detach/migration state before proxying a durable delete."""
        routing = self._routing(ex)
        resolve_migs = resolve_migrations or (
            lambda sid: self.migrations.resolve_for_delete(ex, sid)
        )
        finish = finish_detach or (
            lambda r: self.migrations.finish_sandbox_detach(ex, r)
        )
        sandbox_id = route.sandbox_id
        route = routing.prepare_sandbox_delete(sandbox_id) or route
        if route.worker_state != "detached":
            migration_error = resolve_migs(sandbox_id)
            if migration_error:
                ex._write_json(
                    {"error": migration_error, "retryable": True},
                    status=HTTPStatus.SERVICE_UNAVAILABLE,
                    headers={"X-UCloud-Sandbox-Retryable": "true"},
                )
                return None
        current = routing.get_sandbox_readonly(sandbox_id)
        if current is None:
            ex._write_json({"deleted": None})
            return None
        route = current
        if route.worker_state == "detaching":
            detached, error_message = finish(route)
            if detached is None:
                ex._write_json(
                    {
                        "error": error_message or "worker detach is incomplete",
                        "retryable": True,
                    },
                    status=HTTPStatus.SERVICE_UNAVAILABLE,
                    headers={"X-UCloud-Sandbox-Retryable": "true"},
                )
                return None
            route = detached
        if route.worker_state != "detached":
            return route
        route = routing.prepare_sandbox_delete(sandbox_id) or route
        removed = routing.delete_sandbox_if_current(
            sandbox_id,
            generation=route.generation,
            delete_operation_id=route.delete_operation_id,
        )
        if removed is not None:
            self.registry_refs.release_route_reference(removed)
        ex._write_json({"deleted": removed.to_dict() if removed is not None else None})
        return None

    def serve_cached_job_status(
        self,
        ex: Any,
        route: SandboxRoute,
        http_route: SandboxHttpRoute | None,
        *,
        missing_status: HTTPStatus | None = None,
    ) -> bool:
        cached = cached_job_status_response(
            self._routing(ex),
            route,
            http_route,
            wait_ms=job_read_wait_ms(http_route, ex.path),
            missing_status=missing_status,
        )
        if cached is None:
            return False
        ex._send_proxied_response(cached)
        return True

    def serve_cached_job_logs(
        self,
        ex: Any,
        route: SandboxRoute,
        http_route: SandboxHttpRoute | None,
    ) -> bool:
        cached = cached_job_logs_response(
            self._routing(ex),
            route,
            http_route,
            ex.path,
            wait_ms=job_read_wait_ms(http_route, ex.path),
        )
        if cached is None:
            return False
        ex._send_proxied_response(cached)
        return True

    def defer_job_read(
        self,
        ex: Any,
        route: SandboxRoute,
        http_route: SandboxHttpRoute | None,
        wait_ms: int,
    ) -> bool:
        if ex.async_responses is None or (
            ex.headers.get("Transfer-Encoding")
            or ex.headers.get("Content-Length", "0") != "0"
        ):
            return False
        routing_store, path = self._routing(ex), ex.path

        def project(status, headers, body):
            response = ProxiedResponse(status, headers, body)
            try:
                projected = project_job_response(
                    routing_store,
                    route,
                    http_route,
                    path,
                    response,
                    wait_ms=wait_ms,
                )
            except sqlite3.DatabaseError:
                return (
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"Content-Type": "application/json"},
                    b'{"error":"routing state unavailable","retryable":true}',
                )
            if projected is None:
                return status, headers, body
            return projected.status, projected.headers, projected.body

        try:
            proxied = ex._build_proxy_request(route.node_url, path, method="GET")
            ex.server.defer_proxy_response(
                ex.request,
                url=proxied.full_url,
                headers=node_request_headers(proxied),
                trace_headers=ex.telemetry.current_trace_headers(),
                telemetry=ex.telemetry,
                method="GET",
                event_poll=False,
                timeout=job_read_timeout_seconds(wait_ms),
                held_read=True,
                project=project,
            )
        except (OSError, error.URLError, RuntimeError) as exc:
            ex._send_proxied_response(node_transport_error_response(exc))
            return True
        ex.close_connection = True
        return True

    def perform_implicit_wake(
        self,
        ex: Any,
        route: SandboxRoute,
        *,
        commit_lifecycle: Callable[..., SandboxRoute | None] | None = None,
    ) -> SandboxRoute | None:
        commit_fn = commit_lifecycle or (
            lambda r, a, resp: self.commit_lifecycle_response(ex, r, a, resp)
        )
        wake_headers = {"Content-Type": "application/json"}
        if route.node_epoch:
            wake_headers["X-UCloud-Expected-Node-Epoch"] = route.node_epoch
        response = ex._proxy_request(
            route.node_url,
            f"/v1/sandboxes/{quote(route.sandbox_id, safe='')}/wake",
            method="POST",
            body=json.dumps(
                {
                    "generation": route.generation,
                    "operation_id": f"activity-wake:{uuid4().hex}",
                },
                separators=(",", ":"),
            ).encode("utf-8"),
            extra_headers=wake_headers,
        )
        if response.status < 300:
            return commit_fn(route, "wake", response)
        if str(response.json().get("lifecycle_state") or "").lower() == "parked":
            rolled_back = self._routing(ex).set_sandbox_state_if_current(
                route,
                expected_states={"waking"},
                state="parked",
            )
            if rolled_back is not None:
                self.cache_parked_job(ex, rolled_back, response.json().get("sandbox"))
        if response.transport_error_kind:
            ex._write_json(
                {
                    "error": "sandbox wake is unavailable; requested operation has not started",
                    "error_code": "node_restore_busy",
                    "cause_code": response.json().get("code", "node_transport_error"),
                    "retryable": True,
                },
                status=HTTPStatus.SERVICE_UNAVAILABLE,
                headers={"Retry-After": "1", "X-UCloud-Sandbox-Retryable": "true"},
            )
            return None
        ex._send_proxied_response(response)
        return None

    def serve_cached_transition_job_read(
        self,
        ex: Any,
        route: SandboxRoute,
        http_route: SandboxHttpRoute | None,
        response: ProxiedResponse,
    ) -> bool:
        if not 400 <= response.status < 500:
            return False
        cached = project_job_response(
            self._routing(ex),
            route,
            http_route,
            ex.path,
            response,
            wait_ms=job_read_wait_ms(http_route, ex.path),
        )
        if cached is None:
            return False
        ex._send_proxied_response(cached)
        return True

    def record_successful_sandbox_proxy_state(
        self,
        ex: Any,
        route: SandboxRoute,
        http_route: SandboxHttpRoute | None,
        response: ProxiedResponse,
    ) -> bool:
        if http_route is None or not 200 <= response.status < 300:
            return True
        if http_route.action in {"job_create", "job_status", "job_signal", "job_logs"}:
            invalid = record_job_response(self._routing(ex), route, http_route, response)
            if invalid is not None:
                ex._send_proxied_response(invalid)
                return False
        return True

    def handle_lifecycle_proxy_response(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
        response: ProxiedResponse,
        *,
        record_program_transition: Callable[..., tuple[ProgramRequestState | None, bool]] | None = None,
        commit_lifecycle: Callable[..., SandboxRoute | None] | None = None,
        record_completed: Callable[..., None] | None = None,
    ) -> SandboxRoute | None:
        record_transition = record_program_transition or (
            lambda r, p, **kw: self.record_program_request_transition(ex, r, p, **kw)
        )
        commit_fn = commit_lifecycle or (
            lambda r, a, resp, *, lifecycle_payload=None: self.commit_lifecycle_response(
                ex, r, a, resp, lifecycle_payload=lifecycle_payload
            )
        )
        record_done = record_completed or (
            lambda r, a, p: self.record_completed_program_lifecycle(ex, r, a, p)
        )
        if response.status >= 300:
            if action == "park" and response.status == HTTPStatus.CONFLICT:
                try:
                    deferred = response.json()
                except (TypeError, ValueError):
                    deferred = {}
                if (
                    isinstance(deferred, dict)
                    and deferred.get("error_code") == "park_deferred"
                    and deferred.get("retryable") is True
                ):
                    return route
            if action == "wake":
                try:
                    failed_state = str(
                        response.json().get("lifecycle_state") or ""
                    ).lower()
                except (TypeError, ValueError, json.JSONDecodeError):
                    failed_state = ""
                if failed_state == "parked":
                    rolled_back = self._routing(ex).set_sandbox_state_if_current(
                        route,
                        expected_states={"waking"},
                        state="parked",
                    )
                    if rolled_back is not None:
                        route = rolled_back
                        self.cache_parked_job(ex, route, response.json().get("sandbox"))
            record_transition(
                route,
                payload,
                state=("waking" if action == "wake" else "model_wait"),
                last_error=lifecycle_proxy_error(response),
            )
            return route
        if not 200 <= response.status < 300:
            return route
        updated = commit_fn(
            route,
            action,
            response,
            lifecycle_payload=payload if action == "wake" else None,
        )
        if updated is None:
            return None
        if action != "wake":
            record_done(updated, action, payload)
        return updated

    def commit_lifecycle_response(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        response: ProxiedResponse,
        *,
        lifecycle_payload: dict[str, Any] | None = None,
        record_completed: Callable[..., None] | None = None,
    ) -> SandboxRoute | None:
        record_done = record_completed or (
            lambda r, a, p, *, committed=None: self.record_completed_program_lifecycle(
                ex, r, a, p, committed=committed
            )
        )
        commit = LifecycleCommitter(
            self._routing(ex),
            heartbeat=lambda job_id: ex._heartbeat_for_route(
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
        try:
            try:
                receipt = response.json()
            except (ValueError, TypeError) as exc:
                raise InvalidLifecycleReceipt(
                    "invalid node lifecycle response: expected JSON object"
                ) from exc
            if not isinstance(receipt, dict):
                raise InvalidLifecycleReceipt(
                    "invalid node lifecycle response: expected JSON object"
                )
            if action == "wake":
                outcome = commit.wake(
                    route,
                    receipt,
                    program_transition=(
                        self.program_request_transition_args(
                            ex,
                            route,
                            lifecycle_payload,
                            state="acting",
                            clear_error=True,
                        )
                        if lifecycle_payload is not None
                        else None
                    ),
                )
            else:
                outcome = commit.park(route, receipt)
        except InvalidLifecycleReceipt as exc:
            ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_GATEWAY)
            return None
        except LifecycleRouteChanged as exc:
            ex._write_json(
                {"error": str(exc), "retryable": True},
                status=HTTPStatus.SERVICE_UNAVAILABLE,
                headers={"X-UCloud-Sandbox-Retryable": "true"},
            )
            return None
        except RegistryImageReferenceUnavailable as exc:
            ex._write_registry_lease_unavailable(exc)
            return None
        if action != "wake":
            self.cache_parked_job(ex, outcome.route, receipt.get("sandbox"))
        if action == "wake" and lifecycle_payload is not None:
            record_done(
                outcome.route,
                action,
                lifecycle_payload,
                committed=outcome.program_transition,
            )
        return outcome.route

    def cache_parked_job(
        self,
        ex: Any,
        route: SandboxRoute,
        sandbox_record: object,
    ) -> None:
        cache_parked_job(self._routing(ex), route, sandbox_record)

    def record_completed_program_lifecycle(
        self,
        ex: Any,
        route: SandboxRoute,
        action: str,
        payload: dict[str, Any],
        *,
        committed=None,
        record_program_transition: Callable[..., tuple[ProgramRequestState | None, bool]] | None = None,
    ) -> None:
        record_transition = record_program_transition or (
            lambda r, p, **kw: self.record_program_request_transition(ex, r, p, **kw)
        )
        metrics = self._metrics(ex)
        if not payload.get("request_id"):
            return
        if action == "park":
            record_transition(
                route,
                payload,
                state="model_wait",
                parked_at=utc_now().isoformat(),
                clear_error=True,
            )
            return
        if committed is None:
            _program, changed = record_transition(
                route, payload, state="acting", clear_error=True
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

    def commit_successful_worker_delete(
        self,
        ex: Any,
        route: SandboxRoute,
        response: ProxiedResponse,
    ) -> bool:
        deleted = response.json().get("deleted")
        response_generation = record_generation(deleted)
        if (
            isinstance(deleted, dict)
            and response_generation is not None
            and response_generation != route.generation
        ):
            ex._write_json(
                {
                    "error": "node delete response confirmed a different generation",
                    "retryable": True,
                },
                status=HTTPStatus.BAD_GATEWAY,
            )
            return False
        removed = self._routing(ex).delete_sandbox_if_current(
            route.sandbox_id,
            generation=route.generation,
            delete_operation_id=route.delete_operation_id,
        )
        if removed is not None:
            self.registry_refs.release_route_reference(removed)
        return True

    def program_request_transition_args(
        self,
        ex: Any,
        route: SandboxRoute,
        lifecycle_payload: dict[str, Any],
        *,
        state: str,
        parked_at: str | None = None,
        response_ready: bool = False,
        last_error: str = "",
        clear_error: bool = False,
    ) -> dict[str, Any] | None:
        return build_program_request_transition_args(
            route,
            lifecycle_payload,
            state=state,
            now_iso=utc_now().isoformat(),
            warm_observation=getattr(ex, "_warm_program_wake_observation", None),
            parked_at=parked_at,
            response_ready=response_ready,
            last_error=last_error,
            clear_error=clear_error,
        )

    def record_program_request_transition(
        self,
        ex: Any,
        route: SandboxRoute,
        lifecycle_payload: dict[str, Any],
        *,
        state: str,
        parked_at: str | None = None,
        response_ready: bool = False,
        last_error: str = "",
        clear_error: bool = False,
    ) -> tuple[ProgramRequestState | None, bool]:
        args = self.program_request_transition_args(
            ex,
            route,
            lifecycle_payload,
            state=state,
            parked_at=parked_at,
            response_ready=response_ready,
            last_error=last_error,
            clear_error=clear_error,
        )
        if args is None:
            return None, False
        metrics = self._metrics(ex)
        try:
            program, changed = self._routing(
                ex
            ).upsert_program_request_transition_with_change(route, **args)
        except (OSError, sqlite3.Error, ValueError, SandboxRouteConflictError) as exc:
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
        response = ex._proxy_request(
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
        response = ex._proxy_request(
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
        if not sandbox_record_matches_route(
            record, route, SandboxSpec.from_dict(route.spec)
        ):
            return None
        self.cache_parked_job(ex, route, record)
        return route_with_sandbox_record(route, record)

    def wake_admission(self, ex: Any) -> WakeAdmission:
        return WakeAdmission(
            self._routing(ex),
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
            self._routing(ex).path, owner=route.job_id
        ).reserve(ex, route)

    def reserve_local_wake_batch(self, ex: Any, batch: list[tuple[Any, SandboxRoute, Any]]):
        decisions = self.wake_admission(ex).reserve_batch(
            [route for _, route, _ in batch]
        )
        return [decision.route for decision in decisions]

    def wake_placement(
        self,
        ex: Any,
        *,
        select_destination: Callable[..., NodeHeartbeat | None] | None = None,
        finish_detach: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]] | None = None,
        advance_migration: Callable[..., Any] | None = None,
        refresh_capacity: Callable[[SandboxRoute], None] | None = None,
        reserve_local: Callable[[SandboxRoute], Any] | None = None,
    ) -> WakePlacement:
        choose_dest = select_destination or (
            lambda route: self.migrations.select_destination(
                ex, route, requested_node_id="", require_active_resources=True
            )
        )
        finish = finish_detach or (
            lambda route: self.migrations.finish_sandbox_detach(ex, route)
        )
        advance_mig = advance_migration or (
            lambda migration, **kw: self.migrations.prepare_and_advance(ex, migration, **kw)
        )
        refresh_cap = refresh_capacity or (
            lambda route: self.refresh_wake_capacity(ex, route)
        )
        reserve = reserve_local or (lambda route: self.reserve_local_wake(ex, route))
        return WakePlacement(
            self._routing(ex),
            self.wake_admission(ex),
            WakePlacementPorts(
                owner=lambda job_id: ex._heartbeat_for_route(job_id=job_id),
                occupants=self.placement.routes_for_node,
                destination=choose_dest,
                reserve_local=reserve,
                finish_detach=finish,
                advance_migration=advance_mig,
                refresh_capacity=refresh_cap,
                publish=lambda route: self.request_wake_publication(ex, route),
                decode_publication=lambda route, payload: self.decode_wake_publication(
                    ex, route, payload
                ),
                atomic=self.placement.atomic,
            ),
        )

    def write_wake_unavailable(self, ex: Any, outcome: WakeUnavailable) -> None:
        if outcome.missing_sandbox_id:
            self.write_missing_sandbox_route(ex, outcome.missing_sandbox_id)
            return
        payload, headers = build_wake_unavailable_response(outcome)
        ex._write_json(
            payload,
            status=HTTPStatus.SERVICE_UNAVAILABLE,
            headers=headers,
        )
