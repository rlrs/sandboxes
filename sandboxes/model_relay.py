from __future__ import annotations

import asyncio
import base64
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import fcntl
import hashlib
import ipaddress
import json
import logging
import os
import re
import socket
import struct
import termios
from typing import Any, Awaitable, Callable, TYPE_CHECKING, TypeVar

from opentelemetry.trace import SpanKind

from .deployment import service_health
from .shared_control.model import DatabaseAdmissionUnavailable, cancel_until_done
from .telemetry import Telemetry, trace_id_hex


if TYPE_CHECKING:
    from fastapi import FastAPI
    from .shared_control.relay import PostgresRelayState

try:
    from fastapi import Request
    from starlette.responses import Response
except ImportError:  # pragma: no cover - bare-wheel worker/builder installs
    Request = Any  # type: ignore[assignment,misc]
    Response = Any  # type: ignore[assignment,misc]


JsonObject = dict[str, Any]
LOGGER = logging.getLogger(__name__)
ROLLOUT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
WORKER_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:@-]{0,127}$")
REGISTRATION_TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:@/-]{0,127}$")
SANDBOX_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
AGENT_LIFECYCLE_METADATA_KEY = "_ucloud_agent_lifecycle"
MANAGED_AGENT_LIFECYCLE = "managed-process-v1"
DEFAULT_RELAY_REQUEST_TIMEOUT_SECONDS = 3600.0
DEFAULT_WORKER_POLL_TIMEOUT_SECONDS = 30.0
DEFAULT_WORKER_LEASE_SECONDS = 600.0
DEFAULT_MAINTENANCE_INTERVAL_SECONDS = 1.0
DEFAULT_COMPLETED_REQUEST_RETENTION_SECONDS = 3600.0
DEFAULT_WORKER_RETENTION_SECONDS = 3600.0
MAX_TRANSIENT_WORKER_DELIVERIES = 3
MAX_RELAY_BODY_BYTES = 32 * 1024**2
MAX_WORKER_RESPONSE_BYTES = 32 * 1024**2
# Base64 expands worker response bodies by 4/3 inside the JSON control API.
MAX_WORKER_CONTROL_BODY_BYTES = 48 * 1024**2
RELAY_TOKEN_HEADER = "X-UCloud-Relay-Token"
RELAY_REQUEST_ID_HEADER = "X-UCloud-Relay-Request-Id"
TUNNEL_HTTP_METHODS = frozenset(
    {"DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"}
)
_DISABLED_TELEMETRY = Telemetry.disabled("model-relay")
RELAY_POSTGRES_REQUIRED = (
    "Model relay requires PostgreSQL; configure relay_postgres. See docs/architecture.md."
)
_BLOCKED_FORWARD_HEADERS = frozenset({
    "connection", "content-length", "forwarded", "host", "job-id",
    "proxy-authorization", "transfer-encoding", RELAY_TOKEN_HEADER.lower(),
    RELAY_REQUEST_ID_HEADER.lower(), "x-real-ip", "x-ucloud-sandbox-token",
})
_BLOCKED_RESPONSE_HEADERS = frozenset({
    "connection", "content-length", "proxy-authenticate",
    "proxy-authorization", "transfer-encoding",
})
_RETRYABLE_ERROR_MARKERS = (
    "server disconnected", "connection reset", "connection closed",
    "connection refused", "temporarily unavailable", "timed out",
    "timeout", "unexpected eof", "remote protocol error",
)

_TransitionResult = TypeVar("_TransitionResult")


class RelayHttpError(Exception):
    """HTTP error raised by relay validation or durable authority."""

    def __init__(
        self, status_code: int, text: str = "", *, headers: dict[str, str] | None = None
    ) -> None:
        super().__init__(text)
        self.status_code = status_code
        self.text = text
        self.headers = dict(headers) if headers else {}


class _CallerDisconnected(Exception):
    """Raised when an HTTP caller drops its TCP connection during a model wait."""


async def _finish_before_cancellation(
    awaitable: Awaitable[_TransitionResult],
    *,
    publish: Callable[[_TransitionResult], None] | None = None,
) -> _TransitionResult:
    """Finish a transition and its publication before propagating cancellation."""
    transition = asyncio.ensure_future(awaitable)
    cancellation: asyncio.CancelledError | None = None
    while not transition.done():
        try:
            await asyncio.shield(transition)
        except asyncio.CancelledError as exc:
            cancellation = exc
    result = transition.result()
    if publish is not None:
        publish(result)
    if cancellation is not None:
        raise cancellation
    return result


@dataclass
class RelayWorkerResponse:
    status: int
    body: object
    headers: dict[str, str] = field(default_factory=dict)


class RelayLifecycleDeferred(Exception):
    """An identified retry releases its durable claim until the given delay."""

    def __init__(self, seconds: float):
        super().__init__("lifecycle deferred")
        self.seconds = max(0.05, min(30.0, seconds))


class RelayCallerUnavailable(Exception):
    """The gateway definitively rejected this sandbox incarnation's wake."""

    def __init__(self, status: int) -> None:
        self.status = status
        super().__init__(f"sandbox lifecycle is unavailable (HTTP {status})")


@dataclass
class RelayRequest:
    request_id: str
    rollout_id: str
    registration_token: str
    endpoint: str
    method: str
    body: JsonObject | None
    headers: dict[str, str]
    created_at: float
    future: asyncio.Future[RelayWorkerResponse]
    expires_at: float | None = None
    payload_bytes: int = 0
    delivered_at: float | None = None
    first_delivered_at: float | None = None
    lease_id: str | None = None
    lease_expires_at: float | None = None
    leased_by: str | None = None
    delivery_count: int = 0
    state: str = "pending"
    idempotency_key: str | None = None
    request_digest: str = ""
    sandbox_id: str | None = None
    sandbox_generation: int | None = None
    completed_at: float | None = None
    completed_response: RelayWorkerResponse | None = None
    completed_bytes: int = 0
    wake_notified_at: float | None = None
    reattachable: bool = False
    delivery_pending: bool = False
    # A direct private caller on a node that pauses and thaws its own model
    # waits: wake only if unacknowledged.
    local_wait: bool = False
    durable_lifecycle: bool = True

    def envelope(self) -> JsonObject:
        if self.body is None:
            raise RuntimeError("completed relay requests cannot be delivered")
        return {
            "request_id": self.request_id, "rollout_id": self.rollout_id,
            "registration_token": self.registration_token, "endpoint": self.endpoint,
            "method": self.method, "headers": dict(self.headers), "body": self.body,
            "created_at": self.created_at, "expires_at": self.expires_at,
            "delivered_at": self.delivered_at, "first_delivered_at": self.first_delivered_at,
            "lease_id": self.lease_id, "lease_expires_at": self.lease_expires_at,
            "leased_by": self.leased_by, "delivery_count": self.delivery_count,
            "idempotency_key": self.idempotency_key, "sandbox_id": self.sandbox_id,
            "sandbox_generation": self.sandbox_generation, "reattachable": self.reattachable,
            "accepted_notified_at": None, "parked_transport_epoch": None,
        }


@dataclass(frozen=True)
class RelayRespondResult:
    request: RelayRequest
    duplicate: bool = False


@dataclass(frozen=True)
class _RelayAppSettings:
    state: PostgresRelayState
    telemetry: Telemetry
    sandbox_token: str | None
    worker_token: str | None
    poll_timeout: float
    request_timeout: float
    lease_seconds: float
    defer_delivery: bool
    callers: set[asyncio.Task] = field(default_factory=set)


class _RelayTelemetryMiddleware:
    """Record server request spans and propagate trace headers on ASGI responses."""

    def __init__(self, app: Any, telemetry: Telemetry) -> None:
        self.app, self.telemetry = app, telemetry

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        method, path = str(scope.get("method") or "GET"), str(scope.get("path") or "/")
        req_headers = {k.decode("latin-1"): v.decode("latin-1") for k, v in scope.get("headers") or ()}
        with self.telemetry.span(
            f"{method} {path}",
            kind=SpanKind.SERVER,
            attributes={"http.request.method": method, "http.route": path, "url.path": path},
            parent_context=self.telemetry.extracted_context(req_headers),
            metric_operation="http.server.request",
        ) as span:

            async def send_with_telemetry(message: dict[str, Any]) -> None:
                if message.get("type") == "http.response.start":
                    route_path = getattr(scope.get("route"), "path", None)
                    if route_path:
                        span.set_attribute("http.route", route_path)
                    rollout_id = (scope.get("path_params") or {}).get("rollout_id")
                    if rollout_id:
                        span.set_attribute("relay.rollout.id", str(rollout_id)[:256])
                    status = int(message["status"])
                    span.set_attribute("http.response.status_code", status)
                    if status >= 500:
                        span.status = "error"
                    injected: dict[str, str] = {}
                    self.telemetry.inject(injected)
                    if trace_id := trace_id_hex():
                        injected["X-Trace-Id"] = trace_id
                    if injected:
                        raw_headers = list(message.get("headers") or ())
                        raw_headers.extend((k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in injected.items())
                        message = {**message, "headers": raw_headers}
                await send(message)

            await self.app(scope, receive, send_with_telemetry)


def relay_uvicorn_config(
    app: Any, *, host: str = "127.0.0.1", port: int = 0, keepalive_timeout: int = 5
) -> Any:
    """Build a uvicorn Config that exposes TCP transports for local-wait ACK probes."""
    import uvicorn
    from uvicorn.protocols.http.h11_impl import H11Protocol

    class _RelayH11Protocol(H11Protocol):
        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            super().connection_made(transport)
            downstream = self.app

            async def _with_transport(scope: dict[str, Any], receive: Any, send: Any) -> None:
                scope["transport"] = transport
                await downstream(scope, receive, send)

            self.app = _with_transport

    # Keep-alive only covers idle sockets. A long poll or a peer that stops
    # reading a response can otherwise hold SIGTERM ahead of lifespan cleanup
    # indefinitely. This grace period only starts when the server stops.
    return uvicorn.Config(
        app, host=host, port=port, http=_RelayH11Protocol,
        timeout_keep_alive=keepalive_timeout, timeout_graceful_shutdown=5,
        access_log=False,
    )


def create_model_relay_app(
    *,
    sandbox_bearer_token: str | None = None,
    worker_bearer_token: str | None = None,
    request_timeout_seconds: float = DEFAULT_RELAY_REQUEST_TIMEOUT_SECONDS,
    worker_poll_timeout_seconds: float = DEFAULT_WORKER_POLL_TIMEOUT_SECONDS,
    worker_lease_seconds: float = DEFAULT_WORKER_LEASE_SECONDS,
    maintenance_interval_seconds: float = DEFAULT_MAINTENANCE_INTERVAL_SECONDS,
    completed_request_retention_seconds: float = DEFAULT_COMPLETED_REQUEST_RETENTION_SECONDS,
    worker_retention_seconds: float = DEFAULT_WORKER_RETENTION_SECONDS,
    postgres_store=None,
    postgres_storage_budget_bytes: int = 64 * 1024**3,
    result_notifier: Callable[[RelayRequest], Awaitable[str | None]] | None = None,
    unavailable_callers: Callable[[set[tuple[str, int]]], Awaitable[dict[tuple[str, int], str]]] | None = None,
    telemetry: Telemetry | None = None,
    stop_wakes: Callable[[], None] | None = None,
    on_shutdown: Callable[[], Awaitable[None]] | None = None,
) -> FastAPI:
    from fastapi import APIRouter, Depends, FastAPI
    from fastapi.responses import JSONResponse, PlainTextResponse

    if postgres_store is None:
        raise ValueError(RELAY_POSTGRES_REQUIRED)
    resolved_telemetry = telemetry or Telemetry.disabled("model-relay")
    from .shared_control.relay import PostgresRelayState

    state = PostgresRelayState(
        postgres_store,
        telemetry=resolved_telemetry,
        request_timeout_seconds=request_timeout_seconds,
        completed_request_retention_seconds=completed_request_retention_seconds,
        worker_retention_seconds=worker_retention_seconds,
        storage_budget_bytes=postgres_storage_budget_bytes,
        result_notifier=result_notifier,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if resolved_telemetry.enabled:
            resolved_telemetry.observe_event_loop_lag(asyncio.get_running_loop(), "relay")
        await state.open()
        task = asyncio.create_task(
            _model_relay_maintenance_loop(state, max(0.01, maintenance_interval_seconds), unavailable_callers)
        )
        try:
            yield
        finally:
            try:
                # A consumed cancel would leave the loop sleeping between passes.
                await cancel_until_done(task)
                # Uvicorn cancels outstanding requests at the drain deadline
                # and starts lifespan shutdown without awaiting their cleanup.
                # Let callers persist their retry identities before closing PG.
                if callers := _app.state.relay.callers:
                    _, pending = await asyncio.wait(callers, timeout=10)
                    if pending:
                        LOGGER.warning("Relay shutdown still has %d unfinished callers", len(pending))
            finally:
                try:
                    # Wake HTTP attempts are shielded from ordinary caller
                    # cancellation. Interrupt them before joining dispatchers.
                    if stop_wakes is not None:
                        stop_wakes()
                    await state.aclose()
                finally:
                    if on_shutdown is not None:
                        await on_shutdown()

    app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None, lifespan=lifespan)
    app.state.relay = _RelayAppSettings(
        state=state, telemetry=resolved_telemetry,
        sandbox_token=sandbox_bearer_token, worker_token=worker_bearer_token,
        poll_timeout=worker_poll_timeout_seconds, request_timeout=request_timeout_seconds,
        lease_seconds=worker_lease_seconds, defer_delivery=result_notifier is not None,
    )
    app.state.relay_state = state
    if resolved_telemetry.enabled:
        app.add_middleware(_RelayTelemetryMiddleware, telemetry=resolved_telemetry)

    @app.exception_handler(RelayHttpError)
    async def _handle_relay_http_error(_request: Request, exc: RelayHttpError) -> PlainTextResponse:
        return PlainTextResponse(exc.text, status_code=exc.status_code, headers=exc.headers)

    @app.exception_handler(DatabaseAdmissionUnavailable)
    async def _handle_database_admission(request: Request, exc: DatabaseAdmissionUnavailable) -> JSONResponse:
        # These control operations either have not entered their transaction or retry
        # an identical fenced response. A model/tunnel call can already have enqueued
        # work before a later transaction fails; admission failure cannot prove retry safety.
        if request.scope.get("endpoint") not in _ADMISSION_SAFE_HANDLERS:
            raise exc
        return JSONResponse(
            {"error": "relay database admission is temporarily unavailable",
             "error_code": "relay_database_busy", "retryable": True},
            status_code=503,
            headers={"Retry-After": "1", "X-UCloud-Retryable": "true"},
        )

    app.add_api_route("/healthz", healthz, methods=["GET"])
    worker = APIRouter(dependencies=[Depends(_require_worker_token)])
    worker.add_api_route("/v1/relay/stats", relay_stats, methods=["GET"])
    worker.add_api_route("/v1/relay/rollouts", list_rollouts, methods=["GET"])
    worker.add_api_route("/v1/relay/rollouts", register_rollout, methods=["POST"])
    worker.add_api_route("/v1/relay/rollouts/{rollout_id}", unregister_rollout, methods=["DELETE"])
    worker.add_api_route("/worker/heartbeat", worker_heartbeat, methods=["POST"])
    worker.add_api_route("/worker/poll", worker_poll, methods=["GET"])
    worker.add_api_route("/worker/renew", worker_renew, methods=["POST"])
    worker.add_api_route("/worker/respond", worker_respond, methods=["POST"])
    worker.add_api_route("/worker/error", worker_error, methods=["POST"])
    app.include_router(worker)

    app.add_api_route("/rollouts/{rollout_id}/v1/chat/completions", openai_chat_completions, methods=["POST"])
    app.add_api_route("/rollouts/{rollout_id}/v1/responses", openai_responses, methods=["POST"])
    tunnel_methods = sorted(TUNNEL_HTTP_METHODS)
    for path in (
        "/tunnels/{rollout_id}/_relay/{registration_token}",
        "/tunnels/{rollout_id}/_relay/{registration_token}/{tunnel_path:path}",
        "/tunnels/{rollout_id}",
        "/tunnels/{rollout_id}/{tunnel_path:path}",
    ):
        app.add_api_route(path, tunnel_http_proxy, methods=tunnel_methods)
    return app


async def _model_relay_maintenance_loop(
    state: PostgresRelayState,
    interval_seconds: float,
    unavailable_callers: Callable[[set[tuple[str, int]]], Awaitable[dict[tuple[str, int], str]]] | None = None,
) -> None:
    while True:
        try:
            await state.maintain()
            if unavailable_callers is not None:
                candidates = await state.pending_caller_incarnations()
                if candidates:
                    await state.reconcile_unavailable_callers(await unavailable_callers(candidates))
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.exception("model relay background maintenance failed")
        await asyncio.sleep(interval_seconds)


async def healthz() -> JsonObject:
    return service_health("model-relay")


async def relay_stats(request: Request) -> JsonObject:
    return await _state(request).stats()


async def list_rollouts(request: Request) -> JsonObject:
    return {"rollouts": await _state(request).list_rollouts()}


async def register_rollout(request: Request) -> Response:
    from fastapi.responses import JSONResponse

    payload = await _json_object(request)
    metadata = payload.get("metadata")
    if metadata is not None and not isinstance(metadata, dict):
        raise RelayHttpError(400, "metadata must be a JSON object")
    record = await _state(request).register_rollout(str(payload.get("rollout_id") or ""), metadata)
    return JSONResponse({"ok": True, "rollout": record}, status_code=201)


async def unregister_rollout(request: Request) -> JsonObject:
    payload = await _json_object(request)
    rollout_id = str(request.path_params.get("rollout_id") or "")
    existed = await _state(request).unregister_rollout(
        rollout_id, registration_token=_require_registration_token(payload.get("registration_token"))
    )
    return {"ok": True, "rollout_id": rollout_id, "existed": existed}


async def worker_poll(request: Request) -> JsonObject:
    settings = _settings(request)
    worker_id = request.query_params.get("worker_id") or None
    if worker_id is not None:
        validate_worker_id(worker_id)
    relay_requests = await _state(request).poll(
        rollout_id=str(request.query_params.get("rollout_id") or ""),
        registration_token=_require_registration_token(request.query_params.get("registration_token")),
        timeout_seconds=_float_query(request, "timeout_seconds", default=settings.poll_timeout),
        limit=_int_query(request, "limit", default=1, minimum=1, maximum=256),
        lease_seconds=_float_query(request, "lease_seconds", default=settings.lease_seconds),
        worker_id=worker_id,
    )
    return {"requests": [relay_request.envelope() for relay_request in relay_requests]}


async def worker_heartbeat(request: Request) -> JsonObject:
    payload = await _json_object(request)
    metadata = payload.get("metadata")
    if metadata is not None and not isinstance(metadata, dict):
        raise RelayHttpError(400, "metadata must be a JSON object")
    record = await _state(request).record_worker_heartbeat(
        rollout_id=str(payload.get("rollout_id") or ""),
        registration_token=_require_registration_token(payload.get("registration_token")),
        worker_id=str(payload.get("worker_id") or ""),
        metadata=metadata,
    )
    return {"ok": True, "worker": record}


async def worker_renew(request: Request) -> JsonObject:
    payload = await _json_object(request)
    request_id = _require_nonempty_field(payload, "request_id")
    lease_id = _require_nonempty_field(payload, "lease_id")
    registration_token = _require_registration_token(payload.get("registration_token"))
    raw_lease = payload.get("lease_seconds")
    try:
        lease_seconds = _settings(request).lease_seconds if raw_lease is None else float(raw_lease)
    except (TypeError, ValueError) as exc:
        raise RelayHttpError(400, "lease_seconds must be a number") from exc
    worker_id = payload.get("worker_id")
    renewed = await _state(request).renew_lease(
        request_id=request_id, registration_token=registration_token,
        lease_id=lease_id, lease_seconds=lease_seconds,
        worker_id=str(worker_id) if worker_id else None,
    )
    return {"ok": True, "request": renewed.envelope()}


async def worker_respond(request: Request) -> JsonObject:
    payload = await _json_object(request, max_bytes=MAX_WORKER_CONTROL_BODY_BYTES)
    registration_token = _require_registration_token(payload.get("registration_token"))
    request_id = _require_nonempty_field(payload, "request_id")
    try:
        body = _decoded_body(payload["body"])
    except (KeyError, ValueError) as exc:
        raise RelayHttpError(400, "worker response body is invalid") from exc
    if isinstance(body, bytes) and len(body) > MAX_WORKER_RESPONSE_BYTES:
        raise RelayHttpError(
            413, f"Maximum request body size {MAX_WORKER_RESPONSE_BYTES} exceeded, actual body size {len(body)}"
        )
    result = await _state(request).respond(
        request_id=request_id, registration_token=registration_token,
        lease_id=str(payload.get("lease_id") or ""),
        response=RelayWorkerResponse(
            status=_status_code(payload.get("status"), default=200),
            body=body, headers=_string_mapping(payload.get("headers")),
        ),
        defer_delivery=_settings(request).defer_delivery,
    )
    return _worker_completion_payload(result)


async def worker_error(request: Request) -> JsonObject:
    payload = await _json_object(request)
    registration_token = _require_registration_token(payload.get("registration_token"))
    request_id = _require_nonempty_field(payload, "request_id")
    lease_id = str(payload.get("lease_id") or "")
    status = _status_code(payload.get("status"), default=502)
    message = str(payload.get("error") or "worker error")
    explicit_retryable = payload.get("retryable")
    retryable = explicit_retryable if isinstance(explicit_retryable, bool) else _worker_error_is_retryable(status, message)
    if retryable:
        retried = await _state(request).retry_worker_failure(
            request_id=request_id, registration_token=registration_token, lease_id=lease_id,
        )
        if retried is not None:
            return {"ok": True, "request_id": retried.request_id, "retried": True, "delivery_count": retried.delivery_count}
    result = await _state(request).respond(
        request_id=request_id, registration_token=registration_token, lease_id=lease_id,
        response=RelayWorkerResponse(status=status, body=_openai_error(message, "relay_worker_error")),
        error=True, defer_delivery=_settings(request).defer_delivery,
    )
    return _worker_completion_payload(result)


def _worker_completion_payload(result: RelayRespondResult) -> JsonObject:
    # Result and delivery obligation already committed atomically. The durable
    # dispatcher owns wake retries independently of this inference-worker socket.
    return {
        "ok": True, "request_id": result.request.request_id,
        "duplicate": result.duplicate, "committed": True,
        "delivery_status": "pending" if result.request.delivery_pending else "released",
    }


def _worker_error_is_retryable(status: int, message: str) -> bool:
    """Classify transport/provider failures that should release their lease."""
    if status in {408, 425, 429, 500, 502, 503, 504}:
        return True
    lowered = message.lower()
    return any(marker in lowered for marker in _RETRYABLE_ERROR_MARKERS)


async def openai_chat_completions(request: Request) -> Response:
    return await _openai_proxy(request, endpoint="/v1/chat/completions")


async def openai_responses(request: Request) -> Response:
    return await _openai_proxy(request, endpoint="/v1/responses")


async def _enqueue_and_wait(
    request: Request,
    *,
    rollout_id: str,
    endpoint: str,
    method: str,
    body: Any,
    body_bytes: bytes,
    openai_errors: bool,
    expected_registration_token: str | None = None,
) -> tuple[RelayRequest, RelayWorkerResponse]:
    explicit_request_id = request.headers.get(RELAY_REQUEST_ID_HEADER)
    relay_request = await _state(request).enqueue(
        rollout_id=rollout_id, endpoint=endpoint, method=method,
        body=body, headers=_forward_headers(request),
        idempotency_key=explicit_request_id or _implicit_idempotency_key(
            request, rollout_id=rollout_id, endpoint=endpoint, body_bytes=body_bytes
        ),
        defer_idempotency_until_disconnect=explicit_request_id is None,
        expected_registration_token=expected_registration_token,
        local_wait=_direct_caller(request),
    )
    response = await _wait_for_worker_response(request, relay_request, openai_errors=openai_errors)
    return relay_request, response


async def tunnel_http_proxy(request: Request) -> Response:
    from starlette.responses import Response

    if request.method not in TUNNEL_HTTP_METHODS:
        raise RelayHttpError(405, f"method {request.method} not allowed", headers={"Allow": ",".join(sorted(TUNNEL_HTTP_METHODS))})
    rollout_id = str(request.path_params.get("rollout_id") or "")
    validate_rollout_id(rollout_id)
    registration_token = request.path_params.get("registration_token")
    if registration_token is None:
        _require_bearer_token(request, _settings(request).sandbox_token)
    else:
        await _state(request).require_current_registration(rollout_id, str(registration_token))
    endpoint = _tunnel_endpoint(request)
    body_bytes = await _read_bounded_body(request, max_bytes=MAX_RELAY_BODY_BYTES)
    try:
        relay_request, response = await _enqueue_and_wait(
            request, rollout_id=rollout_id, endpoint=endpoint, method=request.method,
            body=body_bytes, body_bytes=body_bytes, openai_errors=False,
            expected_registration_token=registration_token,
        )
    except _CallerDisconnected:
        return Response(status_code=499)
    status, headers, body = _generic_parts(request, response)
    if relay_request.local_wait:
        return _deliver_local_wait(request, relay_request, status, headers, body)
    return Response(content=body, status_code=status, headers=headers)


async def _openai_proxy(request: Request, *, endpoint: str) -> Response:
    from fastapi.responses import JSONResponse
    from starlette.responses import Response

    _require_bearer_token(request, _settings(request).sandbox_token)
    payload = await _json_object(request)
    if payload.get("stream"):
        return JSONResponse(
            _openai_error("streaming model relay is not implemented yet", "relay_streaming_unsupported"),
            status_code=400,
        )
    rollout_id = str(request.path_params.get("rollout_id") or "")
    validate_rollout_id(rollout_id)
    body_bytes = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    try:
        relay_request, response = await _enqueue_and_wait(
            request, rollout_id=rollout_id, endpoint=endpoint, method="POST",
            body=payload, body_bytes=body_bytes, openai_errors=True,
        )
    except _CallerDisconnected:
        return Response(status_code=499)
    if isinstance(response.body, bytes):
        try:
            response_body = json.loads(response.body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            response_body = _openai_error("relay worker returned a non-JSON OpenAI response", "relay_invalid_worker_response")
            response = RelayWorkerResponse(502, response_body)
    else:
        response_body = response.body
    if relay_request.local_wait:
        encoded = json.dumps(response_body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        headers = {**_safe_response_headers(response.headers), "Content-Type": "application/json"}
        return _deliver_local_wait(request, relay_request, response.status, headers, encoded)
    return JSONResponse(response_body, status_code=response.status, headers=_safe_response_headers(response.headers))


def _direct_caller(request: Request) -> bool:
    """A sandbox on the private plaintext path, not the TLS ingress's loopback proxy."""
    host = request.client.host if request.client is not None else "127.0.0.1"
    try:
        return not ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _deliver_local_wait(
    request: Request, relay_request: RelayRequest, status: int, headers: dict[str, str], payload: bytes
) -> Response:
    """Answer a node-local wait, then wait for the guest's TCP acknowledgment."""
    from starlette.responses import Response

    state, request_id = _state(request), relay_request.request_id

    class _LocalWaitResponse(Response):
        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            from .shared_control.relay import LOCAL_WAKE_GRACE

            transport = scope.get("transport")
            probe = _ack_probe(transport)
            try:
                await super().__call__(scope, receive, send)
                acknowledged = await _acknowledged(probe, transport, LOCAL_WAKE_GRACE - 1.0)
            finally:
                if probe is not None:
                    probe.close()
            if acknowledged:
                await state.confirm_local_delivery(request_id)
            else:
                await state.mark_caller_detached(request_id)

    return _LocalWaitResponse(content=payload, status_code=status, headers=headers)


def _ack_probe(transport) -> socket.socket | None:
    """A duplicate of the connection's socket: a guest that reads its answer and
    closes at once must not look unacknowledged once the server's copy is closed."""
    sock = transport.get_extra_info("socket") if transport is not None else None
    return None if sock is None else socket.socket(fileno=os.dup(sock.fileno()))


async def _acknowledged(probe, transport, timeout: float) -> bool:
    """Every byte written was acknowledged by the peer, which did not reset."""
    if probe is None:
        return False
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        if transport is None or transport.is_closing() or transport.get_write_buffer_size() == 0:
            try:
                unacked = struct.unpack("i", fcntl.ioctl(probe.fileno(), termios.TIOCOUTQ, b"\0" * 4))[0]
                failed = probe.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)  # A reset empties the queue too.
            except OSError:
                return False
            if failed:
                return False
            if unacked == 0:
                return True
        if loop.time() >= deadline:
            return False
        await asyncio.sleep(0.005)


async def _wait_until_disconnect(request: Request) -> None:
    while (await request.receive()).get("type") != "http.disconnect":
        pass


async def _wait_for_worker_response(
    request: Request, relay_request: RelayRequest, *, openai_errors: bool
) -> RelayWorkerResponse:
    with _telemetry(request).span(
        "relay.wait_for_worker",
        attributes={"relay.request.id": relay_request.request_id, "relay.rollout.id": relay_request.rollout_id},
    ) as span:
        wait_task = asyncio.create_task(
            _state(request).wait_for_response(relay_request, timeout_seconds=_settings(request).request_timeout)
        )
        disconnect_task = asyncio.create_task(_wait_until_disconnect(request))
        caller = asyncio.current_task()
        callers = _settings(request).callers
        callers.add(caller)
        try:
            done, pending = await asyncio.wait({wait_task, disconnect_task}, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if disconnect_task in done and wait_task not in done:
                span.set_attribute("relay.outcome", "caller_detached")
                await _state(request).mark_caller_detached(relay_request.request_id)
                raise _CallerDisconnected()
            try:
                response = wait_task.result()
            except asyncio.TimeoutError:
                span.set_attribute("relay.outcome", "timeout")
                timeout_response = RelayWorkerResponse(
                    504, _relay_error("relay request timed out", "relay_timeout", openai=openai_errors)
                )
                persisted = await _state(request).cancel_request(
                    request_id=relay_request.request_id, response=timeout_response, reason="timeout"
                )
                response = persisted or timeout_response
            else:
                span.set_attribute("relay.outcome", "completed")
            return response
        except asyncio.CancelledError:
            wait_task.cancel()
            disconnect_task.cancel()
            await asyncio.gather(wait_task, disconnect_task, return_exceptions=True)
            span.set_attribute("relay.outcome", "caller_detached")
            await _state(request).mark_caller_detached(relay_request.request_id)
            raise RelayHttpError(503, "relay interrupted", headers={"Retry-After": "1"}) from None
        finally:
            callers.discard(caller)


_ADMISSION_SAFE_HANDLERS = frozenset({worker_poll, worker_respond, worker_renew, unregister_rollout})


def _settings(request: Request) -> _RelayAppSettings:
    return request.app.state.relay


def _state(request: Request) -> PostgresRelayState:
    return _settings(request).state


def _telemetry(request: Request) -> Telemetry:
    settings = getattr(request.app.state, "relay", None)
    return settings.telemetry if settings is not None else _DISABLED_TELEMETRY


def _require_worker_token(request: Request) -> None:
    _require_bearer_token(request, _settings(request).worker_token)


def _require_bearer_token(request: Request, expected: str | None) -> None:
    if expected is None:
        return
    relay_token = request.headers.get(RELAY_TOKEN_HEADER) or ""
    if relay_token in {expected, f"Bearer {expected}"}:
        return
    if (request.headers.get("Authorization") or "") != f"Bearer {expected}":
        raise RelayHttpError(401, "missing or invalid bearer token")


async def _read_bounded_body(request: Request, *, max_bytes: int) -> bytes:
    raw_length = request.headers.get("content-length")
    if raw_length is not None:
        try:
            content_length = int(raw_length)
        except ValueError:
            content_length = 0
        if content_length > max_bytes:
            raise RelayHttpError(413, f"Maximum request body size {max_bytes} exceeded, actual body size {content_length}")
    chunks = bytearray()
    async for chunk in request.stream():
        chunks.extend(chunk)
        if len(chunks) > max_bytes:
            raise RelayHttpError(413, f"Maximum request body size {max_bytes} exceeded, actual body size {len(chunks)}")
    return bytes(chunks)


async def _json_object(request: Request, *, max_bytes: int = MAX_RELAY_BODY_BYTES) -> JsonObject:
    raw = await _read_bounded_body(request, max_bytes=max_bytes)
    try:
        payload = json.loads(raw)
    except Exception as exc:
        raise RelayHttpError(400, f"invalid JSON body: {exc}") from exc
    if not isinstance(payload, dict):
        raise RelayHttpError(400, "request body must be a JSON object")
    return payload


def _match_or_400(pattern: re.Pattern[str], value: str, message: str) -> None:
    if not pattern.fullmatch(value):
        raise RelayHttpError(400, message)


def validate_rollout_id(value: str) -> None:
    _match_or_400(ROLLOUT_ID_RE, value, "rollout_id must be 1-128 characters of letters, digits, _, ., : or - and start with a letter or digit")


def validate_worker_id(value: str) -> None:
    _match_or_400(WORKER_ID_RE, value, "worker_id must be 1-128 characters of letters, digits, _, ., :, @ or - and start with a letter or digit")


def validate_registration_token(value: str) -> None:
    _match_or_400(REGISTRATION_TOKEN_RE, value, "registration_token must be the 32-character token returned by register_rollout")


def validate_idempotency_key(value: str) -> None:
    _match_or_400(IDEMPOTENCY_KEY_RE, value, "relay request id must be 1-128 characters of letters, digits, _, ., :, @, / or - and start with a letter or digit")


def _require_registration_token(raw: object) -> str:
    token = str(raw or "")
    validate_registration_token(token)
    return token


def _require_nonempty_field(payload: JsonObject, name: str) -> str:
    value = str(payload.get(name) or "")
    if not value:
        raise RelayHttpError(400, f"{name} is required")
    return value


def _float_query(request: Request, name: str, *, default: float) -> float:
    raw = request.query_params.get(name)
    if raw is None:
        return default
    try:
        return max(0.0, float(raw))
    except ValueError as exc:
        raise RelayHttpError(400, f"{name} must be a number") from exc


def _int_query(request: Request, name: str, *, default: int, minimum: int, maximum: int) -> int:
    raw = request.query_params.get(name)
    if raw is None:
        return default
    try:
        return max(minimum, min(maximum, int(raw)))
    except ValueError as exc:
        raise RelayHttpError(400, f"{name} must be an integer") from exc


def _status_code(raw: object, *, default: int) -> int:
    if raw is None:
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise RelayHttpError(400, "status must be an integer") from exc
    if not 100 <= value <= 599:
        raise RelayHttpError(400, "status must be in [100, 599]")
    return value


def _string_mapping(raw: object) -> dict[str, str]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise RelayHttpError(400, "headers must be a JSON object")
    return {str(key): str(value) for key, value in raw.items()}


def _forward_headers(request: Request) -> dict[str, str]:
    blocked = set(_BLOCKED_FORWARD_HEADERS)
    expected = _settings(request).sandbox_token
    relay_header = request.headers.get(RELAY_TOKEN_HEADER) or ""
    relay_authenticated = (
        request.path_params.get("registration_token") is not None
        or expected is None
        or relay_header in {expected, f"Bearer {expected}"}
    )
    if not relay_authenticated:
        # OpenAI clients carry relay auth in Authorization; never leak it upstream.
        blocked.add("authorization")
    return {
        k: v for k, v in request.headers.items()
        if k.lower() not in blocked and not k.lower().startswith("x-forwarded-")
    }


def _safe_response_headers(headers: dict[str, str], *, preserve_content_type: bool = False) -> dict[str, str]:
    blocked = _BLOCKED_RESPONSE_HEADERS if preserve_content_type else (_BLOCKED_RESPONSE_HEADERS | {"content-type"})
    return {k: v for k, v in headers.items() if k.lower() not in blocked}


def _openai_error(message: str, error_type: str) -> JsonObject:
    return {"error": {"message": message, "type": error_type}}


def _relay_error(message: str, error_type: str, *, openai: bool) -> JsonObject:
    return _openai_error(message, error_type) if openai else {"error": message, "code": error_type}


def _tunnel_endpoint(request: Request) -> str:
    # Work from raw_path so percent-encoding, repeated query params, and literal '+' survive.
    raw_path_bytes = request.scope.get("raw_path")
    raw_path = raw_path_bytes.decode("latin-1") if isinstance(raw_path_bytes, (bytes, bytearray)) else request.url.path
    raw_query = (request.scope.get("query_string") or b"").decode("latin-1")
    split_at = 3 if request.path_params.get("registration_token") is None else 5
    parts = raw_path.split("/", split_at)
    endpoint = f"/{parts[split_at] if len(parts) > split_at else ''}"
    return f"{endpoint}?{raw_query}" if raw_query else endpoint


def _generic_parts(request: Request, response: RelayWorkerResponse) -> tuple[int, dict[str, str], bytes]:
    headers = _safe_response_headers(response.headers, preserve_content_type=True)
    has_ct = any(key.lower() == "content-type" for key in headers)
    if isinstance(response.body, bytes):
        body = response.body
        if body and not has_ct:
            headers["Content-Type"] = "application/octet-stream"
    else:
        body = json.dumps(response.body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if not has_ct:
            headers["Content-Type"] = "application/json"
    return response.status, headers, b"" if request.method == "HEAD" else body


def _implicit_idempotency_key(
    request: Request, *, rollout_id: str, endpoint: str, body_bytes: bytes
) -> str:
    """Fingerprint a disconnected HTTP attempt without coalescing normal calls."""
    digest = hashlib.sha256(
        b"\0".join((
            rollout_id.encode("utf-8"), request.method.encode("ascii"),
            endpoint.encode("utf-8"), request.headers.get("Authorization", "").encode("utf-8"),
            request.headers.get("X-Api-Key", "").encode("utf-8"), body_bytes,
        ))
    ).hexdigest()
    return f"auto/{digest}"


def _registration_sandbox_id(record: JsonObject) -> str | None:
    metadata = record.get("metadata")
    raw = metadata.get("sandbox_id") if isinstance(metadata, dict) else None
    if raw is None:
        return None
    if not isinstance(raw, str) or SANDBOX_ID_RE.fullmatch(raw) is None:
        raise RelayHttpError(400, "sandbox_id registration metadata is invalid")
    return raw


def _registration_sandbox_generation(record: JsonObject) -> int | None:
    metadata = record.get("metadata")
    raw = metadata.get("sandbox_generation") if isinstance(metadata, dict) else None
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise RelayHttpError(400, "sandbox_generation registration metadata must be an integer")
    if raw < 1:
        raise RelayHttpError(400, "sandbox_generation registration metadata must be positive")
    return raw


def _validate_registration_metadata(metadata: JsonObject | None) -> None:
    if metadata is None:
        return
    if "sandboxId" in metadata or "sandboxGeneration" in metadata:
        raise RelayHttpError(400, "registration metadata must use snake_case")
    record: JsonObject = {"metadata": metadata}
    sandbox_id = _registration_sandbox_id(record)
    generation = _registration_sandbox_generation(record)
    if (sandbox_id is None) != (generation is None):
        raise RelayHttpError(400, "sandbox_id and sandbox_generation must be supplied together")
    lifecycle = metadata.get(AGENT_LIFECYCLE_METADATA_KEY)
    if sandbox_id is not None and lifecycle != MANAGED_AGENT_LIFECYCLE:
        raise RelayHttpError(400, "sandbox-bound rollouts require the managed agent lifecycle; use the SDK register_agent_rollout() API")
    if sandbox_id is None and lifecycle is not None:
        raise RelayHttpError(400, "managed agent lifecycle metadata requires a sandbox binding")


def _encoded_body(value: object) -> JsonObject:
    if isinstance(value, bytes):
        return {"encoding": "base64", "value": base64.b64encode(value).decode("ascii")}
    return {"encoding": "json", "value": json.loads(json.dumps(value, ensure_ascii=False))}


def _decoded_body(value: object) -> object:
    if not isinstance(value, dict) or set(value) != {"encoding", "value"}:
        raise ValueError("persisted relay body is invalid")
    encoding = value.get("encoding")
    if encoding == "json":
        return value["value"]
    if encoding == "base64":
        raw = value.get("value")
        if not isinstance(raw, str):
            raise ValueError("persisted base64 relay body is invalid")
        return base64.b64decode(raw.encode("ascii"), validate=True)
    raise ValueError("persisted relay body has an unknown encoding")


def _encoded_body_bytes(value: JsonObject) -> bytes:
    decoded = _decoded_body(value)
    if isinstance(decoded, bytes):
        return decoded
    return json.dumps(decoded, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _relay_response_retained_bytes(response: RelayWorkerResponse) -> int:
    body_bytes = (
        len(response.body) if isinstance(response.body, bytes)
        else len(json.dumps(response.body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    )
    header_bytes = len(json.dumps(response.headers, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    return body_bytes + header_bytes + 8
