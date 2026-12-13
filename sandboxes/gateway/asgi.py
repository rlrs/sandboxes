"""FastAPI + uvicorn ASGI transport for the sandbox gateway.

Replaces BaseHTTPRequestHandler / HighBacklogThreadingHTTPServer and the
socket-hijacking AsyncGatewayResponses bridge with native ASGI concurrency:
- Sync domain logic (routing, heartbeats, placement decisions) runs in
  Starlette/anyio's worker threadpool.
- Long-lived worker polls (exec events, held job reads), buffered uploads,
  streaming file/archive downloads, and queued placement responses run natively
  as async coroutines on uvicorn's event loop via httpx.AsyncClient.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from http import HTTPStatus
import io
import json
import socket
import threading
from typing import Any
from urllib.parse import parse_qs, quote, urlparse
from uuid import uuid4

import anyio
from fastapi import FastAPI, Request
from fastapi.responses import Response, StreamingResponse
import httpx
from opentelemetry.trace import SpanKind
from starlette.datastructures import Headers
import uvicorn

from ..build_context_store import ContentLengthReader, store_build_context_exchange
from ..deployment import service_health
from ..http_server import (
    DEFAULT_MAX_JSON_BODY_BYTES,
    RequestBodyTooLargeError,
    _normalized_http_route,
)
from ..metrics import build_metrics_snapshot
from ..metrics_prometheus import CONTENT_TYPE as PROMETHEUS_CONTENT_TYPE, render_snapshot
from ..registry import heartbeat_to_dict
from ..routing import MAX_PREPARED_CAPACITY_COUNT, PlacementCommandRejected, RoutingUnavailable
from ..telemetry import Telemetry, trace_id_hex
from .auth import is_sdk_api_request, token_matches
from .fleet import (
    list_sandbox_statuses,
    list_sandboxes_across_nodes,
    list_sandboxes_from_cache,
)
from .groups import GROUP_PATH
from .image_recipes import ensure_images as ensure_image_recipes, read_image_index as read_image_index_view, register_image_recipes as register_image_recipes_store
from .operator import CREATES_CANCEL_PATH, CREATES_PATH, demand_payload
from .registry_refs import RegistryImageReferenceUnavailable
from .request_parsing import (
    DrainNodePayload,
    PrepareBuilderPayload,
    PrepareCapacityPayload,
    prepared_resources_from_payload,
    truthy_query_param,
    validate_prepared_resources,
)
from .state import GatewayError, GatewayState, image_resolution_error
from .node_rpc import (
    DEFAULT_MAX_PROXY_ERROR_BYTES,
    DEFAULT_MAX_PROXY_RESPONSE_BYTES,
    DEFAULT_PROXY_TIMEOUT_SECONDS,
    PROXY_STREAM_CHUNK_BYTES,
    ProxiedResponse,
    _httpx_timeout,
    async_proxy,
    finalize_proxied_response,
    make_async_node_client,
    node_transport_error_response,
    proxy_content_length,
    proxy_response_too_large,
)

_HOP_BY_HOP_RESPONSE_HEADERS = frozenset({
    "connection",
    "transfer-encoding",
    "content-length",
    "keep-alive",
})
DEFAULT_METRICS_EVENT_LIMIT = 500
FULL_METRICS_EVENT_LIMIT = 10000
METRICS_RESPONSE_CACHE_TTL_SECONDS = 1.0


class _AsgiBodyReader:
    """Synchronous file-like adapter pulling request body chunks from ASGI."""

    def __init__(self, request: Request) -> None:
        self._iter = request.stream().__aiter__()
        self._buf = bytearray()
        self._eof = False

    def read(self, size: int = -1) -> bytes:
        if size == 0:
            return b""
        while not self._eof and (size < 0 or len(self._buf) < size):
            chunk = anyio.from_thread.run(self._next_chunk)
            if chunk is None:
                self._eof = True
            else:
                self._buf.extend(chunk)
        if size < 0:
            out = bytes(self._buf)
            self._buf.clear()
            return out
        out = bytes(self._buf[:size])
        del self._buf[:size]
        return out

    async def _next_chunk(self) -> bytes | None:
        try:
            return await self._iter.__anext__()
        except StopAsyncIteration:
            return None


@dataclass
class _DeferredNodeRpc:
    url: str
    method: str
    headers: dict[str, str]
    body: bytes | None = None
    timeout: float = DEFAULT_PROXY_TIMEOUT_SECONDS
    release: Callable[[], None] | None = None
    project: Callable[[int, Any, bytes], tuple[int, Any, bytes]] | None = None


@dataclass
class _DeferredProvider:
    provider: Callable[[], Awaitable[tuple[int, Any, bytes]]]
    release: Callable[[], None] | None = None


@dataclass
class _DeferredStreamDownload:
    url: str
    method: str
    headers: dict[str, str]
    body: Any = None
    timeout: float = DEFAULT_PROXY_TIMEOUT_SECONDS
    on_success: Callable[[], None] | None = None


class GatewayExchange:
    """Per-request state & response collector (replaces BaseHTTPRequestHandler)."""

    allow_http_keep_alive: bool = False
    max_json_body_bytes: int = DEFAULT_MAX_JSON_BODY_BYTES
    telemetry: Telemetry | None = None

    def __init__(
        self,
        *,
        method: str,
        path: str,
        headers: Headers,
        rfile: Any,
        server: Any = None,
    ) -> None:
        self.command = method
        self.path = path
        self.headers = headers
        self.rfile = rfile
        self.server = server
        self.request = self  # Compatible with handlers passing `self.request` to defer_proxy_response.
        self.close_connection = not self.allow_http_keep_alive
        self._request_body_consumed = False
        self._status: int | None = None
        self._response_headers: list[tuple[str, str]] = []
        self._response_body: bytes = b""
        self._deferred: _DeferredNodeRpc | _DeferredProvider | _DeferredStreamDownload | None = None

    def _request_content_length(self, *, max_bytes: int) -> int:
        if self.headers.get("Transfer-Encoding"):
            raise ValueError("Transfer-Encoding is not supported; use Content-Length")
        length_header = self.headers.get("Content-Length")
        if length_header is None:
            raise ValueError("Content-Length header is required")
        try:
            length = int(length_header)
        except ValueError as exc:
            raise ValueError("invalid Content-Length") from exc
        if length < 0:
            raise ValueError("Content-Length cannot be negative")
        if length > max_bytes:
            raise RequestBodyTooLargeError(f"request body exceeds the {max_bytes} byte limit")
        return length

    def _read_raw_body(self, *, max_bytes: int) -> bytes:
        cached = getattr(self, "_placement_request_body", None)
        if cached is not None:
            self._placement_request_body = None
            if len(cached) > max_bytes:
                raise ValueError("placement request exceeds body budget")
            self._request_body_consumed = True
            return cached
        length = self._request_content_length(max_bytes=max_bytes)
        body = self.rfile.read(length) if length else b""
        if len(body) != length:
            raise ValueError("request body ended before Content-Length bytes were read")
        self._request_body_consumed = True
        return body

    def _read_json_body(self) -> object:
        raw = self._read_raw_body(max_bytes=self.max_json_body_bytes).decode("utf-8")
        if not raw:
            raise ValueError("empty request body")
        try:
            return json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSON: {exc}") from exc

    def _write_json(
        self,
        payload: dict[str, Any],
        *,
        status: int = HTTPStatus.OK,
        headers: dict[str, str] | None = None,
    ) -> None:
        encoded = json.dumps(payload, sort_keys=True).encode("utf-8")
        self._write_bytes(encoded, "application/json", status=status, headers=headers)

    def _write_bytes(
        self,
        body: bytes,
        content_type: str,
        *,
        status: int = HTTPStatus.OK,
        headers: dict[str, str] | None = None,
    ) -> None:
        self._status = int(status)
        hdrs = [("Content-Type", content_type)]
        if headers:
            hdrs.extend((str(k), str(v)) for k, v in headers.items())
        self._response_headers = hdrs
        self._response_body = body

    def _write_empty(self, status: int) -> None:
        self._status = int(status)
        self._response_headers = []
        self._response_body = b""

    def _send_proxied_response(
        self,
        response: ProxiedResponse,
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        status, headers, body = finalize_proxied_response(response)
        overridden = {k.lower() for k in (extra_headers or {})}
        out_headers = [
            (k, v)
            for k, v in headers.items()
            if k.lower() not in _HOP_BY_HOP_RESPONSE_HEADERS and k.lower() not in overridden
        ]
        if extra_headers:
            out_headers.extend((str(k), str(v)) for k, v in extra_headers.items())
        self._status = int(status)
        self._response_headers = out_headers
        self._response_body = body

    def _store_build_context(self, digest: str) -> None:
        store_build_context_exchange(self, digest)

    def _defer_proxy(self, deferred: _DeferredNodeRpc | _DeferredProvider | _DeferredStreamDownload) -> None:
        self._deferred = deferred

    def _as_tuple(self) -> tuple[int, dict[str, str], bytes]:
        status = self._status if self._status is not None else int(HTTPStatus.INTERNAL_SERVER_ERROR)
        headers = dict(self._response_headers)
        headers.setdefault("Content-Length", str(len(self._response_body)))
        return status, headers, self._response_body


def _build_starlette_headers(
    pairs: list[tuple[str, str]],
    *,
    close_connection: bool,
    trace_id: str | None,
) -> dict[str, str]:
    headers: dict[str, str] = {}
    for k, v in pairs:
        if k.lower() in _HOP_BY_HOP_RESPONSE_HEADERS:
            continue
        headers[k] = v
    if trace_id and not any(k.lower() == "x-ucloud-trace-id" for k in headers):
        headers["X-UCloud-Trace-Id"] = trace_id
    if close_connection:
        headers["Connection"] = "close"
    return headers


def _build_gateway_response(
    status: int,
    header_pairs: list[tuple[str, str]],
    body: bytes,
    *,
    close_connection: bool,
    trace_id: str | None,
) -> Response:
    headers = _build_starlette_headers(
        header_pairs, close_connection=close_connection, trace_id=trace_id,
    )
    return Response(content=body, status_code=int(status), headers=headers)


async def _execute_deferred(
    deferred: _DeferredNodeRpc | _DeferredProvider | _DeferredStreamDownload,
    *,
    client: httpx.AsyncClient,
    close_connection: bool,
    trace_id: str | None,
) -> Response:
    if isinstance(deferred, _DeferredStreamDownload):
        return await _execute_streaming_download(
            deferred, client=client, close_connection=close_connection, trace_id=trace_id,
        )
    release = deferred.release
    try:
        if isinstance(deferred, _DeferredProvider):
            status, raw_headers, body = await deferred.provider()
            header_pairs = list(raw_headers.items()) if hasattr(raw_headers, "items") else list(raw_headers)
            return _build_gateway_response(
                status, header_pairs, body, close_connection=close_connection, trace_id=trace_id,
            )
        proxied = await async_proxy(
            client,
            method=deferred.method,
            url=deferred.url,
            headers=deferred.headers,
            body=deferred.body,
            timeout_seconds=deferred.timeout,
            response_limit=DEFAULT_MAX_PROXY_RESPONSE_BYTES,
        )
        status, headers_dict, body = finalize_proxied_response(proxied)
        if deferred.project is not None:
            status, projected_headers, body = await anyio.to_thread.run_sync(
                deferred.project, status, headers_dict, body,
            )
            header_pairs = (
                list(projected_headers.items())
                if hasattr(projected_headers, "items")
                else list(projected_headers)
            )
        else:
            header_pairs = list(headers_dict.items())
        return _build_gateway_response(
            status, header_pairs, body, close_connection=close_connection, trace_id=trace_id,
        )
    finally:
        if release is not None:
            release()


async def _execute_streaming_download(
    deferred: _DeferredStreamDownload,
    *,
    client: httpx.AsyncClient,
    close_connection: bool,
    trace_id: str | None,
) -> Response:
    try:
        req = client.build_request(
            deferred.method,
            deferred.url,
            headers=deferred.headers,
            content=deferred.body,
            timeout=_httpx_timeout(deferred.timeout),
        )
        upstream = await client.send(req, stream=True)
    except (httpx.HTTPError, OSError) as exc:
        status, hdrs, body = finalize_proxied_response(node_transport_error_response(exc))
        return _build_gateway_response(
            status, list(hdrs.items()), body, close_connection=close_connection, trace_id=trace_id,
        )

    if upstream.status_code >= 400:
        try:
            chunks: list[bytes] = []
            total = 0
            async for chunk in upstream.aiter_bytes(PROXY_STREAM_CHUNK_BYTES):
                total += len(chunk)
                if total > DEFAULT_MAX_PROXY_ERROR_BYTES:
                    status, hdrs, body = finalize_proxied_response(
                        proxy_response_too_large(DEFAULT_MAX_PROXY_ERROR_BYTES)
                    )
                    return _build_gateway_response(
                        status, list(hdrs.items()), body,
                        close_connection=close_connection, trace_id=trace_id,
                    )
                chunks.append(chunk)
            proxied = ProxiedResponse(upstream.status_code, dict(upstream.headers), b"".join(chunks))
            status, hdrs, body = finalize_proxied_response(proxied)
            return _build_gateway_response(
                status, list(hdrs.items()), body, close_connection=close_connection, trace_id=trace_id,
            )
        finally:
            await upstream.aclose()

    try:
        content_length = proxy_content_length(upstream.headers)
    except ValueError as exc:
        await upstream.aclose()
        payload = json.dumps({"error": f"invalid upstream node response: {exc}"}, sort_keys=True).encode("utf-8")
        return _build_gateway_response(
            HTTPStatus.BAD_GATEWAY, [("Content-Type", "application/json")], payload,
            close_connection=close_connection, trace_id=trace_id,
        )

    if deferred.on_success is not None:
        await anyio.to_thread.run_sync(deferred.on_success)

    resp_headers = _build_starlette_headers(
        list(upstream.headers.items()),
        close_connection=close_connection or content_length is None,
        trace_id=trace_id,
    )
    if content_length is not None:
        resp_headers["Content-Length"] = str(content_length)

    async def body_iter():
        try:
            async for chunk in upstream.aiter_bytes(PROXY_STREAM_CHUNK_BYTES):
                if chunk:
                    yield chunk
        finally:
            await upstream.aclose()

    return StreamingResponse(body_iter(), status_code=upstream.status_code, headers=resp_headers)


def _request_target_path(request: Request) -> str:
    raw_path = request.scope.get("raw_path")
    path_part = raw_path.decode("latin-1") if raw_path else request.url.path
    query_bytes = request.scope.get("query_string", b"")
    return f"{path_part}?{query_bytes.decode('latin-1')}" if query_bytes else path_part


def _request_content_length(headers: Any, *, max_bytes: int) -> int:
    if headers.get("Transfer-Encoding"):
        raise ValueError("Transfer-Encoding is not supported; use Content-Length")
    length_header = headers.get("Content-Length")
    if length_header is None:
        raise ValueError("Content-Length header is required")
    try:
        length = int(length_header)
    except ValueError as exc:
        raise ValueError("invalid Content-Length") from exc
    if length < 0:
        raise ValueError("Content-Length cannot be negative")
    if length > max_bytes:
        raise RequestBodyTooLargeError(f"request body exceeds the {max_bytes} byte limit")
    return length


async def _read_raw_body(request: Request, *, max_bytes: int) -> bytes:
    length = _request_content_length(request.headers, max_bytes=max_bytes)
    if length == 0:
        return b""
    body = await request.body()
    if len(body) != length:
        raise ValueError("request body ended before Content-Length bytes were read")
    return body


async def _read_json_body(request: Request, *, max_bytes: int = DEFAULT_MAX_JSON_BODY_BYTES) -> Any:
    raw = (await _read_raw_body(request, max_bytes=max_bytes)).decode("utf-8")
    if not raw:
        raise ValueError("empty request body")
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid JSON: {exc}") from exc


def _json_response(
    payload: Any,
    *,
    status: int = HTTPStatus.OK,
    headers: dict[str, str] | None = None,
    close_connection: bool = True,
    trace_id: str | None = None,
) -> Response:
    encoded = json.dumps(payload, sort_keys=True).encode("utf-8")
    hdrs = [("Content-Type", "application/json")]
    if headers:
        hdrs.extend((str(k), str(v)) for k, v in headers.items())
    return _build_gateway_response(
        int(status), hdrs, encoded, close_connection=close_connection, trace_id=trace_id,
    )


def _bytes_response(
    body: bytes,
    content_type: str,
    *,
    status: int = HTTPStatus.OK,
    headers: dict[str, str] | None = None,
    close_connection: bool = True,
    trace_id: str | None = None,
) -> Response:
    hdrs = [("Content-Type", content_type)]
    if headers:
        hdrs.extend((str(k), str(v)) for k, v in headers.items())
    return _build_gateway_response(
        int(status), hdrs, body, close_connection=close_connection, trace_id=trace_id,
    )


def _empty_response(
    status: int,
    *,
    close_connection: bool = True,
    trace_id: str | None = None,
) -> Response:
    return _build_gateway_response(
        int(status), [], b"", close_connection=close_connection, trace_id=trace_id,
    )


def _metrics_response_bytes(
    state: GatewayState,
    *,
    full: bool,
    refresh_registry: bool,
) -> bytes:
    cacheable = not full and not refresh_registry

    def compute() -> tuple[bytes, bytes]:
        load_metrics = getattr(state.routing_store, "load_metrics", None)
        routing_state = (
            state.routing_store.load() if load_metrics is None else load_metrics()
        )
        events = state.metrics_store.load_events(
            max_events=(FULL_METRICS_EVENT_LIMIT if full else DEFAULT_METRICS_EVENT_LIMIT)
        )
        # High-rate heartbeats must not crowd the sparse provisioning
        # and autoscaler records out of the snapshot.
        supplemental = state.metrics_store.load_events(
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
            (event.timestamp, event.kind, json.dumps(event.data, sort_keys=True)): event
            for event in [*events, *supplemental]
        }
        sorted_events = sorted(keyed.values(), key=lambda event: event.timestamp)
        snapshot = build_metrics_snapshot(
            state.services.fleet.store.load_heartbeats(),
            routing_state,
            sorted_events,
            heartbeat_ttl_seconds=state.services.fleet.heartbeat_ttl_seconds,
            program_requests=state.routing_store.program_requests_readonly(),
        )
        snapshot["telemetry"] = (
            state.telemetry.health() if state.telemetry is not None else {"enabled": False}
        )
        snapshot.setdefault("images", {})["active_builds"] = int(
            snapshot.get("resources", {}).get("fresh", {}).get("active_image_builds") or 0
        )
        snapshot["registry"] = state.services.images.registry_status_cached(
            force_refresh=full or refresh_registry
        )
        body = json.dumps(snapshot, separators=(",", ":"), sort_keys=True).encode("utf-8")
        if not cacheable:
            return body, body
        cached_registry = dict(snapshot.get("registry") or {})
        cached_registry["cached"] = True
        snapshot["registry"] = cached_registry
        cached_body = json.dumps(snapshot, separators=(",", ":"), sort_keys=True).encode("utf-8")
        return body, cached_body

    return state.runtime_state.metrics_cache.get_or_compute(
        ttl_seconds=METRICS_RESPONSE_CACHE_TTL_SECONDS,
        cacheable=cacheable,
        compute=compute,
    )


def _delete_sandbox_in_process(
    handler_cls: type[GatewayExchange],
    server: Any,
    sandbox_id: str,
) -> tuple[int, dict[str, Any]]:
    path = f"/v1/sandboxes/{quote(sandbox_id, safe='')}"
    try:
        status, _headers, raw = invoke_in_process(
            handler_cls,
            server,
            method="DELETE",
            path=path,
            action=lambda ex: ex.services.sandbox_proxy.route_sandbox_request(ex, sandbox_id, path),
        )
    except OSError as exc:
        return HTTPStatus.SERVICE_UNAVAILABLE, {"error": f"in-process delete failed: {exc}"}
    try:
        payload = json.loads(raw) if raw else {}
    except ValueError:
        payload = {}
    return status, payload if isinstance(payload, dict) else {}


def _check_request_auth(
    request: Request,
    handler_cls: type[Any],
    state: GatewayState,
    auth: str,
) -> None:
    if auth == "none":
        return
    if auth == "operator":
        if "_check_authorized" in handler_cls.__dict__ and handler_cls._check_authorized(None):
            return
        if token_matches(request.headers, state.gateway_bearer_token, allow_ucloud_sandbox_header=True):
            return
        if token_matches(request.headers, state.sandbox_api_token, allow_ucloud_sandbox_header=True):
            if is_sdk_api_request(request.method, urlparse(_request_target_path(request)).path):
                return
            raise GatewayError(
                HTTPStatus.FORBIDDEN,
                "sandbox API key is not authorized for this endpoint",
            )
        raise GatewayError(
            HTTPStatus.UNAUTHORIZED,
            "unauthorized",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if auth == "heartbeat":
        if "_check_heartbeat_authorized" in handler_cls.__dict__ and handler_cls._check_heartbeat_authorized(None):
            return
        if token_matches(request.headers, state.heartbeat_bearer_token, allow_ucloud_sandbox_header=False):
            return
        raise GatewayError(
            HTTPStatus.UNAUTHORIZED,
            "unauthorized",
            headers={"WWW-Authenticate": "Bearer"},
        )


def create_gateway_app(handler_cls: type[GatewayExchange], server: UvicornGatewayServer) -> FastAPI:
    """Create the FastAPI ASGI app wired to ``handler_cls`` and ``server``."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        server._node_client = make_async_node_client()
        telemetry = getattr(handler_cls, "telemetry", None)
        if telemetry is not None and telemetry.enabled:
            telemetry.observe_event_loop_lag(asyncio.get_running_loop(), "gateway-http-io")
        try:
            yield
        finally:
            client = server._node_client
            server._node_client = None
            if client is not None:
                await client.aclose()

    app = FastAPI(title="ucloud-sandbox-gateway", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    @app.exception_handler(GatewayError)
    async def _handle_gateway_error(_request: Request, exc: GatewayError) -> Response:
        close_conn = not getattr(handler_cls, "allow_http_keep_alive", False)
        return _json_response(
            exc.payload, status=exc.status, headers=exc.headers, close_connection=close_conn,
        )

    def _get_state() -> GatewayState:
        assert server.state is not None
        return server.state

    async def _native(
        request: Request,
        handler: Callable[[GatewayState, str | None], Awaitable[Response]],
        *,
        auth: str = "operator",
    ) -> Response:
        state = _get_state()
        target_path = _request_target_path(request)
        headers = request.headers
        method = request.method.upper()
        close_conn = not state.allow_http_keep_alive
        telemetry = state.telemetry

        async def _invoke(trace_id: str | None) -> Response:
            try:
                _check_request_auth(request, handler_cls, state, auth)
                response = await handler(state, trace_id)
            except GatewayError as exc:
                return _json_response(
                    exc.payload, status=exc.status, headers=exc.headers,
                    close_connection=close_conn, trace_id=trace_id,
                )
            except RequestBodyTooLargeError as exc:
                return _json_response(
                    {"error": str(exc)}, status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    close_connection=True, trace_id=trace_id,
                )
            except PlacementCommandRejected as exc:
                return _json_response(
                    {"error": str(exc), "error_code": "placement_command_rejected", "retryable": False},
                    status=HTTPStatus.CONFLICT, close_connection=close_conn, trace_id=trace_id,
                )
            except RoutingUnavailable:
                return _json_response(
                    {"error": "routing state unavailable", "retryable": True},
                    status=HTTPStatus.SERVICE_UNAVAILABLE, close_connection=close_conn, trace_id=trace_id,
                )
            except RegistryImageReferenceUnavailable:
                return _json_response(
                    {"error": "registry image-use state is unavailable", "retryable": True},
                    status=HTTPStatus.SERVICE_UNAVAILABLE,
                    headers={"Retry-After": "2"},
                    close_connection=close_conn,
                    trace_id=trace_id,
                )
            if trace_id and "x-ucloud-trace-id" not in {k.lower() for k in response.headers}:
                response.headers["X-UCloud-Trace-Id"] = trace_id
            if close_conn and "connection" not in {k.lower() for k in response.headers}:
                response.headers["Connection"] = "close"
            return response

        if telemetry is None or not telemetry.enabled:
            return await _invoke(None)

        route, object_attributes = _normalized_http_route(urlparse(target_path).path)
        attributes: dict[str, Any] = {
            "http.request.method": method,
            "http.route": route,
            "url.path": urlparse(target_path).path,
            **object_attributes,
        }
        content_length = headers.get("Content-Length")
        if content_length and content_length.isdigit():
            attributes["http.request.body.size"] = int(content_length)
        with telemetry.span(
            f"{method} {route}",
            metric_operation="http.server.request",
            kind=SpanKind.SERVER,
            parent_context=telemetry.extracted_context(dict(headers.items())),
            attributes=attributes,
        ) as span:
            trace_id = trace_id_hex()
            response = await _invoke(trace_id)
            span.set_attribute("http.response.status_code", response.status_code)
            if response.status_code >= 500:
                span.status = "error"
            return response

    async def _run(request: Request, action: Callable[[Any], None], *, auth: str = "operator") -> Response:
        target_path = _request_target_path(request)
        headers = request.headers
        method = request.method.upper()
        telemetry = getattr(handler_cls, "telemetry", None)

        def run_sync() -> GatewayExchange:
            ex = handler_cls(
                method=method,
                path=target_path,
                headers=headers,
                rfile=_AsgiBodyReader(request),
                server=server,
            )
            if auth == "operator" and not ex._check_authorized():
                return ex
            if auth == "heartbeat" and not ex._check_heartbeat_authorized():
                return ex
            ex._execute_guarded(lambda: action(ex))
            return ex

        if telemetry is None or not telemetry.enabled:
            ex = await anyio.to_thread.run_sync(run_sync)
            return await _finish_exchange(ex, server=server, trace_id=None)

        route, object_attributes = _normalized_http_route(urlparse(target_path).path)
        attributes: dict[str, Any] = {
            "http.request.method": method,
            "http.route": route,
            "url.path": urlparse(target_path).path,
            **object_attributes,
        }
        content_length = headers.get("Content-Length")
        if content_length and content_length.isdigit():
            attributes["http.request.body.size"] = int(content_length)
        with telemetry.span(
            f"{method} {route}",
            metric_operation="http.server.request",
            kind=SpanKind.SERVER,
            parent_context=telemetry.extracted_context(dict(headers.items())),
            attributes=attributes,
        ) as span:
            trace_id = trace_id_hex()
            ex = await anyio.to_thread.run_sync(run_sync)
            response = await _finish_exchange(ex, server=server, trace_id=trace_id)
            span.set_attribute("http.response.status_code", response.status_code)
            if response.status_code >= 500:
                span.status = "error"
            return response

    def delete_sandbox(sandbox_id: str) -> tuple[int, dict[str, Any]]:
        return _delete_sandbox_in_process(handler_cls, server, sandbox_id)

    _register_core_routes(app, _native)
    _register_operator_routes(app, _native, delete_sandbox)
    _register_prepare_routes(app, _native)
    _register_gpu_job_routes(app, _native)
    _register_image_routes(app, _native)
    _register_sandbox_routes(app, _native, _run, delete_sandbox)
    return app


def _register_core_routes(app: FastAPI, native: Any) -> None:
    @app.get("/healthz")
    async def healthz(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            def _work() -> tuple[int, dict[str, Any]]:
                health = service_health("control-plane")
                err = state.services.registry_refs.usage_health_error()
                if err:
                    health["ok"] = False
                    health["registry_usage"] = {"ok": False, "error": err}
                    return HTTPStatus.SERVICE_UNAVAILABLE, health
                return HTTPStatus.OK, health
            status, payload = await anyio.to_thread.run_sync(_work)
            return _json_response(payload, status=status, trace_id=trace_id)
        return await native(request, _handle, auth="none")

    @app.post("/v1/nodes/heartbeat")
    async def node_heartbeat(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
            outcome = await anyio.to_thread.run_sync(state.services.heartbeats.receive, raw)
            return _json_response(
                outcome.payload, status=outcome.status, headers=outcome.headers, trace_id=trace_id,
            )
        return await native(request, _handle, auth="heartbeat")

    @app.get("/v1/nodes")
    async def list_nodes(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            heartbeats = await anyio.to_thread.run_sync(state.services.fleet.store.load_heartbeats)
            return _json_response(
                {"nodes": [heartbeat_to_dict(hb) for hb in heartbeats.values()]},
                trace_id=trace_id,
            )
        return await native(request, _handle)

    @app.get("/v1/demand")
    async def get_demand(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            payload = await anyio.to_thread.run_sync(demand_payload, state.routing_store)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.get("/v1/metrics/prometheus")
    async def get_metrics_prometheus(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            def _work() -> bytes:
                body = _metrics_response_bytes(state, full=False, refresh_registry=False)
                return render_snapshot(json.loads(body)).encode("utf-8")
            rendered = await anyio.to_thread.run_sync(_work)
            return _bytes_response(
                rendered, PROMETHEUS_CONTENT_TYPE, headers={"Cache-Control": "no-store"}, trace_id=trace_id,
            )
        return await native(request, _handle)

    @app.get("/v1/metrics")
    async def get_metrics(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            parsed = urlparse(_request_target_path(request))
            body = await anyio.to_thread.run_sync(
                lambda: _metrics_response_bytes(
                    state,
                    full=truthy_query_param(parsed, "full"),
                    refresh_registry=truthy_query_param(parsed, "refresh_registry"),
                )
            )
            return _bytes_response(
                body, "application/json", headers={"Cache-Control": "no-store"}, trace_id=trace_id,
            )
        return await native(request, _handle)

    @app.get("/v1/registry")
    async def get_registry(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            status_obj = await anyio.to_thread.run_sync(state.services.images.registry_status)
            return _json_response({"registry": status_obj}, trace_id=trace_id)
        return await native(request, _handle)

    @app.get("/v1/image-contexts/{digest}")
    async def head_build_context(request: Request, digest: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                size = await anyio.to_thread.run_sync(state.build_context_store.size_and_touch, digest)
            except (FileNotFoundError, ValueError) as exc:
                raise GatewayError(HTTPStatus.NOT_FOUND, "build context not found") from exc
            return _json_response({"digest": digest, "size": size, "deduplicated": True}, trace_id=trace_id)
        return await native(request, _handle)

    @app.put("/v1/image-contexts/{digest}")
    async def put_build_context(request: Request, digest: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            content_type = (request.headers.get("Content-Type") or "").split(";", 1)[0]
            if content_type.strip().lower() != "application/gzip":
                return _json_response(
                    {"error": "build contexts require Content-Type: application/gzip"},
                    status=HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
                    close_connection=True,
                    trace_id=trace_id,
                )
            try:
                length = _request_content_length(
                    request.headers, max_bytes=state.build_context_store.max_blob_bytes,
                )
            except RequestBodyTooLargeError as exc:
                return _json_response(
                    {"error": str(exc)}, status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    close_connection=True, trace_id=trace_id,
                )
            except ValueError as exc:
                return _json_response(
                    {"error": str(exc)}, status=HTTPStatus.BAD_REQUEST,
                    close_connection=True, trace_id=trace_id,
                )
            reader = _AsgiBodyReader(request)

            def _store() -> Any:
                result = state.build_context_store.put_with_status(
                    digest, ContentLengthReader(reader, length), content_length=length,
                )
                state.build_context_store.gc(protected=(digest,))
                return result

            try:
                result = await anyio.to_thread.run_sync(_store)
            except (OSError, ValueError) as exc:
                return _json_response(
                    {"error": str(exc)}, status=HTTPStatus.BAD_REQUEST,
                    close_connection=True, trace_id=trace_id,
                )
            return _json_response(
                {"digest": digest, "size": length, "deduplicated": result.deduplicated},
                status=HTTPStatus.OK if result.deduplicated else HTTPStatus.CREATED,
                trace_id=trace_id,
            )
        return await native(request, _handle)


def _register_operator_routes(
    app: FastAPI,
    native: Any,
    delete_sandbox: Callable[[str], tuple[int, dict[str, Any]]],
) -> None:
    @app.get(CREATES_PATH)
    async def list_creates(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            payload = await anyio.to_thread.run_sync(state.services.queued_creates.list)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.post(CREATES_CANCEL_PATH)
    async def cancel_creates(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
            status, payload = await anyio.to_thread.run_sync(state.services.queued_creates.cancel, raw)
            return _json_response(payload, status=status, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/nodes/{job_id}/drain")
    async def drain_node(request: Request, job_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_raw_body(request, max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
                options = DrainNodePayload.model_validate(json.loads(raw) if raw.strip() else {})
            except (ValueError, TypeError) as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
            status, payload, headers = await anyio.to_thread.run_sync(
                lambda: state.services.drains.drain(delete_sandbox, job_id, evict=options.evict)
            )
            return _json_response(payload, status=status, headers=headers, trace_id=trace_id)
        return await native(request, _handle)

    @app.delete("/v1/nodes/{job_id}/drain")
    async def undrain_node(request: Request, job_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            status, payload = await anyio.to_thread.run_sync(state.services.drains.undrain, job_id)
            return _json_response(payload, status=status, trace_id=trace_id)
        return await native(request, _handle)


def _register_prepare_routes(app: FastAPI, native: Any) -> None:
    @app.get("/v1/capacity/prepare")
    async def list_prepared_capacity(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            payload = await anyio.to_thread.run_sync(
                lambda: {
                    "prepared": [item.to_dict() for item in state.routing_store.prepared_capacity()],
                    "demand": demand_payload(state.routing_store),
                }
            )
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/capacity/prepare")
    async def prepare_capacity(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
                if not isinstance(raw, dict):
                    raise ValueError("prepare payload must be a JSON object")
                parsed = PrepareCapacityPayload.model_validate(raw)
                if parsed.count > MAX_PREPARED_CAPACITY_COUNT:
                    raise ValueError(f"count cannot exceed {MAX_PREPARED_CAPACITY_COUNT}.")
                prepare_id = parsed.id or f"prep-{uuid4().hex[:16]}"
                resources = prepared_resources_from_payload(raw)
                validate_prepared_resources(resources)
                image = parsed.image.strip()
            except (TypeError, ValueError) as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc

            def _work() -> dict[str, Any]:
                resolved_image = image
                if resolved_image:
                    resolved_image, image_error = state.resolve_request_image_reference(
                        resolved_image, headers=request.headers,
                    )
                    if image_error is not None:
                        raise image_resolution_error(image_error)
                    resolved_image, _ = state.external_image_import(resolved_image, wait=False)
                item = state.routing_store.upsert_prepared_capacity(
                    prepare_id, resources, count=parsed.count,
                    ttl_seconds=parsed.ttl_seconds, image=resolved_image,
                )
                return {"prepare": item.to_dict(), "demand": demand_payload(state.routing_store)}

            payload = await anyio.to_thread.run_sync(_work)
            return _json_response(payload, status=HTTPStatus.CREATED, trace_id=trace_id)
        return await native(request, _handle)

    @app.delete("/v1/capacity/prepare/{prepare_id}")
    async def delete_prepared_capacity(request: Request, prepare_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            def _work() -> dict[str, Any]:
                deleted = state.routing_store.delete_prepared_capacity(prepare_id)
                return {
                    "ok": True,
                    "deleted": deleted.to_dict() if deleted is not None else None,
                    "demand": demand_payload(state.routing_store),
                }
            payload = await anyio.to_thread.run_sync(_work)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.get("/v1/builders/prepare")
    async def list_prepared_builders(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            payload = await anyio.to_thread.run_sync(
                lambda: {
                    "prepared_builders": [item.to_dict() for item in state.routing_store.prepared_builders()],
                    "demand": demand_payload(state.routing_store),
                }
            )
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/builders/prepare")
    async def prepare_builder(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
                if not isinstance(raw, dict):
                    raise ValueError("builder prepare payload must be a JSON object")
                parsed = PrepareBuilderPayload.model_validate(raw)
                prepare_id = parsed.id or f"builder-prep-{uuid4().hex[:16]}"
            except (TypeError, ValueError) as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc

            def _work() -> dict[str, Any]:
                item = state.routing_store.upsert_prepared_builder(
                    prepare_id, count=parsed.count, ttl_seconds=parsed.ttl_seconds,
                )
                return {"prepare": item.to_dict(), "demand": demand_payload(state.routing_store)}

            payload = await anyio.to_thread.run_sync(_work)
            return _json_response(payload, status=HTTPStatus.CREATED, trace_id=trace_id)
        return await native(request, _handle)

    @app.delete("/v1/builders/prepare/{prepare_id}")
    async def delete_prepared_builder(request: Request, prepare_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            def _work() -> dict[str, Any]:
                deleted = state.routing_store.delete_prepared_builder(prepare_id)
                return {
                    "ok": True,
                    "deleted": deleted.to_dict() if deleted is not None else None,
                    "demand": demand_payload(state.routing_store),
                }
            payload = await anyio.to_thread.run_sync(_work)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)


def _register_image_routes(app: FastAPI, native: Any) -> None:
    @app.get("/v1/images")
    async def list_images(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            payload = await anyio.to_thread.run_sync(state.services.images.inventory, state)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.get("/v1/images/builds")
    async def list_image_builds(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            builds = await anyio.to_thread.run_sync(state.services.builds.records_across_nodes, state)
            return _json_response({"builds": builds}, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/images/build")
    async def start_image_build(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                body = await _read_raw_body(request, max_bytes=state.max_json_body_bytes)
                raw = json.loads(body.decode("utf-8")) if body else None
                if not isinstance(raw, dict):
                    raise ValueError("image build payload must be a JSON object")
            except (json.JSONDecodeError, ValueError) as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
            result = await anyio.to_thread.run_sync(state.services.builds.dispatch_build, state, raw)
            if result.response is not None:
                status, headers_dict, resp_body = finalize_proxied_response(result.response)
                return _build_gateway_response(
                    status,
                    list(headers_dict.items()),
                    resp_body,
                    close_connection=not state.allow_http_keep_alive,
                    trace_id=trace_id,
                )
            return _json_response(result.payload, status=result.status, headers=result.headers, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/images/pull")
    async def pull_image(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                body = await _read_raw_body(request, max_bytes=state.max_json_body_bytes)
                raw = json.loads(body.decode("utf-8")) if body else None
            except (json.JSONDecodeError, ValueError) as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
            payload = await anyio.to_thread.run_sync(
                lambda: state.services.builds.route_image_pull(state, raw, headers=request.headers)
            )
            return _json_response(payload, status=HTTPStatus.OK, trace_id=trace_id)
        return await native(request, _handle)

    @app.get("/v1/images/builds/{build_key}")
    async def get_image_build(request: Request, build_key: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            payload = await anyio.to_thread.run_sync(state.services.builds.get_build, state, build_key)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/images/builds/{build_key}")
    async def cancel_image_build(request: Request, build_key: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            if not (build_key.endswith(":cancel") and len(build_key) > len(":cancel")):
                raise GatewayError(HTTPStatus.NOT_FOUND, "not found")
            status, payload = await anyio.to_thread.run_sync(
                state.services.builds.cancel_build, state, build_key[: -len(":cancel")],
            )
            return _json_response(payload, status=status, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/image-recipes")
    async def register_image_recipes(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
            except ValueError as exc:
                raise GatewayError(
                    HTTPStatus.BAD_REQUEST, str(exc), error_code="invalid_image_recipe",
                ) from exc
            payload = await anyio.to_thread.run_sync(register_image_recipes_store, state, raw)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/images/ensure")
    async def ensure_images(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
            except ValueError as exc:
                raise GatewayError(
                    HTTPStatus.BAD_REQUEST, str(exc), error_code="invalid_ensure_request",
                ) from exc
            payload = await anyio.to_thread.run_sync(ensure_image_recipes, state, raw)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.get("/v1/image-index")
    @app.get("/v1/image-index/{subpath:path}")
    async def read_image_index(request: Request, subpath: str = "") -> Response:
        target = f"/v1/image-index/{subpath}" if subpath else "/v1/image-index"

        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            query = {
                key: values[-1]
                for key, values in parse_qs(urlparse(_request_target_path(request)).query).items()
            }
            payload = await anyio.to_thread.run_sync(read_image_index_view, state, target, query)
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)


def _register_sandbox_routes(
    app: FastAPI,
    native: Any,
    run: Any,
    delete_sandbox: Callable[[str], tuple[int, dict[str, Any]]],
) -> None:
    @app.get("/v1/sandboxes")
    async def list_sandboxes(request: Request) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            parsed = urlparse(_request_target_path(request))
            query = parse_qs(parsed.query, keep_blank_values=True)
            view = query.get("view", ["full"])
            if len(view) != 1 or view[0] not in {"full", "status"}:
                raise GatewayError(HTTPStatus.BAD_REQUEST, "view must be full or status")
            if view[0] == "status":
                from ..fleet_reader import status_ids
                try:
                    ids = status_ids(query.get("id", []))
                    if truthy_query_param(parsed, "refresh"):
                        raise ValueError("status view does not support refresh")
                except ValueError as exc:
                    raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
                body = await anyio.to_thread.run_sync(list_sandbox_statuses, state, ids)
                return _bytes_response(body, "application/json", trace_id=trace_id)
            if "id" in query:
                raise GatewayError(HTTPStatus.BAD_REQUEST, "id filters require view=status")
            if truthy_query_param(parsed, "refresh"):
                payload = await anyio.to_thread.run_sync(list_sandboxes_across_nodes, state)
                return _json_response(payload, trace_id=trace_id)
            body = await anyio.to_thread.run_sync(list_sandboxes_from_cache, state)
            return _bytes_response(body, "application/json", trace_id=trace_id)
        return await native(request, _handle)

    @app.get(f"{GROUP_PATH}/{{group_id}}")
    async def get_sandbox_group(request: Request, group_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            status, payload = await anyio.to_thread.run_sync(state.services.groups.status, group_id)
            return _json_response(payload, status=status, trace_id=trace_id)
        return await native(request, _handle)

    @app.delete(f"{GROUP_PATH}/{{group_id}}")
    async def delete_sandbox_group(request: Request, group_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            status, payload, headers = await anyio.to_thread.run_sync(
                state.services.groups.delete, delete_sandbox, group_id,
            )
            return _json_response(payload, status=status, headers=headers, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/sandboxes/{sandbox_id}/migration")
    async def migrate_sandbox(request: Request, sandbox_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.CONFLICT, str(exc)) from exc
            payload = await anyio.to_thread.run_sync(
                state.services.migrations.migrate_sandbox, state, sandbox_id, raw,
            )
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.delete("/v1/sandboxes/{sandbox_id}/migration")
    async def cancel_sandbox_migration(request: Request, sandbox_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            state.services.migrations.cancel_migration(sandbox_id)
            return _json_response({}, trace_id=trace_id)
        return await native(request, _handle)

    @app.post("/v1/sandboxes/{sandbox_id}/detach")
    async def detach_sandbox(request: Request, sandbox_id: str) -> Response:
        async def _handle(state: GatewayState, trace_id: str | None) -> Response:
            try:
                raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.CONFLICT, str(exc)) from exc
            payload = await anyio.to_thread.run_sync(
                state.services.migrations.detach_sandbox, state, sandbox_id, raw,
            )
            return _json_response(payload, trace_id=trace_id)
        return await native(request, _handle)

    @app.api_route("/{full_path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"])
    async def dispatch_dynamic(request: Request, full_path: str = "") -> Response:
        del full_path
        return await run(request, lambda ex: ex.dispatch_dynamic())


def _gpu_job_int(raw: object, default: int = 0) -> int:
    if raw in (None, ""):
        return default
    if isinstance(raw, bool):
        raise ValueError("expected integer, got boolean")
    return int(raw)  # type: ignore[arg-type]


async def _gpu_job_run(
    state: Any,
    trace_id: str | None,
    action: Callable[[Any], tuple[HTTPStatus, dict[str, Any] | None]],
) -> Response:
    from ..gpu_jobs import GpuJobConflictError, GpuJobError, GpuJobLeaseError, GpuJobNotFoundError

    service = getattr(state, "gpu_jobs_service", None)
    if service is None:
        raise GatewayError(HTTPStatus.NOT_FOUND, "not found")
    try:
        status, payload = await anyio.to_thread.run_sync(action, service)
    except (ValueError, json.JSONDecodeError) as exc:
        raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
    except GpuJobNotFoundError as exc:
        raise GatewayError(HTTPStatus.NOT_FOUND, str(exc), error_code="gpu_job_not_found") from exc
    except GpuJobConflictError as exc:
        raise GatewayError(HTTPStatus.CONFLICT, str(exc), error_code="gpu_job_conflict") from exc
    except GpuJobLeaseError as exc:
        raise GatewayError(HTTPStatus.CONFLICT, str(exc), error_code="gpu_job_lease_mismatch") from exc
    except GpuJobError as exc:
        raise GatewayError(HTTPStatus.INTERNAL_SERVER_ERROR, str(exc)) from exc
    if payload is None:
        return _empty_response(int(status), trace_id=trace_id)
    return _json_response(payload, status=status, trace_id=trace_id)


def _register_gpu_job_routes(app: FastAPI, native: Any) -> None:
    from ..gpu_jobs import GpuJobSpec

    def _worker_lease(body: dict[str, Any]) -> dict[str, str]:
        return {
            "worker_id": str(body.get("worker_id") or "").strip(),
            "lease_token": str(body.get("lease_token") or "").strip(),
        }

    @app.post("/v1/gpu-jobs")
    async def submit_gpu_job(request: Request) -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            try:
                body = await _read_json_body(request)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
            return await _gpu_job_run(
                state, trace_id, lambda svc: (HTTPStatus.CREATED, svc.submit(GpuJobSpec.from_dict(body))),
            )
        return await native(request, _handle)

    @app.post("/v1/gpu-jobs:claim")
    async def claim_gpu_job(request: Request) -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            try:
                body = await _read_json_body(request)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc

            def _act(svc: Any) -> tuple[HTTPStatus, dict[str, Any] | None]:
                worker_id = str(body.get("worker_id") or "").strip()
                if not worker_id:
                    return HTTPStatus.BAD_REQUEST, {"error": "worker_id is required"}
                claimed = svc.claim(
                    worker_id,
                    pool_name=str(body.get("pool") or body.get("pool_name") or "").strip(),
                    gpu_model=str(body.get("gpu_model") or "").strip(),
                    gpu_count=_gpu_job_int(body.get("gpu_count"), 1),
                    gpu_vram_mb=_gpu_job_int(body.get("gpu_vram_mb"), 0),
                )
                return (HTTPStatus.NO_CONTENT, None) if claimed is None else (HTTPStatus.OK, {"job": claimed})

            return await _gpu_job_run(state, trace_id, _act)
        return await native(request, _handle)

    @app.get("/v1/gpu-jobs/queue")
    async def gpu_job_queue(request: Request) -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            return await _gpu_job_run(
                state,
                trace_id,
                lambda svc: (HTTPStatus.OK, {"queued_jobs": [
                    {**row, "gpu": row["gpu"].to_dict() if hasattr(row.get("gpu"), "to_dict") else row.get("gpu")}
                    for row in svc.queued_job_snapshots()
                ]}),
            )
        return await native(request, _handle)

    @app.get("/v1/gpu-jobs/{job_id}")
    async def get_gpu_job(request: Request, job_id: str) -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            return await _gpu_job_run(state, trace_id, lambda svc: (HTTPStatus.OK, svc.get(job_id)))
        return await native(request, _handle)

    @app.get("/v1/gpu-jobs/{job_id}/events")
    async def get_gpu_job_events(request: Request, job_id: str, after: str = "0") -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            return await _gpu_job_run(
                state,
                trace_id,
                lambda svc: (HTTPStatus.OK, {"job_id": job_id, "events": svc.events(job_id, after=_gpu_job_int(after, 0))}),
            )
        return await native(request, _handle)

    @app.post("/v1/gpu-jobs/{job_id}/cancel")
    async def cancel_gpu_job(request: Request, job_id: str) -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            return await _gpu_job_run(state, trace_id, lambda svc: (HTTPStatus.OK, svc.cancel(job_id)))
        return await native(request, _handle)

    @app.post("/v1/gpu-jobs/{job_id}/heartbeat")
    async def heartbeat_gpu_job(request: Request, job_id: str) -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            try:
                body = await _read_json_body(request)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
            return await _gpu_job_run(
                state, trace_id, lambda svc: (HTTPStatus.OK, svc.heartbeat(job_id, **_worker_lease(body))),
            )
        return await native(request, _handle)

    @app.post("/v1/gpu-jobs/{job_id}/events")
    async def append_gpu_job_event(request: Request, job_id: str) -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            try:
                body = await _read_json_body(request)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc

            def _act(svc: Any) -> tuple[HTTPStatus, dict[str, Any]]:
                ev = svc.append_event(
                    job_id, **_worker_lease(body),
                    stream=str(body.get("stream") or "stdout").strip(),
                    data=str(body.get("data") or ""),
                )
                return HTTPStatus.OK, {"ok": True, "event": ev}

            return await _gpu_job_run(state, trace_id, _act)
        return await native(request, _handle)

    @app.post("/v1/gpu-jobs/{job_id}/commit")
    async def commit_gpu_job(request: Request, job_id: str) -> Response:
        async def _handle(state: Any, trace_id: str | None) -> Response:
            try:
                body = await _read_json_body(request)
            except ValueError as exc:
                raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc

            def _act(svc: Any) -> tuple[HTTPStatus, dict[str, Any]]:
                raw_exit = body.get("exit_code")
                return HTTPStatus.OK, svc.commit(
                    job_id, **_worker_lease(body),
                    status=str(body.get("status") or "").strip(),
                    exit_code=None if raw_exit is None else _gpu_job_int(raw_exit),
                    stdout_tail=str(body.get("stdout_tail") or ""),
                    error=str(body.get("error") or ""),
                    output_uploaded=bool(body.get("output_uploaded", False)),
                )

            return await _gpu_job_run(state, trace_id, _act)
        return await native(request, _handle)


async def _finish_exchange(
    ex: GatewayExchange,
    *,
    server: UvicornGatewayServer,
    trace_id: str | None,
) -> Response:
    if ex._deferred is not None:
        client = server._node_client
        if client is None:
            client = make_async_node_client()
            server._node_client = client
        task_id = id(ex)
        server._active_deferred.add(task_id)
        try:
            return await _execute_deferred(
                ex._deferred,
                client=client,
                close_connection=ex.close_connection,
                trace_id=trace_id,
            )
        finally:
            server._active_deferred.discard(task_id)
    status = ex._status if ex._status is not None else int(HTTPStatus.NOT_FOUND)
    body = ex._response_body if ex._status is not None else b'{"error": "not found"}'
    headers = ex._response_headers if ex._status is not None else [("Content-Type", "application/json")]
    return _build_gateway_response(
        status, headers, body, close_connection=ex.close_connection, trace_id=trace_id,
    )


def _bind_tcp_socket(host: str, port: int, *, reuse_port: bool = False) -> socket.socket:
    bind_host = host or "0.0.0.0"
    family = socket.AF_INET6 if ":" in bind_host else socket.AF_INET
    sock = socket.socket(family, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if reuse_port and hasattr(socket, "SO_REUSEPORT"):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    try:
        sock.bind((bind_host, port))
        sock.listen(4096)
    except BaseException:
        sock.close()
        raise
    return sock


class UvicornGatewayServer:
    """HTTP server lifecycle wrapper around FastAPI + uvicorn with pre-bound socket."""

    def __init__(
        self,
        host: str,
        port: int,
        handler_cls: type[GatewayExchange],
        *,
        state: GatewayState | None = None,
        reuse_port: bool = False,
        max_request_threads: int = 512,
        on_close: Callable[[], None] | None = None,
    ) -> None:
        self.RequestHandlerClass = handler_cls
        self.state = state
        self._sock = _bind_tcp_socket(host, port, reuse_port=reuse_port)
        addr = self._sock.getsockname()
        self.server_address: tuple[str, int] = (str(addr[0]), int(addr[1]))
        self.server_port: int = int(addr[1])
        self._max_request_threads = max(16, int(max_request_threads))
        self._on_close = on_close
        self._closed = False
        self._should_exit = False
        self._lock = threading.Lock()
        self._stopped = threading.Event()
        self._stopped.set()
        self._uvicorn_server: uvicorn.Server | None = None
        self._node_client: httpx.AsyncClient | None = None
        self._active_deferred: set[int] = set()
        self.app = create_gateway_app(handler_cls, self)

    @property
    def active_deferred_count(self) -> int:
        return len(self._active_deferred)

    def defer_proxy_response(
        self,
        exchange: Any,
        *,
        url: str | None = None,
        headers: dict[str, str] | None = None,
        trace_headers: dict[str, str] | None = None,
        telemetry: Telemetry | None = None,
        method: str = "GET",
        body: bytes | None = None,
        event_poll: bool = True,
        release: Callable[[], None] | None = None,
        response_provider: Callable[[], Awaitable[tuple[int, Any, bytes]]] | None = None,
        timeout: float | None = None,
        held_read: bool = False,
        project: Callable[[int, Any, bytes], tuple[int, Any, bytes]] | None = None,
    ) -> None:
        del trace_headers, telemetry, event_poll, held_read
        if response_provider is not None:
            exchange._defer_proxy(_DeferredProvider(provider=response_provider, release=release))
            return
        if not url:
            raise ValueError("deferred proxy response requires url or response_provider")
        exchange._defer_proxy(
            _DeferredNodeRpc(
                url=url,
                method=method,
                headers=dict(headers or {}),
                body=body,
                timeout=DEFAULT_PROXY_TIMEOUT_SECONDS if timeout is None else float(timeout),
                release=release,
                project=project,
            )
        )

    def serve_forever(self, poll_interval: float = 0.5) -> None:
        del poll_interval
        is_main = threading.current_thread() is threading.main_thread()
        config = uvicorn.Config(
            self.app,
            log_config=None,
            access_log=False,
            lifespan="on",
            timeout_keep_alive=5,
            timeout_graceful_shutdown=5,
        )
        uv_server = uvicorn.Server(config)
        if not is_main:
            uv_server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
        with self._lock:
            if self._should_exit:
                return
            self._uvicorn_server = uv_server
            self._stopped.clear()
        try:
            async def _serve() -> None:
                limiter = anyio.to_thread.current_default_thread_limiter()
                limiter.total_tokens = max(limiter.total_tokens, self._max_request_threads)
                await uv_server.serve(sockets=[self._sock])

            asyncio.run(_serve())
        finally:
            with self._lock:
                self._uvicorn_server = None
            self._stopped.set()

    def shutdown(self) -> None:
        with self._lock:
            self._should_exit = True
            uv = self._uvicorn_server
        if uv is not None:
            uv.should_exit = True
        self._stopped.wait(timeout=10.0)

    def server_close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self.shutdown()
        try:
            self._sock.close()
        except OSError:
            pass
        if self._on_close is not None:
            self._on_close()


def invoke_in_process(
    handler_cls: type[GatewayExchange],
    server: Any,
    *,
    method: str,
    path: str,
    action: Callable[[Any], None],
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    """Execute an internal gateway operation in-process without loopback TCP."""
    body = json.dumps(payload).encode("utf-8") if payload is not None else b""
    req_headers: dict[str, str] = {
        "Host": "internal",
        "Accept": "application/json",
        "Authorization": f"Bearer {handler_cls.gateway_bearer_token}",
        "Content-Length": str(len(body)),
    }
    if payload is not None:
        req_headers["Content-Type"] = "application/json"
    if headers:
        req_headers.update(headers)
    ex = handler_cls(
        method=method.upper(),
        path=path,
        headers=Headers(req_headers),
        rfile=io.BytesIO(body),
        server=server,
    )
    ex._execute_guarded(lambda: action(ex))
    deferred = ex._deferred
    if deferred is not None:
        async def _resolve() -> tuple[int, dict[str, str], bytes]:
            if isinstance(deferred, _DeferredProvider):
                release = deferred.release
                try:
                    status, raw_headers, resp_body = await deferred.provider()
                    hdrs = dict(raw_headers.items()) if hasattr(raw_headers, "items") else dict(raw_headers)
                    return int(status), hdrs, resp_body
                finally:
                    if release is not None:
                        release()
            async with make_async_node_client() as client:
                resp = await _execute_deferred(
                    deferred, client=client, close_connection=True, trace_id=None,
                )
                return resp.status_code, dict(resp.headers), bytes(resp.body)
        return asyncio.run(_resolve())
    return ex._as_tuple()


def dispatch_in_process_command(
    handler_cls: type[GatewayExchange],
    server: Any,
    command: dict[str, Any],
) -> tuple[int, dict[str, str], bytes]:
    """Run a claimed placement command directly on an in-memory GatewayExchange."""
    from ..shared_control.placement_queue import CLAIM_HEADER, COMMAND_HEADER

    class CommandExchange(handler_cls):  # type: ignore[valid-type, misc]
        placement_worker = True
        placement_queue = None

    body = bytes(command["body"])
    headers = Headers({
        **command["headers"],
        "Host": "placement",
        "Authorization": "Bearer " + handler_cls.gateway_bearer_token,
        COMMAND_HEADER: str(command["command_id"]),
        CLAIM_HEADER: str(command["claim_token"]),
        "Content-Type": "application/json",
        "Content-Length": str(len(body)),
    })
    try:
        ex = CommandExchange(
            method="POST",
            path=str(command["path"]),
            headers=headers,
            rfile=io.BytesIO(body),
            server=server,
        )
        ex.dispatch()
        return ex._as_tuple()
    except Exception as exc:
        raise ConnectionError("placement command failed in process") from exc
