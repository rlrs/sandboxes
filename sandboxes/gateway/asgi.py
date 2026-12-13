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
from urllib.parse import urlparse

import anyio
from fastapi import FastAPI, Request
from fastapi.responses import Response, StreamingResponse
import httpx
from opentelemetry.trace import SpanKind
from starlette.datastructures import Headers
import uvicorn

from ..build_context_store import store_build_context_exchange
from ..deployment import service_health
from ..http_server import (
    DEFAULT_MAX_JSON_BODY_BYTES,
    RequestBodyTooLargeError,
    _normalized_http_route,
)
from ..metrics_prometheus import CONTENT_TYPE as PROMETHEUS_CONTENT_TYPE, render_snapshot
from ..registry import heartbeat_to_dict
from ..telemetry import Telemetry, trace_id_hex
from .groups import GROUP_PATH
from .operator import CREATES_CANCEL_PATH, CREATES_PATH
from .request_parsing import DrainNodePayload, truthy_query_param
from .state import GatewayError, GatewayState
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
        encoded = json.dumps(exc.payload, sort_keys=True).encode("utf-8")
        hdrs = [("Content-Type", "application/json")]
        if exc.headers:
            hdrs.extend((str(k), str(v)) for k, v in exc.headers.items())
        close_conn = not getattr(handler_cls, "allow_http_keep_alive", False)
        return _build_gateway_response(
            exc.status, hdrs, encoded, close_connection=close_conn, trace_id=None,
        )

    async def _run(request: Request, action: Callable[[Any], None], *, auth: str = "operator") -> Response:
        raw_path = request.scope.get("raw_path")
        path_part = raw_path.decode("latin-1") if raw_path else request.url.path
        query_bytes = request.scope.get("query_string", b"")
        target_path = f"{path_part}?{query_bytes.decode('latin-1')}" if query_bytes else path_part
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

    _register_core_routes(app, _run)
    _register_operator_routes(app, _run)
    _register_gpu_job_routes(app, _run)
    _register_resource_routes(app, _run)
    return app


def _register_core_routes(app: FastAPI, run: Any) -> None:
    @app.get("/healthz")
    async def healthz(request: Request) -> Response:
        def _handle(ex: Any) -> None:
            health = service_health("control-plane")
            err = ex.services.registry_refs.usage_health_error()
            if err:
                health["ok"] = False
                health["registry_usage"] = {"ok": False, "error": err}
                ex._write_json(health, status=HTTPStatus.SERVICE_UNAVAILABLE)
            else:
                ex._write_json(health)
        return await run(request, _handle, auth="none")

    @app.post("/v1/nodes/heartbeat")
    async def node_heartbeat(request: Request) -> Response:
        def _handle(ex: Any) -> None:
            try:
                raw = ex._read_json_body()
            except ValueError as exc:
                ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            outcome = ex.services.heartbeats.receive(raw)
            ex._write_json(outcome.payload, status=outcome.status, headers=outcome.headers)
        return await run(request, _handle, auth="heartbeat")

    @app.get("/v1/nodes")
    async def list_nodes(request: Request) -> Response:
        return await run(
            request,
            lambda ex: ex._write_json({
                "nodes": [heartbeat_to_dict(hb) for hb in ex.services.fleet.store.load_heartbeats().values()]
            }),
        )

    @app.get("/v1/demand")
    async def get_demand(request: Request) -> Response:
        return await run(request, lambda ex: ex._write_json(ex._demand_payload()))

    @app.get("/v1/metrics/prometheus")
    async def get_metrics_prometheus(request: Request) -> Response:
        def _handle(ex: Any) -> None:
            body = ex._metrics_response_bytes(full=False, refresh_registry=False)
            ex._write_bytes(
                render_snapshot(json.loads(body)).encode("utf-8"),
                PROMETHEUS_CONTENT_TYPE,
                headers={"Cache-Control": "no-store"},
            )
        return await run(request, _handle)

    @app.get("/v1/metrics")
    async def get_metrics(request: Request) -> Response:
        def _handle(ex: Any) -> None:
            parsed = urlparse(ex.path)
            body = ex._metrics_response_bytes(
                full=truthy_query_param(parsed, "full"),
                refresh_registry=truthy_query_param(parsed, "refresh_registry"),
            )
            ex._write_bytes(body, "application/json", headers={"Cache-Control": "no-store"})
        return await run(request, _handle)

    @app.get("/v1/registry")
    async def get_registry(request: Request) -> Response:
        return await run(request, lambda ex: ex._write_json({"registry": ex.services.images.registry_status()}))

    @app.get("/v1/image-contexts/{digest}")
    async def head_build_context(request: Request, digest: str) -> Response:
        def _handle(ex: Any) -> None:
            try:
                size = ex.build_context_store.size_and_touch(digest)
            except (FileNotFoundError, ValueError):
                ex._write_json({"error": "build context not found"}, status=HTTPStatus.NOT_FOUND)
                return
            ex._write_json({"digest": digest, "size": size, "deduplicated": True})
        return await run(request, _handle)

    @app.put("/v1/image-contexts/{digest}")
    async def put_build_context(request: Request, digest: str) -> Response:
        return await run(request, lambda ex: ex._store_build_context(digest))


def _register_operator_routes(app: FastAPI, run: Any) -> None:
    @app.get(CREATES_PATH)
    async def list_creates(request: Request) -> Response:
        return await run(request, lambda ex: ex._write_json(ex.services.queued_creates.list()))

    @app.post(CREATES_CANCEL_PATH)
    async def cancel_creates(request: Request) -> Response:
        def _handle(ex: Any) -> None:
            try:
                raw = ex._read_json_body()
            except ValueError as exc:
                ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            status, payload = ex.services.queued_creates.cancel(raw)
            ex._write_json(payload, status=status)
        return await run(request, _handle)

    @app.post("/v1/nodes/{job_id}/drain")
    async def drain_node(request: Request, job_id: str) -> Response:
        def _handle(ex: Any) -> None:
            try:
                raw = ex._read_raw_body(max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
                options = DrainNodePayload.model_validate(json.loads(raw) if raw.strip() else {})
            except (ValueError, TypeError) as exc:
                ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            status, payload, headers = ex.services.drains.drain(ex, job_id, evict=options.evict)
            ex._write_json(payload, status=status, headers=headers)
        return await run(request, _handle)

    @app.delete("/v1/nodes/{job_id}/drain")
    async def undrain_node(request: Request, job_id: str) -> Response:
        def _handle(ex: Any) -> None:
            status, payload = ex.services.drains.undrain(job_id)
            ex._write_json(payload, status=status)
        return await run(request, _handle)

    @app.get("/v1/capacity/prepare")
    async def list_prepared_capacity(request: Request) -> Response:
        return await run(
            request,
            lambda ex: ex._write_json({
                "prepared": [item.to_dict() for item in ex.routing_store.prepared_capacity()],
                "demand": ex._demand_payload(),
            }),
        )

    @app.post("/v1/capacity/prepare")
    async def prepare_capacity(request: Request) -> Response:
        return await run(request, lambda ex: ex._prepare_capacity())

    @app.delete("/v1/capacity/prepare/{prepare_id}")
    async def delete_prepared_capacity(request: Request, prepare_id: str) -> Response:
        def _handle(ex: Any) -> None:
            deleted = ex.routing_store.delete_prepared_capacity(prepare_id)
            ex._write_json({
                "ok": True,
                "deleted": deleted.to_dict() if deleted is not None else None,
                "demand": ex._demand_payload(),
            })
        return await run(request, _handle)

    @app.get("/v1/builders/prepare")
    async def list_prepared_builders(request: Request) -> Response:
        return await run(
            request,
            lambda ex: ex._write_json({
                "prepared_builders": [item.to_dict() for item in ex.routing_store.prepared_builders()],
                "demand": ex._demand_payload(),
            }),
        )

    @app.post("/v1/builders/prepare")
    async def prepare_builder(request: Request) -> Response:
        return await run(request, lambda ex: ex._prepare_builder())

    @app.delete("/v1/builders/prepare/{prepare_id}")
    async def delete_prepared_builder(request: Request, prepare_id: str) -> Response:
        def _handle(ex: Any) -> None:
            deleted = ex.routing_store.delete_prepared_builder(prepare_id)
            ex._write_json({
                "ok": True,
                "deleted": deleted.to_dict() if deleted is not None else None,
                "demand": ex._demand_payload(),
            })
        return await run(request, _handle)


def _register_resource_routes(app: FastAPI, run: Any) -> None:
    @app.get("/v1/images")
    async def list_images(request: Request) -> Response:
        return await run(request, lambda ex: ex._write_json(ex.services.images.inventory(ex)))

    @app.get("/v1/images/builds")
    async def list_image_builds(request: Request) -> Response:
        return await run(request, lambda ex: ex._write_json({"builds": ex.services.builds.records_across_nodes(ex)}))

    @app.post("/v1/images/build")
    async def start_image_build(request: Request) -> Response:
        return await run(request, lambda ex: ex._route_image_build())

    @app.post("/v1/images/pull")
    async def pull_image(request: Request) -> Response:
        return await run(request, lambda ex: ex.services.builds.route_image_pull(ex))

    @app.get("/v1/images/builds/{build_key}")
    async def get_image_build(request: Request, build_key: str) -> Response:
        return await run(request, lambda ex: ex.services.builds.get_build(ex, build_key))

    @app.post("/v1/images/builds/{build_key}")
    async def cancel_image_build(request: Request, build_key: str) -> Response:
        def _handle(ex: Any) -> None:
            if build_key.endswith(":cancel") and len(build_key) > len(":cancel"):
                ex.services.builds.cancel_build(ex, build_key[: -len(":cancel")])
            else:
                ex._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)
        return await run(request, _handle)

    @app.post("/v1/image-recipes")
    async def register_image_recipes(request: Request) -> Response:
        return await run(request, lambda ex: ex._register_image_recipes())

    @app.post("/v1/images/ensure")
    async def ensure_images(request: Request) -> Response:
        return await run(request, lambda ex: ex._ensure_images())

    @app.get("/v1/image-index")
    @app.get("/v1/image-index/{subpath:path}")
    async def read_image_index(request: Request, subpath: str = "") -> Response:
        target = f"/v1/image-index/{subpath}" if subpath else "/v1/image-index"
        return await run(request, lambda ex: ex._read_image_index(target))

    @app.get("/v1/sandboxes")
    async def list_sandboxes(request: Request) -> Response:
        return await run(request, lambda ex: ex._handle_list_sandboxes())

    @app.get(f"{GROUP_PATH}/{{group_id}}")
    async def get_sandbox_group(request: Request, group_id: str) -> Response:
        def _handle(ex: Any) -> None:
            status, payload = ex.services.groups.status(group_id)
            ex._write_json(payload, status=status)
        return await run(request, _handle)

    @app.delete(f"{GROUP_PATH}/{{group_id}}")
    async def delete_sandbox_group(request: Request, group_id: str) -> Response:
        def _handle(ex: Any) -> None:
            status, payload, headers = ex.services.groups.delete(ex, group_id)
            ex._write_json(payload, status=status, headers=headers)
        return await run(request, _handle)

    @app.post("/v1/sandboxes/{sandbox_id}/migration")
    async def migrate_sandbox(request: Request, sandbox_id: str) -> Response:
        return await run(request, lambda ex: ex.services.migrations.migrate_sandbox(ex, sandbox_id))

    @app.delete("/v1/sandboxes/{sandbox_id}/migration")
    async def cancel_sandbox_migration(request: Request, sandbox_id: str) -> Response:
        return await run(request, lambda ex: ex.services.migrations.cancel_migration(ex, sandbox_id))

    @app.post("/v1/sandboxes/{sandbox_id}/detach")
    async def detach_sandbox(request: Request, sandbox_id: str) -> Response:
        return await run(request, lambda ex: ex.services.migrations.detach_sandbox(ex, sandbox_id))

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


def _gpu_job_handle(ex: Any, action: Callable[[Any], tuple[HTTPStatus, dict[str, Any] | None]]) -> None:
    from ..gpu_jobs import GpuJobConflictError, GpuJobError, GpuJobLeaseError, GpuJobNotFoundError

    service = ex.gpu_jobs_service
    if service is None:
        ex._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)
        return
    try:
        status, payload = action(service)
    except (ValueError, json.JSONDecodeError) as exc:
        ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
        return
    except GpuJobNotFoundError as exc:
        ex._write_json({"error": str(exc), "error_code": "gpu_job_not_found"}, status=HTTPStatus.NOT_FOUND)
        return
    except GpuJobConflictError as exc:
        ex._write_json({"error": str(exc), "error_code": "gpu_job_conflict"}, status=HTTPStatus.CONFLICT)
        return
    except GpuJobLeaseError as exc:
        ex._write_json({"error": str(exc), "error_code": "gpu_job_lease_mismatch"}, status=HTTPStatus.CONFLICT)
        return
    except GpuJobError as exc:
        ex._write_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
        return
    if payload is None:
        ex._write_empty(int(status))
    else:
        ex._write_json(payload, status=status)


def _register_gpu_job_routes(app: FastAPI, run: Any) -> None:
    from ..gpu_jobs import GpuJobSpec

    @app.post("/v1/gpu-jobs")
    async def submit_gpu_job(request: Request) -> Response:
        return await run(request, lambda ex: _gpu_job_handle(
            ex, lambda svc: (HTTPStatus.CREATED, svc.submit(GpuJobSpec.from_dict(ex._read_json_body()))),
        ))

    @app.post("/v1/gpu-jobs:claim")
    async def claim_gpu_job(request: Request) -> Response:
        def _act(ex: Any, svc: Any) -> tuple[HTTPStatus, dict[str, Any] | None]:
            body = ex._read_json_body()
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
        return await run(request, lambda ex: _gpu_job_handle(ex, lambda svc: _act(ex, svc)))

    @app.get("/v1/gpu-jobs/queue")
    async def gpu_job_queue(request: Request) -> Response:
        return await run(request, lambda ex: _gpu_job_handle(
            ex,
            lambda svc: (HTTPStatus.OK, {"queued_jobs": [
                {**row, "gpu": row["gpu"].to_dict() if hasattr(row.get("gpu"), "to_dict") else row.get("gpu")}
                for row in svc.queued_job_snapshots()
            ]}),
        ))

    @app.get("/v1/gpu-jobs/{job_id}")
    async def get_gpu_job(request: Request, job_id: str) -> Response:
        return await run(request, lambda ex: _gpu_job_handle(ex, lambda svc: (HTTPStatus.OK, svc.get(job_id))))

    @app.get("/v1/gpu-jobs/{job_id}/events")
    async def get_gpu_job_events(request: Request, job_id: str, after: str = "0") -> Response:
        return await run(request, lambda ex: _gpu_job_handle(
            ex, lambda svc: (HTTPStatus.OK, {"job_id": job_id, "events": svc.events(job_id, after=_gpu_job_int(after, 0))}),
        ))

    @app.post("/v1/gpu-jobs/{job_id}/cancel")
    async def cancel_gpu_job(request: Request, job_id: str) -> Response:
        return await run(request, lambda ex: _gpu_job_handle(ex, lambda svc: (HTTPStatus.OK, svc.cancel(job_id))))

    def _worker_lease(body: dict[str, Any]) -> dict[str, str]:
        return {
            "worker_id": str(body.get("worker_id") or "").strip(),
            "lease_token": str(body.get("lease_token") or "").strip(),
        }

    @app.post("/v1/gpu-jobs/{job_id}/heartbeat")
    async def heartbeat_gpu_job(request: Request, job_id: str) -> Response:
        return await run(request, lambda ex: _gpu_job_handle(
            ex, lambda svc: (HTTPStatus.OK, svc.heartbeat(job_id, **_worker_lease(ex._read_json_body()))),
        ))

    @app.post("/v1/gpu-jobs/{job_id}/events")
    async def append_gpu_job_event(request: Request, job_id: str) -> Response:
        def _act(ex: Any, svc: Any) -> tuple[HTTPStatus, dict[str, Any]]:
            body = ex._read_json_body()
            ev = svc.append_event(
                job_id, **_worker_lease(body),
                stream=str(body.get("stream") or "stdout").strip(),
                data=str(body.get("data") or ""),
            )
            return HTTPStatus.OK, {"ok": True, "event": ev}
        return await run(request, lambda ex: _gpu_job_handle(ex, lambda svc: _act(ex, svc)))

    @app.post("/v1/gpu-jobs/{job_id}/commit")
    async def commit_gpu_job(request: Request, job_id: str) -> Response:
        def _act(ex: Any, svc: Any) -> tuple[HTTPStatus, dict[str, Any]]:
            body = ex._read_json_body()
            raw_exit = body.get("exit_code")
            return HTTPStatus.OK, svc.commit(
                job_id, **_worker_lease(body),
                status=str(body.get("status") or "").strip(),
                exit_code=None if raw_exit is None else _gpu_job_int(raw_exit),
                stdout_tail=str(body.get("stdout_tail") or ""),
                error=str(body.get("error") or ""),
                output_uploaded=bool(body.get("output_uploaded", False)),
            )
        return await run(request, lambda ex: _gpu_job_handle(ex, lambda svc: _act(ex, svc)))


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
