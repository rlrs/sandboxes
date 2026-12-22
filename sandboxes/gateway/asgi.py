"""Gateway HTTP routes. FastAPI runs synchronous handlers in its worker pool.

The event loop handles queue waits, worker polls, buffered uploads and downloads.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, contextmanager, nullcontext
from http import HTTPStatus
import io
import json
import socket
import threading
from typing import Any
from urllib.parse import parse_qs, quote, urlparse
from uuid import uuid4

import anyio
from anyio.to_thread import run_sync
from fastapi import Depends, FastAPI, Request
from fastapi.routing import APIRoute
from fastapi.responses import Response, StreamingResponse
import httpx
from opentelemetry.trace import SpanKind
from starlette.datastructures import Headers
import uvicorn

from ..build_context_store import ContentLengthReader
from ..deployment import service_health
from ..exec_routing import ExecRouteUnavailable
from ..http_server import (
    DEFAULT_MAX_JSON_BODY_BYTES,
    RequestBodyTooLargeError,
    _normalized_http_route,
    decode_json_body,
    request_content_length,
)
from ..metrics import build_metrics_snapshot
from ..metrics_prometheus import CONTENT_TYPE as PROMETHEUS_CONTENT_TYPE, render_snapshot
from ..registry import heartbeat_to_dict
from ..routing import MAX_PREPARED_CAPACITY_COUNT, PlacementCommandRejected, RoutingUnavailable
from ..telemetry import trace_id_hex
from .auth import is_sdk_api_request, token_matches
from .create import create_sandbox_group_request, create_sandbox_request
from .fleet import (
    list_sandbox_statuses,
    list_sandboxes_across_nodes,
    list_sandboxes_from_cache,
)
from .groups import GROUP_PATH
from .image_recipes import (
    ensure_images as ensure_image_recipes,
    read_image_index as read_image_index_view,
    register_image_recipes as register_image_recipes_store,
)
from .operator import CREATES_CANCEL_PATH, CREATES_PATH, demand_payload
from .registry_refs import RegistryImageReferenceUnavailable
from .request_parsing import (
    DrainNodePayload,
    PrepareBuilderPayload,
    PrepareCapacityPayload,
    exec_session_id_from_path,
    prepared_resources_from_payload,
    sandbox_id_from_path,
    truthy_query_param,
    validate_prepared_resources,
)
from .sandbox_proxy import DEFAULT_MAX_PROXY_BODY_BYTES, DeferredNodeRpc, ProxyCall, ProxyResult
from .state import (
    HOP_BY_HOP_RESPONSE_HEADERS,
    GatewayError,
    GatewayResponse,
    GatewayState,
    PlacementWait,
    image_resolution_error,
)
from .node_rpc import (
    PROXY_STREAM_CHUNK_BYTES,
    ProxiedResponse,
    async_proxy,
    make_async_node_client,
    node_request_headers,
    proxy_content_length,
)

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


def _response_headers(pairs: Any, close_connection: bool) -> dict[str, str]:
    headers = {k: v for k, v in dict(pairs).items() if k.lower() not in HOP_BY_HOP_RESPONSE_HEADERS}
    if close_connection:
        headers["Connection"] = "close"
    return headers


def _response_from_gateway(result: GatewayResponse, *, close_connection: bool = False) -> Response:
    headers = _response_headers(result.headers, close_connection or result.close_connection)
    return Response(result.body, status_code=int(result.status), headers=headers)


def _proxied_response(proxied: ProxiedResponse, *, close_connection: bool = False) -> Response:
    return _response_from_gateway(GatewayResponse.from_proxied(proxied), close_connection=close_connection)


async def _deferred_response(server: UvicornGatewayServer, deferred: DeferredNodeRpc) -> Response:
    with server.tracking(deferred):
        try:
            proxied = await async_proxy(
                server._ensure_node_client(), method=deferred.method, url=deferred.url, headers=deferred.headers,
                body=deferred.body, timeout_seconds=deferred.timeout, stream=deferred.stream,
            )
            if isinstance(proxied, httpx.Response):
                return await _stream_download(proxied)
            if deferred.project is not None:
                proxied = await run_sync(deferred.project, proxied) or proxied
            return _proxied_response(proxied, close_connection=not deferred.stream)
        finally:
            if deferred.release is not None:
                deferred.release()


async def _stream_download(upstream: httpx.Response) -> StreamingResponse:
    try:
        length = proxy_content_length(upstream.headers)
    except ValueError as exc:
        await upstream.aclose()
        raise GatewayError(HTTPStatus.BAD_GATEWAY, f"invalid upstream node response: {exc}") from exc

    async def body_iter():
        try:
            async for chunk in upstream.aiter_bytes(PROXY_STREAM_CHUNK_BYTES):
                yield chunk
        finally:
            await upstream.aclose()

    headers = _response_headers(upstream.headers, close_connection=length is None)
    if length is not None:
        headers["Content-Length"] = str(length)
    return StreamingResponse(body_iter(), status_code=upstream.status_code, headers=headers)


def _request_target_path(request: Request) -> str:
    raw_path = request.scope.get("raw_path")
    path_part = raw_path.decode("latin-1") if raw_path else request.url.path
    query_bytes = request.scope.get("query_string", b"")
    return f"{path_part}?{query_bytes.decode('latin-1')}" if query_bytes else path_part


@contextmanager
def _invalid_request(status: int = HTTPStatus.BAD_REQUEST, error_code: str | None = None):
    try:
        yield
    except (ValueError, TypeError) as exc:
        raise GatewayError(status, str(exc), error_code=error_code) from exc


async def _read_raw_body(
    request: Request, *, max_bytes: int, status: int = HTTPStatus.BAD_REQUEST, error_code: str | None = None,
) -> bytes:
    with _invalid_request(status, error_code):
        length = request_content_length(request.headers, max_bytes=max_bytes)
        body = await request.body() if length else b""
        if len(body) != length:
            raise ValueError("request body ended before Content-Length bytes were read")
        return body


async def _read_json_body(
    request: Request, *, max_bytes: int = DEFAULT_MAX_JSON_BODY_BYTES,
    status: int = HTTPStatus.BAD_REQUEST, error_code: str | None = None,
) -> Any:
    body = await _read_raw_body(request, max_bytes=max_bytes, status=status, error_code=error_code)
    with _invalid_request(status, error_code):
        return decode_json_body(body)


def _json_response(payload: Any, *, status: int = HTTPStatus.OK, headers: dict[str, str] | None = None) -> Response:
    return _response_from_gateway(GatewayResponse.json(payload, status=status, headers=headers), close_connection=True)


def _service_response(status: int, payload: Any, headers: dict[str, str] | None = None) -> Response:
    return _json_response(payload, status=status, headers=headers)


def _bytes_response(body: bytes, content_type: str, *, headers: dict[str, str] | None = None) -> Response:
    return Response(body, headers={"Content-Type": content_type, "Connection": "close", **(headers or {})})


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
    state: GatewayState,
    sandbox_id: str,
) -> tuple[int, dict[str, Any]]:
    path = f"/v1/sandboxes/{quote(sandbox_id, safe='')}"
    try:
        status, _headers, raw = run_sandbox_proxy_sync(
            state, method="DELETE", path=path, sandbox_id=sandbox_id,
        )
    except OSError as exc:
        return HTTPStatus.SERVICE_UNAVAILABLE, {"error": f"in-process delete failed: {exc}"}
    try:
        payload = json.loads(raw) if raw else {}
    except ValueError:
        payload = {}
    return status, payload if isinstance(payload, dict) else {}


def _check_request_auth(request: Request, state: GatewayState) -> None:
    # Only the registered route can select a credential exception.
    route = request.scope["route"].path
    if state.disable_auth or route == "/healthz":
        return
    if route == "/v1/nodes/heartbeat":
        if token_matches(request.headers, state.heartbeat_bearer_token, allow_ucloud_sandbox_header=False):
            return
    else:
        if token_matches(request.headers, state.gateway_bearer_token, allow_ucloud_sandbox_header=True):
            return
        if token_matches(request.headers, state.sandbox_api_token, allow_ucloud_sandbox_header=True):
            if is_sdk_api_request(request.method, urlparse(_request_target_path(request)).path):
                return
            raise GatewayError(HTTPStatus.FORBIDDEN, "sandbox API key is not authorized for this endpoint")
    raise GatewayError(HTTPStatus.UNAUTHORIZED, "unauthorized", headers={"WWW-Authenticate": "Bearer"})


async def _await_placement(state: GatewayState, server: UvicornGatewayServer, wait: PlacementWait) -> Response:
    with server.tracking(wait):
        status, headers, body = await state.placement_queue.response(
            wait.kind, wait.sandbox_id, wait.path, wait.headers, wait.body,
        )
        return Response(body, status_code=int(status), headers=_response_headers(headers, True))


_REQUEST_ERRORS = (
    GatewayError, ExecRouteUnavailable, RequestBodyTooLargeError,
    PlacementCommandRejected, RoutingUnavailable, RegistryImageReferenceUnavailable,
)


def _error_response(exc: Exception) -> GatewayResponse:
    """HTTP and in-process commands report the same failures and retry headers."""
    if isinstance(exc, (GatewayError, ExecRouteUnavailable)):
        return GatewayResponse.json(exc.payload, status=exc.status, headers=exc.headers)
    if isinstance(exc, RequestBodyTooLargeError):
        return GatewayResponse.json({"error": str(exc)}, status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE, close_connection=True)
    if isinstance(exc, PlacementCommandRejected):
        return GatewayResponse.json(
            {"error": str(exc), "error_code": "placement_command_rejected", "retryable": False},
            status=HTTPStatus.CONFLICT,
        )
    if isinstance(exc, RegistryImageReferenceUnavailable):
        return GatewayResponse.json(
            {"error": "registry image-use state is unavailable", "retryable": True},
            status=HTTPStatus.SERVICE_UNAVAILABLE, headers={"Retry-After": "2"},
        )
    if isinstance(exc, RoutingUnavailable):
        return GatewayResponse.json(
            {"error": "routing state unavailable", "retryable": True}, status=HTTPStatus.SERVICE_UNAVAILABLE,
        )
    raise exc


async def _serve_request(
    request: Request, handler: Callable[[Request], Awaitable[Response]], state: GatewayState,
) -> Response:
    async def invoke() -> Response:
        try:
            _check_request_auth(request, state)
            response = await handler(request)
        except _REQUEST_ERRORS as exc:
            response = _response_from_gateway(_error_response(exc))
        if not state.allow_http_keep_alive:
            response.headers.setdefault("Connection", "close")
        return response

    telemetry = state.telemetry
    if not telemetry or not telemetry.enabled:
        return await invoke()
    path = urlparse(_request_target_path(request)).path
    route, attributes = _normalized_http_route(path)
    attributes.update({"http.request.method": request.method, "http.route": route, "url.path": path})
    length = request.headers.get("Content-Length")
    if length and length.isdigit():
        attributes["http.request.body.size"] = int(length)
    with telemetry.span(
        f"{request.method} {route}", metric_operation="http.server.request", kind=SpanKind.SERVER,
        parent_context=telemetry.extracted_context(dict(request.headers.items())), attributes=attributes,
    ) as span:
        trace_id = trace_id_hex()
        response = await invoke()
        if trace_id:
            response.headers.setdefault("X-UCloud-Trace-Id", trace_id)
        span.set_attribute("http.response.status_code", response.status_code)
        if response.status_code >= 500:
            span.status = "error"
        return response


def create_gateway_app(state: GatewayState, server: UvicornGatewayServer) -> FastAPI:
    """Create the FastAPI ASGI app wired to ``state`` and ``server``."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        server._node_client = make_async_node_client()
        if state.telemetry is not None and state.telemetry.enabled:
            state.telemetry.observe_event_loop_lag(asyncio.get_running_loop(), "gateway-http-io")
        try:
            yield
        finally:
            client = server._node_client
            server._node_client = None
            if client is not None:
                await client.aclose()

    app = FastAPI(title="ucloud-sandbox-gateway", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    class GatewayRoute(APIRoute):
        def get_route_handler(self):
            handler = super().get_route_handler()

            async def wrapped(request: Request) -> Response:
                return await _serve_request(request, handler, state)

            return wrapped

    app.router.route_class = GatewayRoute

    def delete_sandbox(sandbox_id: str) -> tuple[int, dict[str, Any]]:
        return _delete_sandbox_in_process(state, sandbox_id)

    _register_core_routes(app, state)
    _register_operator_routes(app, state, delete_sandbox)
    _register_prepare_routes(app, state)
    _register_gpu_job_routes(app, state)
    _register_image_routes(app, state)
    _register_sandbox_routes(app, state, server, delete_sandbox)
    _register_exec_and_fallback_routes(app, state, server)
    return app


def _register_core_routes(app: FastAPI, state: GatewayState) -> None:
    @app.get("/healthz")
    def healthz() -> Response:
        health = service_health("control-plane")
        if err := state.services.registry_refs.usage_health_error():
            health.update(ok=False, registry_usage={"ok": False, "error": err})
            return _json_response(health, status=HTTPStatus.SERVICE_UNAVAILABLE)
        return _json_response(health)

    @app.post("/v1/nodes/heartbeat")
    async def node_heartbeat(request: Request) -> Response:
        raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
        outcome = await run_sync(state.services.heartbeats.receive, raw)
        return _json_response(outcome.payload, status=outcome.status, headers=outcome.headers)

    @app.get("/v1/nodes")
    def list_nodes() -> Response:
        heartbeats = state.services.fleet.store.load_heartbeats()
        return _json_response({"nodes": [heartbeat_to_dict(hb) for hb in heartbeats.values()]})

    @app.get("/v1/demand")
    def get_demand() -> Response:
        return _json_response(demand_payload(state.routing_store))

    @app.get("/v1/metrics/prometheus")
    def get_metrics_prometheus() -> Response:
        body = _metrics_response_bytes(state, full=False, refresh_registry=False)
        return _bytes_response(render_snapshot(json.loads(body)).encode(), PROMETHEUS_CONTENT_TYPE,
                               headers={"Cache-Control": "no-store"})

    @app.get("/v1/metrics")
    def get_metrics(request: Request) -> Response:
        parsed = urlparse(_request_target_path(request))
        body = _metrics_response_bytes(
            state, full=truthy_query_param(parsed, "full"), refresh_registry=truthy_query_param(parsed, "refresh_registry"),
        )
        return _bytes_response(body, "application/json", headers={"Cache-Control": "no-store"})

    @app.get("/v1/registry")
    def get_registry() -> Response:
        return _json_response({"registry": state.services.images.registry_status()})

    @app.get("/v1/image-contexts/{digest}")
    def head_build_context(digest: str) -> Response:
        try:
            size = state.build_context_store.size_and_touch(digest)
        except (FileNotFoundError, ValueError) as exc:
            raise GatewayError(HTTPStatus.NOT_FOUND, "build context not found") from exc
        return _json_response({"digest": digest, "size": size, "deduplicated": True})

    @app.put("/v1/image-contexts/{digest}")
    def put_build_context(request: Request, digest: str) -> Response:
        content_type = (request.headers.get("Content-Type") or "").split(";", 1)[0]
        if content_type.strip().lower() != "application/gzip":
            return _json_response({"error": "build contexts require Content-Type: application/gzip"},
                                  status=HTTPStatus.UNSUPPORTED_MEDIA_TYPE)
        store = state.build_context_store
        try:
            length = request_content_length(request.headers, max_bytes=store.max_blob_bytes)
            reader = ContentLengthReader(_AsgiBodyReader(request), length)
            result = store.put_with_status(digest, reader, content_length=length)
            store.gc(protected=(digest,))
        except RequestBodyTooLargeError:
            raise
        except (OSError, ValueError) as exc:
            return _json_response({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
        return _json_response(
            {"digest": digest, "size": length, "deduplicated": result.deduplicated},
            status=HTTPStatus.OK if result.deduplicated else HTTPStatus.CREATED,
        )


def _register_operator_routes(app: FastAPI, state: GatewayState, delete_sandbox: Callable) -> None:
    @app.get(CREATES_PATH)
    def list_creates() -> Response:
        return _json_response(state.services.queued_creates.list())

    @app.post(CREATES_CANCEL_PATH)
    async def cancel_creates(request: Request) -> Response:
        raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes)
        result = await run_sync(state.services.queued_creates.cancel, raw)
        return _service_response(*result)

    @app.post("/v1/nodes/{job_id}/drain")
    async def drain_node(request: Request, job_id: str) -> Response:
        raw = await _read_raw_body(request, max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
        with _invalid_request():
            options = DrainNodePayload.model_validate(json.loads(raw) if raw.strip() else {})
        result = await run_sync(lambda: state.services.drains.drain(delete_sandbox, job_id, evict=options.evict))
        return _service_response(*result)

    @app.delete("/v1/nodes/{job_id}/drain")
    def undrain_node(job_id: str) -> Response:
        return _service_response(*state.services.drains.undrain(job_id))


def _register_prepare_routes(app: FastAPI, state: GatewayState) -> None:
    store = state.routing_store

    def prepared(*, status: int = HTTPStatus.OK, **payload: Any) -> Response:
        return _json_response({**payload, "demand": demand_payload(store)}, status=status)

    def removed(item: Any) -> Response:
        return prepared(ok=True, deleted=item.to_dict() if item is not None else None)

    @app.get("/v1/capacity/prepare")
    def list_prepared_capacity() -> Response:
        return prepared(prepared=[item.to_dict() for item in store.prepared_capacity()])

    @app.delete("/v1/capacity/prepare/{prepare_id}")
    def delete_prepared_capacity(prepare_id: str) -> Response:
        return removed(store.delete_prepared_capacity(prepare_id))

    @app.get("/v1/builders/prepare")
    def list_prepared_builders() -> Response:
        return prepared(prepared_builders=[item.to_dict() for item in store.prepared_builders()])

    @app.delete("/v1/builders/prepare/{prepare_id}")
    def delete_prepared_builder(prepare_id: str) -> Response:
        return removed(store.delete_prepared_builder(prepare_id))

    async def read_payload(request: Request) -> Any:
        return await _read_json_body(request, max_bytes=state.max_json_body_bytes)

    @app.post("/v1/capacity/prepare")
    def prepare_capacity(request: Request, raw: Any = Depends(read_payload)) -> Response:
        with _invalid_request():
            if not isinstance(raw, dict):
                raise ValueError("prepare payload must be a JSON object")
            parsed = PrepareCapacityPayload.model_validate(raw)
            if parsed.count > MAX_PREPARED_CAPACITY_COUNT:
                raise ValueError(f"count cannot exceed {MAX_PREPARED_CAPACITY_COUNT}.")
            resources = prepared_resources_from_payload(raw)
            validate_prepared_resources(resources)
        image = parsed.image.strip()
        if image:
            image, error = state.resolve_request_image_reference(image, headers=request.headers)
            if error is not None:
                raise image_resolution_error(error)
            image, _ = state.external_image_import(image, wait=False)
        item = store.upsert_prepared_capacity(
            parsed.id or f"prep-{uuid4().hex[:16]}", resources, count=parsed.count,
            ttl_seconds=parsed.ttl_seconds, image=image,
        )
        return prepared(status=HTTPStatus.CREATED, prepare=item.to_dict())

    @app.post("/v1/builders/prepare")
    def prepare_builder(raw: Any = Depends(read_payload)) -> Response:
        with _invalid_request():
            if not isinstance(raw, dict):
                raise ValueError("builder prepare payload must be a JSON object")
            parsed = PrepareBuilderPayload.model_validate(raw)
        item = store.upsert_prepared_builder(
            parsed.id or f"builder-prep-{uuid4().hex[:16]}", count=parsed.count, ttl_seconds=parsed.ttl_seconds,
        )
        return prepared(status=HTTPStatus.CREATED, prepare=item.to_dict())


def _register_image_routes(app: FastAPI, state: GatewayState) -> None:
    @app.get("/v1/images")
    def list_images() -> Response:
        return _json_response(state.services.images.inventory(state))

    @app.get("/v1/images/builds")
    def list_image_builds() -> Response:
        return _json_response({"builds": state.services.builds.records_across_nodes(state)})

    async def image_body(request: Request) -> Any:
        body = await _read_raw_body(request, max_bytes=state.max_json_body_bytes)
        with _invalid_request():
            return json.loads(body.decode("utf-8")) if body else None

    @app.post("/v1/images/build")
    def start_image_build(raw: Any = Depends(image_body)) -> Response:
        if not isinstance(raw, dict):
            raise GatewayError(HTTPStatus.BAD_REQUEST, "image build payload must be a JSON object")
        return _response_from_gateway(state.services.builds.dispatch_build(state, raw))

    @app.post("/v1/images/pull")
    def pull_image(request: Request, raw: Any = Depends(image_body)) -> Response:
        return _json_response(state.services.builds.route_image_pull(state, raw, headers=request.headers))

    @app.get("/v1/images/builds/{build_key}")
    def get_image_build(build_key: str) -> Response:
        return _json_response(state.services.builds.get_build(state, build_key))

    @app.post("/v1/images/builds/{build_key}")
    def cancel_image_build(build_key: str) -> Response:
        if not (build_key.endswith(":cancel") and len(build_key) > len(":cancel")):
            raise GatewayError(HTTPStatus.NOT_FOUND, "not found")
        return _service_response(*state.services.builds.cancel_build(state, build_key.removesuffix(":cancel")))

    @app.post("/v1/image-recipes")
    async def register_image_recipes(request: Request) -> Response:
        raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes, error_code="invalid_image_recipe")
        return _json_response(await run_sync(register_image_recipes_store, state, raw))

    @app.post("/v1/images/ensure")
    async def ensure_images(request: Request) -> Response:
        raw = await _read_json_body(request, max_bytes=state.max_json_body_bytes, error_code="invalid_ensure_request")
        return _json_response(await run_sync(ensure_image_recipes, state, raw))

    @app.get("/v1/image-index")
    @app.get("/v1/image-index/{subpath:path}")
    def read_image_index(request: Request, subpath: str = "") -> Response:
        target = f"/v1/image-index/{subpath}" if subpath else "/v1/image-index"
        query = {key: values[-1] for key, values in parse_qs(urlparse(_request_target_path(request)).query).items()}
        return _json_response(read_image_index_view(state, target, query))


_CREATE_HANDLERS = {"/v1/sandboxes": create_sandbox_request, GROUP_PATH: create_sandbox_group_request}


def _register_sandbox_routes(
    app: FastAPI, state: GatewayState, server: UvicornGatewayServer, delete_sandbox: Callable,
) -> None:
    @app.post("/v1/sandboxes")
    @app.post(GROUP_PATH)
    async def create_sandbox(request: Request) -> Response:
        path = request.scope["route"].path
        body = await _read_raw_body(request, max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)

        def create() -> GatewayResponse | PlacementWait:
            with _placement_claim(state, request.headers, path, body):
                return _CREATE_HANDLERS[path](state, body, headers=request.headers, placement_worker=state.placement_worker)

        result = await run_sync(create)
        if isinstance(result, PlacementWait):
            return await _await_placement(state, server, result)
        return _response_from_gateway(result)

    @app.get("/v1/sandboxes")
    def list_sandboxes(request: Request) -> Response:
        parsed = urlparse(_request_target_path(request))
        query = parse_qs(parsed.query, keep_blank_values=True)
        view = query.get("view", ["full"])
        if view == ["status"]:
            from ..fleet_reader import status_ids
            with _invalid_request():
                ids = status_ids(query.get("id", []))
                if truthy_query_param(parsed, "refresh"):
                    raise ValueError("status view does not support refresh")
            return _bytes_response(list_sandbox_statuses(state, ids), "application/json")
        if view != ["full"]:
            raise GatewayError(HTTPStatus.BAD_REQUEST, "view must be full or status")
        if "id" in query:
            raise GatewayError(HTTPStatus.BAD_REQUEST, "id filters require view=status")
        if truthy_query_param(parsed, "refresh"):
            return _json_response(list_sandboxes_across_nodes(state))
        return _bytes_response(list_sandboxes_from_cache(state), "application/json")

    @app.get(f"{GROUP_PATH}/{{group_id}}")
    def get_sandbox_group(group_id: str) -> Response:
        return _service_response(*state.services.groups.status(group_id))

    @app.delete(f"{GROUP_PATH}/{{group_id}}")
    def delete_sandbox_group(group_id: str) -> Response:
        return _service_response(*state.services.groups.delete(delete_sandbox, group_id))

    async def migration_body(request: Request) -> Any:
        return await _read_json_body(request, max_bytes=state.max_json_body_bytes, status=HTTPStatus.CONFLICT)

    @app.post("/v1/sandboxes/{sandbox_id}/migration")
    def migrate_sandbox(sandbox_id: str, raw: Any = Depends(migration_body)) -> Response:
        return _json_response(state.services.migrations.migrate_sandbox(state, sandbox_id, raw))

    @app.delete("/v1/sandboxes/{sandbox_id}/migration")
    def cancel_sandbox_migration(sandbox_id: str) -> Response:
        state.services.migrations.cancel_migration(sandbox_id)
        return _json_response({})

    @app.post("/v1/sandboxes/{sandbox_id}/detach")
    def detach_sandbox(sandbox_id: str, raw: Any = Depends(migration_body)) -> Response:
        return _json_response(state.services.migrations.detach_sandbox(state, sandbox_id, raw))


def _placement_claim(state: GatewayState, headers: Headers, path: str, body: bytes | None):
    if not state.placement_worker or body is None:
        return nullcontext()
    return state.routing_store.command_execution(
        headers.get("X-UCloud-Placement-Command"), headers.get("X-UCloud-Placement-Claim"), path, body,
    )


def _register_exec_and_fallback_routes(app: FastAPI, state: GatewayState, server: UvicornGatewayServer) -> None:
    async def _handle_exec(request: Request, session_id: str, path: str) -> Response:
        method = request.method.upper()
        route, heartbeat = await run_sync(
            lambda: state.exec_routing.resolve(
                session_id, refresh=lambda hb: state.services.sandbox_proxy.refresh_worker(state, hb),
            )
        )
        body = None
        if method in {"POST", "PUT", "PATCH"}:
            body = await _read_raw_body(request, max_bytes=DEFAULT_MAX_PROXY_BODY_BYTES)
        if method == "GET" and urlparse(path).path.endswith("/events"):
            if request.headers.get("Transfer-Encoding") or request.headers.get("Content-Length", "0") != "0":
                raise GatewayError(HTTPStatus.BAD_REQUEST, "event polls must not contain a request body")
            headers = node_request_headers(
                forwarded_headers=request.headers, node_token=state.node_control_bearer_token, telemetry=state.telemetry,
            )
            poll = DeferredNodeRpc(route.node_url.rstrip("/") + path, method, headers)
            return await _deferred_response(server, poll)
        allow_ka = state.services.fleet.body_keepalive_origin(heartbeat) == route.node_url.rstrip("/")
        response = await run_sync(lambda: state.proxy_request(
            route.node_url, path, method=method, body=body,
            forwarded_headers=request.headers, allow_body_keep_alive=allow_ka,
        ))
        return _proxied_response(response)

    @app.api_route("/{full_path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"])
    async def dispatch_sandbox_or_exec(request: Request) -> Response:
        from ..http_contract import match_sandbox_http_route

        target = _request_target_path(request)
        path = urlparse(target).path
        method = request.method.upper()
        sandbox_id = sandbox_id_from_path(path)
        if sandbox_id is None:
            session_id = exec_session_id_from_path(path)
            if session_id is not None:
                return await _handle_exec(request, session_id, target)
            raise GatewayError(HTTPStatus.NOT_FOUND, "not found")

        body = None
        if state.placement_worker and method == "POST":
            action = match_sandbox_http_route(method, path)
            if action is not None and action.action == "wake":
                body = await _read_raw_body(request, max_bytes=DEFAULT_MAX_JSON_BODY_BYTES)
        call = ProxyCall(
            state, method, target, request.headers, io.BytesIO(body) if body is not None else _AsgiBodyReader(request),
            placement_worker=state.placement_worker,
        )

        def proxy() -> ProxyResult:
            with _placement_claim(state, request.headers, path, body):
                return state.services.sandbox_proxy.route_sandbox_request(call, sandbox_id, path)

        result = await run_sync(proxy)
        if isinstance(result, PlacementWait):
            return await _await_placement(state, server, result)
        if isinstance(result, GatewayResponse):
            return _response_from_gateway(result)
        return await _deferred_response(server, result)


def _gpu_job_int(raw: object, default: int = 0) -> int:
    if raw in (None, ""):
        return default
    if isinstance(raw, bool):
        raise ValueError("expected integer, got boolean")
    return int(raw)  # type: ignore[arg-type]


def _register_gpu_job_routes(app: FastAPI, state: GatewayState) -> None:
    from ..gpu_jobs import GpuJobConflictError, GpuJobError, GpuJobLeaseError, GpuJobNotFoundError, GpuJobSpec

    @contextmanager
    def jobs():
        if state.gpu_jobs_service is None:
            raise GatewayError(HTTPStatus.NOT_FOUND, "not found")
        try:
            yield state.gpu_jobs_service
        except ValueError as exc:
            raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
        except GpuJobNotFoundError as exc:
            raise GatewayError(HTTPStatus.NOT_FOUND, str(exc), error_code="gpu_job_not_found") from exc
        except GpuJobConflictError as exc:
            raise GatewayError(HTTPStatus.CONFLICT, str(exc), error_code="gpu_job_conflict") from exc
        except GpuJobLeaseError as exc:
            raise GatewayError(HTTPStatus.CONFLICT, str(exc), error_code="gpu_job_lease_mismatch") from exc
        except GpuJobError as exc:
            raise GatewayError(HTTPStatus.INTERNAL_SERVER_ERROR, str(exc)) from exc

    async def job_body(request: Request) -> Any:
        return await _read_json_body(request)

    def lease(body: dict[str, Any]) -> dict[str, str]:
        return {
            "worker_id": str(body.get("worker_id") or "").strip(),
            "lease_token": str(body.get("lease_token") or "").strip(),
        }

    @app.post("/v1/gpu-jobs")
    def submit_gpu_job(body: Any = Depends(job_body)) -> Response:
        with jobs() as svc:
            return _json_response(svc.submit(GpuJobSpec.from_dict(body)), status=HTTPStatus.CREATED)

    @app.post("/v1/gpu-jobs:claim")
    def claim_gpu_job(body: Any = Depends(job_body)) -> Response:
        with jobs() as svc:
            worker_id = str(body.get("worker_id") or "").strip()
            if not worker_id:
                return _json_response({"error": "worker_id is required"}, status=HTTPStatus.BAD_REQUEST)
            claimed = svc.claim(
                worker_id, pool_name=str(body.get("pool") or body.get("pool_name") or "").strip(),
                gpu_model=str(body.get("gpu_model") or "").strip(),
                gpu_count=_gpu_job_int(body.get("gpu_count"), 1),
                gpu_vram_mb=_gpu_job_int(body.get("gpu_vram_mb"), 0),
            )
            if claimed is None:
                return Response(status_code=HTTPStatus.NO_CONTENT, headers={"Connection": "close"})
            return _json_response({"job": claimed})

    @app.get("/v1/gpu-jobs/queue")
    def gpu_job_queue() -> Response:
        with jobs() as svc:
            return _json_response({"queued_jobs": [
                {**row, "gpu": row["gpu"].to_dict() if hasattr(row.get("gpu"), "to_dict") else row.get("gpu")}
                for row in svc.queued_job_snapshots()
            ]})

    @app.get("/v1/gpu-jobs/{job_id}")
    def get_gpu_job(job_id: str) -> Response:
        with jobs() as svc:
            return _json_response(svc.get(job_id))

    @app.get("/v1/gpu-jobs/{job_id}/events")
    def get_gpu_job_events(job_id: str, after: str = "0") -> Response:
        with jobs() as svc:
            return _json_response({"job_id": job_id, "events": svc.events(job_id, after=_gpu_job_int(after))})

    @app.post("/v1/gpu-jobs/{job_id}/cancel")
    def cancel_gpu_job(job_id: str) -> Response:
        with jobs() as svc:
            return _json_response(svc.cancel(job_id))

    @app.post("/v1/gpu-jobs/{job_id}/heartbeat")
    def heartbeat_gpu_job(job_id: str, body: Any = Depends(job_body)) -> Response:
        with jobs() as svc:
            return _json_response(svc.heartbeat(job_id, **lease(body)))

    @app.post("/v1/gpu-jobs/{job_id}/events")
    def append_gpu_job_event(job_id: str, body: Any = Depends(job_body)) -> Response:
        with jobs() as svc:
            event = svc.append_event(
                job_id, **lease(body), stream=str(body.get("stream") or "stdout").strip(), data=str(body.get("data") or ""),
            )
            return _json_response({"ok": True, "event": event})

    @app.post("/v1/gpu-jobs/{job_id}/commit")
    def commit_gpu_job(job_id: str, body: Any = Depends(job_body)) -> Response:
        with jobs() as svc:
            raw_exit = body.get("exit_code")
            return _json_response(svc.commit(
                job_id, **lease(body), status=str(body.get("status") or "").strip(),
                exit_code=None if raw_exit is None else _gpu_job_int(raw_exit),
                stdout_tail=str(body.get("stdout_tail") or ""), error=str(body.get("error") or ""),
                output_uploaded=bool(body.get("output_uploaded", False)),
            ))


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
        state: GatewayState,
        *,
        reuse_port: bool = False,
        max_request_threads: int = 512,
        on_close: Callable[[], None] | None = None,
    ) -> None:
        self.state = state
        self.RequestHandlerClass = state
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
        self.app = create_gateway_app(state, self)

    def _ensure_node_client(self) -> httpx.AsyncClient:
        if self._node_client is None:
            self._node_client = make_async_node_client()
        return self._node_client

    @property
    def active_deferred_count(self) -> int:
        return len(self._active_deferred)

    @contextmanager
    def tracking(self, operation: object):
        self._active_deferred.add(id(operation))
        try:
            yield
        finally:
            self._active_deferred.discard(id(operation))

    def serve_forever(self, poll_interval: float = 0.5) -> None:
        del poll_interval
        is_main = threading.current_thread() is threading.main_thread()
        config = uvicorn.Config(
            self.app,
            log_config=None,
            access_log=False,
            lifespan="on",
            timeout_keep_alive=5,
            timeout_graceful_shutdown=35,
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
        self._stopped.wait(timeout=40.0)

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


def run_sandbox_proxy_sync(
    state: GatewayState, *, method: str, path: str, sandbox_id: str,
    headers: Headers | None = None, body: bytes = b"", placement_worker: bool = False,
) -> tuple[int, dict[str, str], bytes]:
    """Internal deletes and lifecycle commands run without an HTTP server."""
    req_headers = dict(headers or {})
    req_headers.setdefault("Content-Length", str(len(body)))
    if body:
        req_headers.setdefault("Content-Type", "application/json")
    call = ProxyCall(state, method.upper(), path, Headers(req_headers), io.BytesIO(body), placement_worker)
    try:
        result = state.services.sandbox_proxy.route_sandbox_request(call, sandbox_id, urlparse(path).path)
        if isinstance(result, PlacementWait):
            status, response_headers, data = asyncio.run(state.placement_queue.response(
                result.kind, result.sandbox_id, result.path, result.headers, result.body,
            ))
            return int(status), dict(response_headers), data
        # Only DELETE, park and wake are dispatched internally.
        assert isinstance(result, GatewayResponse)
        return result.as_tuple()
    except _REQUEST_ERRORS as exc:
        return _error_response(exc).as_tuple()


def dispatch_placement_command(state: GatewayState, command: dict[str, Any]) -> tuple[int, dict[str, str], bytes]:
    """Run a claimed placement command directly against gateway use cases."""
    path, body = str(command["path"]), bytes(command["body"])
    headers = Headers(dict(command.get("headers") or {}))
    try:
        with state.routing_store.command_execution(str(command["command_id"]), str(command["claim_token"]), path, body):
            try:
                if path in _CREATE_HANDLERS:
                    result = _CREATE_HANDLERS[path](state, body, headers=headers, placement_worker=True)
                    assert isinstance(result, GatewayResponse)
                    return result.as_tuple()
                sandbox_id = sandbox_id_from_path(urlparse(path).path)
                if sandbox_id is None:
                    raise GatewayError(HTTPStatus.NOT_FOUND, "not found")
                return run_sandbox_proxy_sync(
                    state, method="POST", path=path, sandbox_id=sandbox_id,
                    headers=headers, body=body, placement_worker=True,
                )
            except _REQUEST_ERRORS as exc:
                return _error_response(exc).as_tuple()
    except Exception as exc:
        raise ConnectionError("placement command failed in process") from exc
