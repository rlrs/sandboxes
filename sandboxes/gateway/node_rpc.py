"""Gateway-to-worker HTTP: httpx pools, bounded proxy RPCs and their error contract."""

from __future__ import annotations

from dataclasses import dataclass, field
from http import HTTPStatus
import json
import socket
from typing import Any
from urllib.parse import urlparse

import httpx

from ..http_contract import match_sandbox_http_route
from ..http_server import RequestBodyStream
from ..telemetry import Telemetry

DEFAULT_PROXY_TIMEOUT_SECONDS = 60
NODE_CONNECT_TIMEOUT_SECONDS = 5
NODE_CONNECT_RETRY_TIMEOUT_SECONDS = 1.5
NODE_CONNECT_RETRY_ATTEMPTS = 3
DEFAULT_MAX_PROXY_RESPONSE_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_PROXY_ERROR_BYTES = 1024 * 1024
PROXY_STREAM_CHUNK_BYTES = 64 * 1024
NODE_HTTP_POOL_CONNECTIONS_PER_ORIGIN = 512

_HOP_BY_HOP_REQUEST_HEADERS = frozenset({
    "host",
    "content-length",
    "connection",
    "transfer-encoding",
    "authorization",
    "proxy-authorization",
    "x-ucloud-sandbox-token",
    "x-ucloud-admission-wait",  # The gateway's own, never a client's.
})


class ProxyResponseTooLargeError(RuntimeError):
    pass


@dataclass(slots=True)
class ProxiedResponse:
    status: int
    headers: Any
    body: bytes
    transport_error_kind: str = field(default="", kw_only=True)

    def json(self) -> dict[str, Any]:
        return json_object(self.body)


def json_object(body: bytes) -> dict[str, Any]:
    try:
        decoded = json.loads(body.decode("utf-8")) if body else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


_SYNC_LIMITS = httpx.Limits(
    max_connections=512,
    max_keepalive_connections=256,
    keepalive_expiry=60.0,
)
_SYNC_CLIENT = httpx.Client(follow_redirects=False, limits=_SYNC_LIMITS)


def make_async_node_client(*, max_connections: int = 1024) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        follow_redirects=False,
        limits=httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=NODE_HTTP_POOL_CONNECTIONS_PER_ORIGIN,
            keepalive_expiry=60.0,
        ),
    )


def _stream_chunks(body: RequestBodyStream):
    while True:
        chunk = body.read(PROXY_STREAM_CHUNK_BYTES)
        if not chunk:
            break
        yield chunk


def node_request_headers(
    *, node_token: str, telemetry: Telemetry | None, forwarded_headers: Any = None,
    extra_headers: dict[str, str] | None = None, body: Any = None, allow_body_keep_alive: bool = False,
) -> dict[str, str]:
    """Forward client headers but never a public credential to a worker."""
    overridden = {k.lower() for k in (extra_headers or {})}
    headers = {
        key: value
        for key, value in (forwarded_headers or {}).items()
        if key.lower() not in _HOP_BY_HOP_REQUEST_HEADERS and key.lower() not in overridden
    }
    headers.update(extra_headers or {})
    for key in list(headers):
        if key.lower() in {"authorization", "proxy-authorization", "x-ucloud-sandbox-token"}:
            del headers[key]
    headers["Authorization"] = f"Bearer {node_token}"
    if telemetry is not None:
        telemetry.inject(headers)
    if body is not None and (not allow_body_keep_alive or isinstance(body, RequestBodyStream)):
        headers["Connection"] = "close"
    if isinstance(body, RequestBodyStream):
        headers["Content-Length"] = str(body.length)
    return headers


def _httpx_timeout(timeout_seconds: float) -> httpx.Timeout:
    connect = min(float(timeout_seconds), float(NODE_CONNECT_RETRY_TIMEOUT_SECONDS))
    pool = min(float(timeout_seconds), float(NODE_CONNECT_TIMEOUT_SECONDS))
    return httpx.Timeout(connect=connect, read=float(timeout_seconds), write=float(timeout_seconds), pool=pool)


def _read_httpx_bounded(response: httpx.Response, *, max_bytes: int) -> bytes:
    content_length = proxy_content_length(response.headers)
    if content_length is not None and content_length > max_bytes:
        raise ProxyResponseTooLargeError(f"upstream response exceeds the {max_bytes} byte limit")
    chunks: list[bytes] = []
    total = 0
    for chunk in response.iter_bytes(PROXY_STREAM_CHUNK_BYTES):
        if not chunk:
            continue
        total += len(chunk)
        if total > max_bytes:
            raise ProxyResponseTooLargeError(f"upstream response exceeds the {max_bytes} byte limit")
        chunks.append(chunk)
    return b"".join(chunks)


async def _aread_httpx_bounded(response: httpx.Response, *, max_bytes: int) -> bytes:
    content_length = proxy_content_length(response.headers)
    if content_length is not None and content_length > max_bytes:
        raise ProxyResponseTooLargeError(f"upstream response exceeds the {max_bytes} byte limit")
    chunks: list[bytes] = []
    total = 0
    async for chunk in response.aiter_bytes(PROXY_STREAM_CHUNK_BYTES):
        if not chunk:
            continue
        total += len(chunk)
        if total > max_bytes:
            raise ProxyResponseTooLargeError(f"upstream response exceeds the {max_bytes} byte limit")
        chunks.append(chunk)
    return b"".join(chunks)


def proxy(
    node_url: str,
    path: str,
    *,
    method: str,
    body: Any,
    timeout_seconds: float,
    telemetry: Telemetry,
    node_token: str,
    forwarded_headers: Any = None,
    extra_headers: dict[str, str] | None = None,
    allow_body_keep_alive: bool = False,
) -> ProxiedResponse:
    """One bounded synchronous worker RPC via httpx."""
    proxy_attributes = _node_proxy_span_attributes(method, path, node_url)
    is_stream = isinstance(body, RequestBodyStream)
    if is_stream:
        proxy_attributes.update({"upload.streaming": True, "upload.bytes": body.length})
    headers = node_request_headers(
        node_token=node_token, telemetry=telemetry, forwarded_headers=forwarded_headers,
        extra_headers=extra_headers, body=body, allow_body_keep_alive=allow_body_keep_alive,
    )
    for attempt in range(NODE_CONNECT_RETRY_ATTEMPTS):
        content = _stream_chunks(body) if is_stream else body
        try:
            with telemetry.span("gateway.node_response_headers", attributes=proxy_attributes) as headers_span:
                with _SYNC_CLIENT.stream(
                    method,
                    node_url.rstrip("/") + path,
                    headers=headers,
                    content=content,
                    timeout=_httpx_timeout(timeout_seconds),
                ) as response:
                    if is_stream:
                        headers_span.set_attribute("upload.received_bytes", body.length - body.remaining)
                    headers_span.set_attribute("http.response.status_code", response.status_code)
                    limit = (
                        DEFAULT_MAX_PROXY_ERROR_BYTES
                        if response.status_code >= 400
                        else DEFAULT_MAX_PROXY_RESPONSE_BYTES
                    )
                    try:
                        with telemetry.span(
                            "gateway.node_response_body",
                            attributes={**proxy_attributes, "http.response.status_code": response.status_code},
                        ) as body_span:
                            response_body = _read_httpx_bounded(response, max_bytes=limit)
                            body_span.set_attribute("http.response.body.size", len(response_body))
                    except ProxyResponseTooLargeError:
                        return proxy_response_too_large(limit)
                    return ProxiedResponse(response.status_code, dict(response.headers), response_body)
        except httpx.ConnectTimeout as exc:
            # TCP connect timed out before any request bytes were sent; safe to retry on a fresh ephemeral port.
            if attempt + 1 < NODE_CONNECT_RETRY_ATTEMPTS and (not is_stream or body.remaining == body.length):
                continue
            return node_transport_error_response(exc)
        except ValueError as exc:
            if not is_stream:
                raise
            return ProxiedResponse(
                HTTPStatus.BAD_REQUEST,
                {"Content-Type": "application/json"},
                json.dumps({"error": str(exc)}).encode(),
            )
        except (httpx.HTTPError, OSError) as exc:
            return node_transport_error_response(exc)
    raise AssertionError("unreachable")


async def async_proxy(
    client: httpx.AsyncClient,
    *,
    method: str,
    url: str,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_seconds: float = DEFAULT_PROXY_TIMEOUT_SECONDS,
    response_limit: int = DEFAULT_MAX_PROXY_RESPONSE_BYTES,
    stream: bool = False,
) -> ProxiedResponse | httpx.Response:
    """The caller owns a successful download. All other responses are bounded and closed here."""
    for attempt in range(NODE_CONNECT_RETRY_ATTEMPTS):
        try:
            request = client.build_request(method, url, headers=headers, content=body, timeout=_httpx_timeout(timeout_seconds))
            response = await client.send(request, stream=True)
            if stream and response.status_code < 400:
                return response
            limit = DEFAULT_MAX_PROXY_ERROR_BYTES if response.status_code >= 400 else response_limit
            try:
                response_body = await _aread_httpx_bounded(response, max_bytes=limit)
                return ProxiedResponse(response.status_code, dict(response.headers), response_body)
            except ProxyResponseTooLargeError:
                return proxy_response_too_large(limit)
            finally:
                await response.aclose()
        except httpx.ConnectTimeout as exc:
            if attempt + 1 < NODE_CONNECT_RETRY_ATTEMPTS:
                continue
            return node_transport_error_response(exc)
        except (httpx.HTTPError, OSError) as exc:
            return node_transport_error_response(exc)
    raise AssertionError("unreachable")


def finalize_proxied_response(proxied: ProxiedResponse) -> tuple[int, dict[str, str], bytes]:
    """Apply the structured non-JSON error contract to a ProxiedResponse."""
    structured = structured_proxy_error(proxied)
    if structured is not None:
        return proxied.status, {"Content-Type": "application/json"}, json.dumps(structured).encode()
    return proxied.status, dict(proxied.headers), proxied.body


def _node_proxy_span_attributes(method: str, path: str, node_url: str) -> dict[str, str]:
    parsed_path = urlparse(path).path
    sandbox_route = match_sandbox_http_route(method, parsed_path)
    if sandbox_route is not None:
        route = f"sandbox.{sandbox_route.action}"
    elif parsed_path.startswith("/v1/exec/"):
        route = "exec.session"
    elif parsed_path.startswith("/v1/sandboxes/"):
        route = "sandbox.internal"
    else:
        route = parsed_path
    node = urlparse(node_url)
    return {
        "http.request.method": method.upper(),
        "http.route": route,
        "server.address": node.hostname or "",
    }


def node_transport_error_response(reason: object) -> ProxiedResponse:
    if isinstance(reason, httpx.PoolTimeout):
        return ProxiedResponse(
            HTTPStatus.SERVICE_UNAVAILABLE,
            {"Content-Type": "application/json", "Retry-After": "1"},
            json.dumps({
                "error": "sandbox node HTTP connection capacity is exhausted",
                "error_code": "http_request_capacity_exhausted",
                "retryable": True,
            }).encode("utf-8"),
        )
    message = str(reason)
    lowered = message.lower()
    cause = getattr(reason, "__cause__", None) or getattr(reason, "__context__", None)
    if isinstance(reason, socket.gaierror) or isinstance(cause, socket.gaierror) or any(
        marker in lowered
        for marker in (
            "name resolution",
            "name or service not known",
            "nodename nor servname provided",
        )
    ):
        status = HTTPStatus.SERVICE_UNAVAILABLE
        code = "node_dns_unavailable"
        error_message = (
            "sandbox node DNS is temporarily unavailable; its UCloud VM may be "
            "suspended and resuming"
        )
        kind = "dns"
    elif (
        isinstance(reason, (TimeoutError, socket.timeout, httpx.TimeoutException))
        or "timed out" in lowered
    ):
        status = HTTPStatus.GATEWAY_TIMEOUT
        code = "node_request_timeout"
        error_message = "sandbox node request timed out"
        kind = "timeout"
    else:
        status = HTTPStatus.BAD_GATEWAY
        code = "node_transport_error"
        error_message = f"sandbox node request failed: {message}"
        kind = "transport"
    body = json.dumps({"error": error_message, "code": code, "retryable": True}).encode("utf-8")
    return ProxiedResponse(
        status,
        {"Content-Type": "application/json"},
        body,
        transport_error_kind=kind,
    )


def proxy_response_too_large(max_bytes: int) -> ProxiedResponse:
    body = json.dumps({
        "error": "upstream sandbox node response exceeded the gateway limit",
        "max_bytes": max_bytes,
        "retryable": False,
    }).encode("utf-8")
    return ProxiedResponse(HTTPStatus.BAD_GATEWAY, {"Content-Type": "application/json"}, body)


def proxy_content_length(headers: Any) -> int | None:
    raw = header_value(headers, "Content-Length").strip()
    if not raw:
        return None
    try:
        length = int(raw)
    except ValueError as exc:
        raise ValueError("invalid Content-Length") from exc
    if length < 0:
        raise ValueError("negative Content-Length")
    return length


def structured_proxy_error(response: ProxiedResponse) -> dict[str, Any] | None:
    if response.status < 400 or _response_looks_json(response):
        return None
    preview = response.body[:500].decode("utf-8", errors="replace").strip()
    return {
        "error": "upstream sandbox node returned a non-JSON error response",
        "status": int(response.status),
        "retryable": response.status in {408, 425, 429, 500, 502, 503, 504},
        "upstream_content_type": header_value(response.headers, "Content-Type"),
        "upstream_body_preview": preview,
    }


def _response_looks_json(response: ProxiedResponse) -> bool:
    content_type = header_value(response.headers, "Content-Type").lower()
    if "json" in content_type:
        return True
    stripped = response.body.lstrip()
    return stripped.startswith(b"{") or stripped.startswith(b"[")


def header_value(headers: Any, key: str) -> str:
    try:
        value = headers.get(key, "")
    except AttributeError:
        value = ""
    return str(value or "")
