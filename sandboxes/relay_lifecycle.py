"""Canonical relay-to-gateway lifecycle delivery transport.

The relay owns durable obligations; gateway and workers own fenced lifecycle
execution and admission. This adapter encodes one async HTTP path, its bounded
responses, cancellation behavior and explicitly safe retry classifications.
"""

from __future__ import annotations

import asyncio
import io
import json
import random
import time
from typing import Any
from urllib.error import HTTPError
from urllib.parse import quote, urlparse

from opentelemetry.propagate import inject
from opentelemetry.trace import get_current_span

from .model_relay import (
    RelayCallerUnavailable,
    RelayRequest,
    _finish_before_cancellation,
)

_MAX_CONTROL_RESPONSE_BYTES = 1024 * 1024


class RelayLifecycleDispatcher:
    """Dispatch lifecycle HTTP asynchronously; workers own resource admission."""

    def __init__(self, gateway_url: str, bearer_token: str) -> None:
        self.gateway_url = gateway_url
        self.bearer_token = bearer_token
        self._closed = False
        self._active: set[asyncio.Task[str | None]] = set()
        self._wake_session = None

    async def notify(self, request: RelayRequest) -> str | None:
        if self._closed:
            raise RuntimeError("relay lifecycle dispatcher is closed")
        # Keep an accepted operation alive across caller cancellation, including
        # async backoff. HTTP attempts do not reserve executor threads.
        task = asyncio.create_task(self._notify(request))
        self._active.add(task)
        try:
            return await _finish_before_cancellation(task)
        finally:
            self._active.discard(task)

    async def _notify(self, request: RelayRequest) -> str | None:
        deadline = _relay_lifecycle_deadline(request)
        if self._closed:
            raise RuntimeError("relay lifecycle dispatcher is closed")
        if deadline <= time.monotonic():
            raise TimeoutError("relay wake deadline exceeded")
        import httpx

        if self._wake_session is None:
            # HTTP waits own no executor slots. Workers defer warm retention
            # and own checkpoint/restore admission against local pressure.
            self._wake_session = httpx.AsyncClient(
                follow_redirects=False,
                trust_env=False,
                limits=httpx.Limits(max_connections=None, max_keepalive_connections=64),
            )
        try:
            return await _post_lifecycle_attempt(
                self._wake_session,
                self.gateway_url,
                self.bearer_token,
                request,
                attempt=0,
                deadline=deadline,
            )
        except _RelayLifecycleRetry as retry:
            # PostgreSQL owns retry time and releases the durable claim;
            # transport never creates a second sleeping retry controller.
            from .model_relay import RelayLifecycleDeferred

            raise RelayLifecycleDeferred(retry.delay_seconds) from retry

    def stop(self) -> None:
        """Interrupt HTTP waits on service shutdown. Unfinished claims expire in PostgreSQL."""
        self._closed = True
        for task in self._active:
            task.cancel()

    async def close(self) -> None:
        self.stop()
        await asyncio.gather(*tuple(self._active), return_exceptions=True)
        if self._wake_session is not None:
            await self._wake_session.aclose()


class _RelayLifecycleRetry(Exception):
    """An identified, side-effect-safe retry; the response socket is closed."""

    def __init__(self, delay_seconds: float) -> None:
        super().__init__("relay lifecycle retry pending")
        self.delay_seconds = delay_seconds


def _relay_lifecycle_deadline(relay_request: RelayRequest) -> float:
    budget = 600.0
    expires_at = getattr(relay_request, "expires_at", None)
    if expires_at is not None:
        budget = max(0.0, min(budget, expires_at - time.time()))
    return time.monotonic() + budget


async def _post_lifecycle_attempt(
    session: Any,
    gateway_url: str,
    bearer_token: str | None,
    relay_request: RelayRequest,
    *,
    attempt: int,
    deadline: float,
) -> str | None:
    """One bounded HTTP wake attempt, without reserving a blocking worker thread."""
    import httpx

    if relay_request.sandbox_id is None:
        return None
    if relay_request.sandbox_generation is None:
        raise ValueError("relay sandbox lifecycle binding has no generation")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("relay wake deadline exceeded")
    base = str(gateway_url).strip().rstrip("/")
    parsed = urlparse(base)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("gateway URL is invalid")
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    if bearer_token is not None:
        if not bearer_token.strip():
            raise ValueError("gateway bearer token cannot be empty")
        headers["Authorization"] = "Bearer " + bearer_token.strip()
    inject(headers)
    payload = {
        "generation": relay_request.sandbox_generation,
        "operation_id": f"relay-wake:{relay_request.request_id}",
        "rollout_id": relay_request.rollout_id,
        "request_id": relay_request.request_id,
        "request_created_at": relay_request.created_at,
        "durable_lifecycle": True,
    }
    url = f"{base}/v1/sandboxes/{quote(relay_request.sandbox_id, safe='')}/wake"

    async def _execute() -> tuple[int, str, Any, bytearray]:
        async with session.stream(
            "POST",
            url,
            json=payload,
            headers=headers,
            follow_redirects=False,
            timeout=httpx.Timeout(remaining),
        ) as response:
            body = bytearray()
            async for chunk in response.aiter_bytes(65536):
                body.extend(chunk)
                if len(body) > _MAX_CONTROL_RESPONSE_BYTES:
                    # An oversized failure must not become a retryable JSON error.
                    break
            return response.status_code, response.reason_phrase, response.headers, body

    try:
        status_code, reason_phrase, response_headers, body = await asyncio.wait_for(
            _execute(), timeout=remaining
        )
    except httpx.TimeoutException as exc:
        raise asyncio.TimeoutError("relay wake deadline exceeded") from exc
    if not 200 <= status_code < 300:
        _raise_relay_lifecycle_http_error(
            HTTPError(
                url,
                status_code,
                reason_phrase,
                response_headers,
                io.BytesIO(body),
            ),
            attempt=attempt,
            deadline=deadline,
        )
    if len(body) > _MAX_CONTROL_RESPONSE_BYTES:
        raise ValueError("gateway lifecycle response exceeds 1 MiB")
    decoded = json.loads(body) if body else {}
    if not isinstance(decoded, dict):
        raise ValueError("gateway lifecycle response must be a JSON object")
    return (
        response_headers.get("X-UCloud-Sandbox-Transport-Epoch", "").strip() or None
    )


def _raise_relay_lifecycle_http_error(
    exc: HTTPError,
    *,
    attempt: int,
    deadline: float,
) -> None:
    # HTTPError owns the response socket even though open() raised.
    # Close every failure, including exhausted retries and 5xx errors.
    try:
        body = exc.read(_MAX_CONTROL_RESPONSE_BYTES + 1)
        failure = (
            json.loads(body)
            if body and len(body) <= _MAX_CONTROL_RESPONSE_BYTES
            else {}
        )
    except (ValueError, OSError):
        failure = {}
    finally:
        exc.close()
    permanent = exc.code in {404, 410} or (
        exc.code == 409
        and isinstance(failure, dict)
        and failure.get("retryable") is False
    )
    if permanent:
        raise RelayCallerUnavailable(exc.code) from exc
    # Only retry positively identified admission failures here. An
    # unclassified 5xx still reaches the worker's existing retry path.
    capacity_pending = (
        exc.code in {429, 503}
        and isinstance(failure, dict)
        and failure.get("retryable") is True
    )
    if isinstance(failure, dict) and failure.get("error_code"):
        exc.msg = f"{exc.msg} ({str(failure['error_code'])[:160]})"
    if capacity_pending:
        try:
            retry_after = float(exc.headers.get("Retry-After", "1"))
        except (TypeError, ValueError):
            retry_after = 1.0
        delay = max(1.0, min(5.0, retry_after)) + random.uniform(0, 0.25)
        if attempt >= 600 or time.monotonic() + delay >= deadline:
            raise exc
        get_current_span().add_event(
            "relay.wake.capacity_retry",
            {
                "gateway.lifecycle.status_code": exc.code,
                "gateway.lifecycle.error_code": str(failure.get("error_code", "")),
                "retry.attempt": attempt + 1,
                "retry.delay_seconds": delay,
            },
        )
        raise _RelayLifecycleRetry(delay) from exc
    if exc.code != 409 or attempt >= 100 or time.monotonic() + 0.05 >= deadline:
        raise exc
    raise _RelayLifecycleRetry(0.05) from exc
