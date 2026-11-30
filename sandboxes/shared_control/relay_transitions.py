"""Pure relay request canonicalization and lifecycle-dispatch state transitions.

No PostgreSQL, aiohttp, or wall clocks: ``PostgresRelayState`` loads rows,
calls these functions, and applies the resulting SQL mutations.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Mapping

TRANSIENT_IDENTITY_HEADERS: frozenset[str] = frozenset(
    {
        "baggage",
        "traceparent",
        "tracestate",
        "x-correlation-id",
        "x-request-id",
        "x-stainless-read-timeout",
        "x-stainless-retry-count",
    }
)


@dataclass(frozen=True)
class CanonicalRelayRequest:
    endpoint: str
    method: str
    digest: str
    payload_bytes: int
    reserved_bytes: int


@dataclass(frozen=True)
class RetryLifecycle:
    delay_seconds: float
    last_error: str | None
    record_park_epoch: str | None


@dataclass(frozen=True)
class CompleteLifecycle:
    action: str
    wake_notified: bool
    epoch: str | None
    reattach_required: bool
    last_error: str | None


LifecycleDispatchPlan = RetryLifecycle | CompleteLifecycle


def canonicalize_relay_request(
    *,
    rollout_id: str,
    endpoint: str,
    method: str,
    headers: Mapping[str, str],
    raw_body: bytes,
    response_reservation: int,
) -> CanonicalRelayRequest:
    """Compute canonical identity digest and durable byte accounting for a relay request."""
    identity_headers = {
        key: value
        for key, value in headers.items()
        if key.lower() not in TRANSIENT_IDENTITY_HEADERS
    }
    metadata = json.dumps(
        dict(endpoint=endpoint, method=method, headers=identity_headers),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode()
    digest = hashlib.sha256(
        b"\0".join(
            (rollout_id.encode(), endpoint.encode(), method.encode(), metadata, raw_body)
        )
    ).hexdigest()
    size = len(raw_body) + len(metadata)
    return CanonicalRelayRequest(
        endpoint=endpoint,
        method=method,
        digest=digest,
        payload_bytes=size,
        reserved_bytes=size + response_reservation,
    )


def classify_wait_mode(
    *,
    sandbox_id: str | None,
    local_wait_requested: bool,
    local_model_waits_enabled: bool,
    has_park_notifier: bool,
) -> tuple[bool, bool]:
    """Return (use_local_wait, enqueue_park_obligation) for an accepted relay call."""
    local = bool(local_wait_requested and local_model_waits_enabled and sandbox_id)
    park = bool(sandbox_id and has_park_notifier and not local)
    return local, park


def lifecycle_retry_delay_seconds(
    attempts: int,
    *,
    deferred: float | None = None,
) -> float:
    """Bounded exponential retry delay unless the worker asked for a specific deferral."""
    if deferred is not None:
        return deferred
    return min(5.0, 0.05 * (2 ** min(max(0, attempts), 7)))


def plan_lifecycle_dispatch_outcome(
    *,
    action: str,
    attempts: int,
    parked_transport_epoch: str | None,
    wake_transport_epoch: str | None,
    result_epoch: str | None,
    unavailable: bool,
    failure: str | None,
    deferred: float | None,
) -> LifecycleDispatchPlan:
    """Decide whether a dispatched park/wake obligation retries or completes (+ reattach)."""
    if failure or deferred is not None:
        return RetryLifecycle(
            delay_seconds=lifecycle_retry_delay_seconds(attempts, deferred=deferred),
            last_error=failure,
            record_park_epoch=result_epoch if action == "park" else None,
        )
    if action == "wake":
        reattach = bool(
            result_epoch is not None
            and parked_transport_epoch is not None
            and result_epoch != parked_transport_epoch
        )
        return CompleteLifecycle(
            action="wake",
            wake_notified=not unavailable,
            epoch=result_epoch,
            reattach_required=reattach,
            last_error="caller_unavailable" if unavailable else None,
        )
    original_epoch = parked_transport_epoch or result_epoch
    reattach = bool(
        original_epoch is not None
        and wake_transport_epoch is not None
        and original_epoch != wake_transport_epoch
    )
    return CompleteLifecycle(
        action="park",
        wake_notified=False,
        epoch=result_epoch,
        reattach_required=reattach,
        last_error="caller_unavailable" if unavailable else None,
    )
