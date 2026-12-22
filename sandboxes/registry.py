from __future__ import annotations

from dataclasses import dataclass, fields, replace
from typing import Any, Iterable
from urllib.parse import urlparse

from .validation import validate_dict
from .models import (
    NodeHeartbeat,
    SandboxNode,
    ScalePolicy,
    ProviderInstance,
    utc_now,
)


def heartbeat_to_dict(heartbeat: NodeHeartbeat) -> dict[str, Any]:
    raw = {item.name: getattr(heartbeat, item.name) for item in fields(NodeHeartbeat)}
    for name in ("updated_at", "idle_since", "reported_at", "received_at"):
        if raw[name] is not None:
            raw[name] = raw[name].isoformat()
    for name in ("capabilities", "cached_images", "retired_node_epochs"):
        raw[name] = list(raw[name])
    for name in ("total_resources", "used_resources", "reserved_resources", "build_reserved_resources", "runtime_metrics"):
        if raw[name] is not None:
            raw[name] = raw[name].to_dict()
    raw["labels"] = dict(heartbeat.labels)
    raw["inventory"] = [item.to_dict() for item in heartbeat.inventory]
    return raw


@dataclass(frozen=True)
class HeartbeatReceiptResult:
    stored: NodeHeartbeat
    previous: NodeHeartbeat | None
    accepted: bool


class HeartbeatIdentityError(ValueError):
    """A heartbeat would make the persisted node/job binding ambiguous."""


def heartbeat_binding(heartbeat: NodeHeartbeat) -> tuple[str, str, str]:
    """The immutable identity bound to a job, independent of boot epoch."""
    if not heartbeat.node_id or not heartbeat.job_id:
        raise HeartbeatIdentityError("heartbeat node_id and job_id are required")
    if not heartbeat.deployment_id.strip():
        raise HeartbeatIdentityError("heartbeat deployment_id is required")
    return heartbeat.node_id, _canonical_heartbeat_node_url(heartbeat.node_url), heartbeat.deployment_id


def validate_heartbeat_bindings(heartbeats: Iterable[NodeHeartbeat]) -> None:
    """Each job in the fleet must own a distinct node and, if present, URL."""
    nodes, urls = set(), set()
    for heartbeat in heartbeats:
        node, url, _ = heartbeat_binding(heartbeat)
        if node in nodes or (url and url in urls):
            raise HeartbeatIdentityError("heartbeat node_id or node_url is already bound")
        nodes.add(node)
        if url:
            urls.add(url)


def _canonical_heartbeat_node_url(value: str | None) -> str:
    if not value:
        return ""
    parsed = urlparse(value.strip())
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in {"", "/"}
        or parsed.params
        or parsed.query
        or parsed.fragment
    ):
        raise HeartbeatIdentityError(
            "heartbeat node_url must be an absolute HTTP(S) origin"
        )
    try:
        parsed.port
    except ValueError as exc:
        raise HeartbeatIdentityError(
            "heartbeat node_url must be an absolute HTTP(S) origin"
        ) from exc
    return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}"


def heartbeat_from_dict(raw: dict[str, Any]) -> NodeHeartbeat | None:
    try:
        return validate_dict(NodeHeartbeat, raw, require_all=True)
    except ValueError:
        return None


def normalize_idle_since(
    heartbeat: NodeHeartbeat,
    *,
    previous: NodeHeartbeat | None,
) -> NodeHeartbeat:
    if heartbeat.active_workloads > 0:
        return replace(heartbeat, idle_since=None)
    if heartbeat.idle_since is not None:
        return heartbeat
    if previous is not None and previous.active_workloads == 0:
        return replace(
            heartbeat,
            idle_since=previous.idle_since or previous.freshness_at,
        )
    return replace(heartbeat, idle_since=heartbeat.freshness_at)


def merge_jobs_and_heartbeats(
    jobs: list[ProviderInstance],
    heartbeats: dict[str, NodeHeartbeat],
    policy: ScalePolicy,
) -> list[SandboxNode]:
    now = utc_now()
    nodes: list[SandboxNode] = []
    for job in jobs:
        heartbeat = heartbeats.get(job.id)
        heartbeat_fresh = (
            heartbeat.is_fresh(now, policy.heartbeat_ttl_seconds)
            if heartbeat is not None
            else False
        )
        nodes.append(
            SandboxNode(
                job=job,
                heartbeat=heartbeat,
                active_sandboxes=(
                    heartbeat.active_sandboxes if heartbeat is not None else 0
                ),
                heartbeat_fresh=heartbeat_fresh,
            )
        )
    return nodes

