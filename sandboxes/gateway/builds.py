"""Pure gateway image-build normalization, builder refresh merging, and candidate ranking."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Iterable

from ..build_admission import BUILD_ADMISSION_CAPACITY_LABEL
from ..images import ImageBuildSpec
from ..models import NodeHeartbeat, ResourceQuantity
from ..placement_accounting import PlacementRecord
from .placement import _has_resource_values, _node_can_fit
from .registry_refs import (
    _managed_registry_build_tag,
    _managed_registry_worker_reference,
)


def is_builder_heartbeat(heartbeat: NodeHeartbeat) -> bool:
    """Return whether a ready heartbeat represents a dedicated builder node."""
    return (
        "image-build" in heartbeat.capabilities
        and "sandbox" not in heartbeat.capabilities
    )


def merge_refreshed_builder_heartbeat(
    cached: NodeHeartbeat,
    current: NodeHeartbeat | None,
) -> NodeHeartbeat | None:
    """Validate a freshly polled builder heartbeat and merge live scheduling fields.

    Preserves gateway-owned metadata (e.g. quarantine labels) while taking
    active build count, free physical disk, and admission capacity hint from
    the live sample.
    """
    if (
        current is None
        or current.job_id != cached.job_id
        or current.node_id != cached.node_id
        or current.deployment_id != cached.deployment_id
        or current.node_epoch != cached.node_epoch
        or current.draining
        or not current.admission_open
    ):
        return None
    labels = dict(cached.labels)
    labels.pop(BUILD_ADMISSION_CAPACITY_LABEL, None)
    if BUILD_ADMISSION_CAPACITY_LABEL in current.labels:
        labels[BUILD_ADMISSION_CAPACITY_LABEL] = current.labels[
            BUILD_ADMISSION_CAPACITY_LABEL
        ]
    return replace(
        cached,
        active_image_builds=current.active_image_builds,
        physical_disk_free_mb=current.physical_disk_free_mb,
        labels=labels,
    )


def builder_owns_active_build(build: Any) -> bool:
    """Return whether a builder's build record still owns an active or finishing build."""
    if not isinstance(build, dict) or build.get("status") not in {
        "running",
        "succeeded",
        "failed",
    }:
        return False
    return bool(
        build["status"] == "running"
        or build.get("admission_phase") in {"preparing_solving", "finishing"}
    )


def image_build_response_is_terminal(
    status: int,
    payload: dict[str, Any],
) -> bool:
    """Return whether a builder HTTP response settles the pending build record."""
    if 200 <= status < 300:
        return True
    build = payload.get("build")
    if isinstance(build, dict) and build.get("status") in {"succeeded", "failed"}:
        return True
    return status < 500 and status not in {408, 425, 429}


def normalize_build_spec(
    raw: dict[str, Any],
    *,
    registry_url: str | None,
    registry_worker_url: str | None,
) -> tuple[dict[str, Any], ImageBuildSpec, bool]:
    """Validate and rewrite a gateway image-build request onto the managed registry."""
    cleaned = dict(raw)
    cleaned.pop("base_contexts", None)
    spec = ImageBuildSpec.from_dict(cleaned)
    push = bool(cleaned.get("push", False))
    if not spec.tag.strip():
        if not str(cleaned.get("id") or "").strip():
            raise ValueError("gateway-managed image builds require an image id")
        spec = replace(
            spec,
            tag=_managed_registry_build_tag(spec.id, registry_worker_url or ""),
        )
        push = True
    elif registry_url and registry_worker_url:
        spec = replace(
            spec,
            tag=_managed_registry_worker_reference(
                spec.tag, registry_url, registry_worker_url
            ),
        )
    spec.validate()
    cleaned["tag"] = spec.tag
    cleaned["push"] = push
    return cleaned, spec, push


def rank_image_cache_candidates(
    ready_heartbeats: Iterable[NodeHeartbeat],
    routes: list[PlacementRecord],
    *,
    resources: ResourceQuantity,
    sandbox_nodes_only: bool,
) -> list[NodeHeartbeat]:
    """Rank ready image-cache nodes by role, free disk/memory/CPU, and node id."""
    candidates: list[NodeHeartbeat] = []
    for heartbeat in ready_heartbeats:
        if "image-cache" not in heartbeat.capabilities:
            continue
        if sandbox_nodes_only and "sandbox" not in heartbeat.capabilities:
            continue
        if _has_resource_values(resources) and "sandbox" in heartbeat.capabilities:
            if not _node_can_fit(heartbeat, resources, routes):
                continue
        candidates.append(heartbeat)
    return sorted(
        candidates,
        key=lambda heartbeat: (
            0 if "sandbox" in heartbeat.capabilities else 1,
            -heartbeat.free_resources.disk_mb,
            -heartbeat.free_resources.memory_mb,
            -heartbeat.free_resources.vcpu,
            heartbeat.node_id,
        ),
    )
