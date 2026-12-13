"""Pure gateway image-build normalization, builder refresh merging, and candidate ranking."""

from __future__ import annotations

from dataclasses import replace
from http import HTTPStatus
from typing import Any, Callable, Iterable

from ..build_admission import BUILD_ADMISSION_CAPACITY_LABEL, build_admission_capacity
from ..consolidation import consolidation_rank
from ..image_models import ImageBuildSpec
from ..managed_registry import canonical_image_digest_ref, normalize_manifest_digest
from ..models import NodeHeartbeat, ResourceQuantity
from ..placement_accounting import PlacementRecord
from .placement import has_resource_values, node_can_fit
from .registry_refs import (
    managed_registry_build_tag,
    managed_registry_worker_reference,
)
from .request_parsing import prepared_resources_from_payload, strict_positive_integer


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
            tag=managed_registry_build_tag(spec.id, registry_worker_url or ""),
        )
        push = True
    elif registry_url and registry_worker_url:
        spec = replace(
            spec,
            tag=managed_registry_worker_reference(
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
        if has_resource_values(resources) and "sandbox" in heartbeat.capabilities:
            if not node_can_fit(heartbeat, resources, routes):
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


def select_builder_candidate(
    candidates: Iterable[NodeHeartbeat],
    *,
    effective_load: Callable[[NodeHeartbeat], int],
    allow_full: bool = False,
) -> NodeHeartbeat | None:
    """Choose the best eligible builder using pipeline-aware load ranking.

    Consolidates a trickle up to two active builds per builder, then spreads
    to idle peers before queuing additional output behind publication workers.
    """
    eligible = [
        heartbeat
        for heartbeat in candidates
        if allow_full or effective_load(heartbeat) < build_admission_capacity(heartbeat.labels)
    ]
    if not eligible:
        return None

    def rank(heartbeat: NodeHeartbeat):
        active = effective_load(heartbeat)
        saturated = active >= 2
        return (
            int(saturated),
            active if saturated else -active,
            consolidation_rank(heartbeat),
            -heartbeat.physical_disk_free_mb,
            heartbeat.node_id,
        )

    return min(eligible, key=rank)


def image_build_payload_is_terminal(payload: dict[str, Any]) -> bool:
    """Return whether a build JSON payload represents a terminal build state."""
    build = payload.get("build")
    if not isinstance(build, dict):
        return "image" in payload
    return str(build.get("status") or "").lower() in {"succeeded", "failed"}


def select_latest_build_record(
    builds: Iterable[dict[str, Any]],
    build_key: str,
) -> dict[str, Any] | None:
    """Return the latest build record matching ``build_key`` by build_id or image_id."""
    matches = [
        build
        for build in builds
        if build.get("build_id") == build_key or build.get("image_id") == build_key
    ]
    if not matches:
        return None
    return sorted(
        matches,
        key=lambda item: (
            str(item.get("created_at") or ""),
            str(item.get("build_id") or ""),
        ),
    )[-1]


def build_terminal_metrics_summary(
    build: dict[str, Any],
) -> tuple[tuple[str, str], dict[str, Any]] | None:
    """Extract deduplication key and sanitized timings summary for a terminal build."""
    if build.get("status") not in {"succeeded", "failed"} or not build.get("build_id"):
        return None
    timings = build.get("timings") or {}
    if not isinstance(timings, dict):
        return None
    key = (str(build["build_id"]), str(build.get("updated_at", "")))
    summary: dict[str, Any] = {
        name: build.get(name, "")
        for name in (
            "build_id",
            "image_id",
            "status",
            "created_at",
            "started_at",
            "finished_at",
            "location",
        )
    }
    summary["timings"] = {
        "total_ms": timings.get("total_ms"),
        **{
            name: timings[name]
            for name in ("preparation_ms", "queue_wait_ms", "end_to_end_ms")
            if type(timings.get(name)) in {int, float}
        },
        **{
            name: {
                k: v
                for k, v in (timings.get(name) or {}).items()
                if type(v) in {int, float}
            }
            for name in ("phases", "environment")
            if isinstance(timings.get(name), dict)
        },
    }
    return key, summary


def parse_image_pull_request(
    raw: Any,
) -> tuple[str, int, ResourceQuantity, bool, str]:
    """Validate a ``POST /v1/images/pull`` payload."""
    if not isinstance(raw, dict):
        raise ValueError("image pull payload must be a JSON object")
    unsupported = sorted(
        set(raw)
        - {
            "count",
            "cpus",
            "disk_mb",
            "id",
            "image",
            "memory_mb",
            "sandbox_nodes_only",
        }
    )
    if unsupported:
        raise ValueError("unsupported image pull fields: " + ", ".join(unsupported))
    image = str(raw.get("image") or "")
    if not image.strip():
        raise ValueError("image is required.")
    count = strict_positive_integer(raw.get("count", 1), "count")
    resources = prepared_resources_from_payload(raw)
    sandbox_nodes_only = raw.get("sandbox_nodes_only", True)
    if not isinstance(sandbox_nodes_only, bool):
        raise ValueError("sandbox_nodes_only must be a boolean.")
    if count <= 0:
        raise ValueError("count must be positive.")
    return image, count, resources, sandbox_nodes_only, str(raw.get("id") or "").strip()


def image_record_cache_keys(record: dict[str, Any]) -> set[str]:
    """Return the set of lookup keys (tag, id, canonical digest ref) for an image record."""
    tag = str(record.get("tag") or "")
    image_id = str(record.get("id") or "")
    digest = normalize_manifest_digest(str(record.get("manifest_digest") or ""))
    digest_ref = canonical_image_digest_ref(tag, digest)
    return {item for item in (tag, image_id, digest_ref) if item}


def retryable_image_pull_payload(status: int, payload: dict[str, Any]) -> bool:
    """Return whether an image pull response indicates a transient retryable failure."""
    return bool(
        status == HTTPStatus.SERVICE_UNAVAILABLE
        and payload.get("retryable") is True
        and payload.get("error_code") == "image_pull_failed"
    )
