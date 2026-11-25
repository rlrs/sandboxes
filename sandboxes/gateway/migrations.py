"""Pure migration destination selection and runtime/CPU compatibility checks.

No database queries, network I/O, or clocks: the gateway shell gathers
``ready_heartbeats``, ``routes``, ``active_migrations``, and the optional
``source_heartbeat`` and passes them into ``select_migration_destination``.
"""

from __future__ import annotations

import re
from typing import Iterable

from ..capabilities import (
    HOST_EROFS_CAPABILITY,
    RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX,
    RUNTIME_CPU_CAPABILITY_PREFIX,
    SPLIT_CHECKPOINT_CAPABILITY,
    STORAGE_NATIVE_CAPABILITY,
    STORAGE_NATIVE_MIGRATION_CAPABILITY,
)
from ..models import NodeHeartbeat, ResourceQuantity, is_soft_drained
from ..placement_accounting import (
    PlacementRecord,
    _node_available_resources,
    _placement_route_index,
)
from ..routing import SandboxMigration, SandboxRoute, is_portable_parked_route
from ..storage_native_migration import SPLIT_MIGRATION_SCHEMA
from .fleet import _heartbeat_has_image
from .placement import _node_can_fit_available, _sandbox_required_capabilities
from .registry_refs import _portable_snapshot_for_route


def migration_runtime_capability(
    route: SandboxRoute,
    owner: NodeHeartbeat | None,
) -> str | None:
    """Use the same immutable runtime identity that import already validates.

    A detached checkpoint retains this identity without its former worker.
    Only an attached, pre-capability Docker source keeps legacy eligibility.
    Runtime fingerprints deliberately exclude node-local paths and addresses.
    """
    if route.storage_snapshot:
        snapshot = _portable_snapshot_for_route(route)
        return (
            RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX
            + snapshot.manifest.runtime.node_compatibility_sha256
        )
    if route.worker_state != "attached" or owner is None:
        raise ValueError("migration source runtime is unavailable")
    advertised = [
        value
        for value in owner.capabilities
        if value.startswith(RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX)
    ]
    if advertised:
        if len(advertised) != 1 or not re.fullmatch(
            r"[0-9a-f]{64}",
            advertised[0][len(RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX) :],
        ):
            raise ValueError("migration source advertises an invalid runtime")
        return advertised[0]
    if HOST_EROFS_CAPABILITY in owner.capabilities:
        raise ValueError("immutable environment source lacks its runtime identity")
    return None


def migration_cpu_capability(
    route: SandboxRoute,
    owner: NodeHeartbeat | None,
) -> str | None:
    """The CPU feature identity a destination's import will require, if known."""
    if route.storage_snapshot:
        try:
            snapshot = _portable_snapshot_for_route(route)
        except ValueError:
            return None
        return (
            RUNTIME_CPU_CAPABILITY_PREFIX
            + snapshot.manifest.runtime.cpu_features_sha256
        )
    if owner is None:
        return None
    advertised = [
        value
        for value in owner.capabilities
        if value.startswith(RUNTIME_CPU_CAPABILITY_PREFIX)
    ]
    return advertised[0] if len(advertised) == 1 else None


def cpu_compatible(destination: NodeHeartbeat, required: str | None) -> bool:
    """Workers predating CPU capabilities stay eligible; import validates full fingerprint."""
    if required is None:
        return True
    advertised = [
        value
        for value in destination.capabilities
        if value.startswith(RUNTIME_CPU_CAPABILITY_PREFIX)
    ]
    return not advertised or required in advertised


def select_migration_destination(
    source: SandboxRoute,
    *,
    ready_heartbeats: Iterable[NodeHeartbeat],
    routes: Iterable[PlacementRecord],
    active_migrations: Iterable[SandboxMigration],
    source_heartbeat: NodeHeartbeat | None = None,
    requested_node_id: str = "",
    require_active_resources: bool = False,
) -> NodeHeartbeat | None:
    """Choose the best eligible destination worker for a sandbox migration."""
    ready_list = list(ready_heartbeats)
    if source_heartbeat is None:
        source_heartbeat = next(
            (
                heartbeat
                for heartbeat in ready_list
                if heartbeat.node_id == source.node_id
                or (
                    source.node_url
                    and heartbeat.node_url
                    and heartbeat.node_url.rstrip("/") == source.node_url.rstrip("/")
                )
            ),
            None,
        )

    source_storage_native = bool(
        source_heartbeat is not None
        and STORAGE_NATIVE_CAPABILITY in source_heartbeat.capabilities
        and STORAGE_NATIVE_MIGRATION_CAPABILITY in source_heartbeat.capabilities
    )
    source_is_attached = source.worker_state == "attached"
    if source_is_attached:
        if not source_storage_native:
            return None
    elif source.worker_state != "detached" or not is_portable_parked_route(source):
        return None

    try:
        runtime_capability = migration_runtime_capability(source, source_heartbeat)
    except ValueError:
        return None
    source_cpu = migration_cpu_capability(source, source_heartbeat)

    required_destination_capabilities = _sandbox_required_capabilities(source.spec)
    if runtime_capability is not None:
        required_destination_capabilities = (
            *required_destination_capabilities,
            runtime_capability,
        )
    if source.storage_schema == SPLIT_MIGRATION_SCHEMA or (
        source_is_attached
        and source_heartbeat is not None
        and SPLIT_CHECKPOINT_CAPABILITY in source_heartbeat.capabilities
    ):
        required_destination_capabilities = (
            *required_destination_capabilities,
            SPLIT_CHECKPOINT_CAPABILITY,
        )

    route_list = list(routes)
    routes_by_id = {
        route.sandbox_id: route
        for route in route_list
        if isinstance(route, SandboxRoute)
    }
    reservations: dict[str, int] = {}
    for migration in active_migrations:
        if migration.phase in {"routed", "activated"}:
            continue
        route = routes_by_id.get(migration.sandbox_id)
        if route is None:
            continue
        reservations[migration.destination_node_id] = (
            reservations.get(migration.destination_node_id, 0)
            + route.resources.disk_mb
        )

    route_index = _placement_route_index(route_list)
    available_by_node: dict[str, ResourceQuantity] = {}
    candidates: list[NodeHeartbeat] = []
    for heartbeat in ready_list:
        if (
            heartbeat.node_id == source.node_id
            or any(item.sandbox_id == source.sandbox_id for item in heartbeat.inventory)
            or STORAGE_NATIVE_CAPABILITY not in heartbeat.capabilities
            or STORAGE_NATIVE_MIGRATION_CAPABILITY not in heartbeat.capabilities
            or (
                runtime_capability is None
                and HOST_EROFS_CAPABILITY in heartbeat.capabilities
            )
            or any(
                capability not in heartbeat.capabilities
                for capability in required_destination_capabilities
            )
            or (requested_node_id and heartbeat.node_id != requested_node_id)
            or not cpu_compatible(heartbeat, source_cpu)
        ):
            continue
        node_routes = route_index.routes_for(heartbeat)
        available = _node_available_resources(heartbeat, node_routes)
        requested = (
            source.resources
            if require_active_resources
            else ResourceQuantity(disk_mb=source.resources.disk_mb)
        )
        if requested.disk_mb <= 0 or not _node_can_fit_available(
            heartbeat, requested, available
        ):
            continue
        available_by_node[heartbeat.node_id] = available
        candidates.append(heartbeat)

    undrained = [item for item in candidates if not is_soft_drained(item)]
    # Moves (plain migrations) never target a soft-drained worker. A wake
    # falls back to it rather than failing.
    if undrained or not require_active_resources:
        candidates = undrained
    if not candidates:
        return None
    image = str(source.spec.get("image") or "")
    return min(
        candidates,
        key=lambda heartbeat: (
            0 if _heartbeat_has_image(heartbeat, image) else 1,
            reservations.get(heartbeat.node_id, 0),
            -available_by_node[heartbeat.node_id].disk_mb,
            heartbeat.node_id,
        ),
    )
