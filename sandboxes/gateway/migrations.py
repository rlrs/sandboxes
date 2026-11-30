"""Pure migration destination selection and runtime/CPU compatibility checks.

No database queries, network I/O, or clocks: the gateway shell gathers
``ready_heartbeats``, ``routes``, ``active_migrations``, and the optional
``source_heartbeat`` and passes them into ``select_migration_destination``.
"""

from __future__ import annotations

from dataclasses import replace
import re
from typing import Any, Iterable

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
    node_available_resources,
    placement_route_index,
)
from ..routing import SandboxMigration, SandboxRoute, is_portable_parked_route
from ..storage_native_migration import (
    SPLIT_MIGRATION_SCHEMA,
    SUPPORTED_STORAGE_NATIVE_MIGRATION_SCHEMAS,
    StorageNativeMigration,
)
from .fleet import heartbeat_has_image
from .placement import node_can_fit_available, sandbox_required_capabilities
from .registry_refs import portable_snapshot_for_route


def validate_prepared_migration_metadata(
    prepared: Any,
) -> tuple[str, str, dict[str, Any]]:
    """Validate source /migration/prepare metadata; returns (schema, sha256, snapshot)."""
    if not isinstance(prepared, dict):
        raise ValueError("source returned invalid migration metadata")
    storage_schema = str(prepared.get("storage_schema") or "")
    if storage_schema not in SUPPORTED_STORAGE_NATIVE_MIGRATION_SCHEMAS:
        raise ValueError("unsupported migration storage schema")
    storage_snapshot = StorageNativeMigration.from_dict(
        prepared.get("storage_snapshot")
    )
    snapshot_sha256 = str(prepared.get("snapshot_sha256") or "")
    if storage_snapshot.schema != storage_schema:
        raise ValueError("source schema does not match snapshot descriptor")
    if storage_snapshot.sha256 != snapshot_sha256:
        raise ValueError("source snapshot digest does not match metadata")
    return storage_schema, snapshot_sha256, storage_snapshot.to_dict()


def validate_staged_migration_metadata(
    response_body: dict[str, Any],
    *,
    expected_schema: str,
    source_snapshot: dict[str, Any],
) -> dict[str, Any]:
    """Validate destination /v1/migrations/import metadata against source manifest."""
    if str(response_body.get("storage_schema") or "") != expected_schema:
        raise ValueError("destination changed the storage schema")
    parsed_destination = StorageNativeMigration.from_dict(
        response_body.get("storage_snapshot")
    )
    if (
        parsed_destination.manifest
        != StorageNativeMigration.from_dict(source_snapshot).manifest
    ):
        raise ValueError("destination changed portable migration metadata")
    return parsed_destination.to_dict()


def build_migration_destination_route(
    source_route: SandboxRoute | None,
    migration: SandboxMigration,
) -> SandboxRoute:
    """Project the destination SandboxRoute whose registry leases must be ensured."""
    destination_snapshot = StorageNativeMigration.from_dict(migration.storage_snapshot)
    destination_publication = destination_snapshot.reference
    if source_route is None:
        raise ValueError("source route disappeared")
    return replace(
        source_route,
        node_id=migration.destination_node_id,
        job_id=migration.destination_job_id,
        node_url=migration.destination_node_url,
        storage_schema=migration.storage_schema,
        snapshot_manifest_digest=destination_publication.manifest_digest,
        snapshot_repository=destination_publication.repository,
        snapshot_tag=destination_publication.tag,
        storage_snapshot=destination_snapshot.to_dict(),
    )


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
        snapshot = portable_snapshot_for_route(route)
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
            snapshot = portable_snapshot_for_route(route)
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

    required_destination_capabilities = sandbox_required_capabilities(source.spec)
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

    route_index = placement_route_index(route_list)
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
        available = node_available_resources(heartbeat, node_routes)
        requested = (
            source.resources
            if require_active_resources
            else ResourceQuantity(disk_mb=source.resources.disk_mb)
        )
        if requested.disk_mb <= 0 or not node_can_fit_available(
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
            0 if heartbeat_has_image(heartbeat, image) else 1,
            reservations.get(heartbeat.node_id, 0),
            -available_by_node[heartbeat.node_id].disk_mb,
            heartbeat.node_id,
        ),
    )


def migration_pending_demand_id(sandbox_id: str) -> str:
    return f"__migration__:{sandbox_id}"


def parse_detach_request(raw: Any) -> tuple[bool, dict[str, Any] | None]:
    """Validate a worker-detach JSON payload and return ``(require_cold, if_cold)``."""
    if not isinstance(raw, dict) or (raw and set(raw) != {"if_cold"}):
        raise ValueError("sandbox detach payload must be empty or contain if_cold")
    if not raw:
        return False, None
    if_cold = raw["if_cold"]
    if not isinstance(if_cold, dict):
        raise ValueError("conditional detach requires an owner observation")
    return True, if_cold


def cold_offload_fence_matches(
    expected: dict[str, Any],
    provided: dict[str, Any],
) -> bool:
    """Return whether a client's conditional detach observation matches the route fence."""
    return provided == expected and all(
        type(provided[key]) is type(value) for key, value in expected.items()
    )


def parse_migration_request(
    raw: Any,
    *,
    default_migration_id: str,
) -> tuple[str, str, bool]:
    """Validate a migration POST payload and return ``(migration_id, destination, soft_drain)``."""
    if not isinstance(raw, dict):
        raise ValueError("migration payload must be a JSON object")
    migration_id = str(raw.get("migration_id") or default_migration_id).strip()
    requested_destination = str(raw.get("destination_node_id") or "").strip()
    soft_drain = raw.get("soft_drain") is True
    return migration_id, requested_destination, soft_drain
