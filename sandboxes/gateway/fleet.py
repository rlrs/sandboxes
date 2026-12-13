"""Freshness-filtered reads of the worker heartbeat store."""

from __future__ import annotations

from typing import Any

from ..control_state import ControlStateStore
from ..image_models import image_id_from_tag
from ..managed_registry import canonical_image_digest_ref, registry_host_from_image_ref
from ..models import NodeHeartbeat, utc_now
from .registry_refs import RegistryReferences


class FleetView:
    """Which workers may take new work, and which already cache an image.

    Reads only the shared heartbeat store, so every request thread shares one
    instance. Per-request transport state derived from a lookup (the pooled
    body origin) stays on the handler.
    """

    def __init__(
        self, store: ControlStateStore, heartbeat_ttl_seconds: int, *,
        registry_refs: RegistryReferences,
    ) -> None:
        self.store = store
        self.heartbeat_ttl_seconds = heartbeat_ttl_seconds
        self.registry_refs = registry_refs

    def ready_heartbeats(self) -> list[NodeHeartbeat]:
        now = utc_now()
        return [
            heartbeat
            for heartbeat in self.store.load_heartbeats().values()
            if heartbeat.node_url
            and not heartbeat.draining
            and heartbeat.admission_open
            and heartbeat.is_fresh(now, self.heartbeat_ttl_seconds)
        ]

    def ready_sandbox_heartbeats(self) -> list[NodeHeartbeat]:
        return [
            heartbeat for heartbeat in self.ready_heartbeats()
            if "sandbox" in heartbeat.capabilities
        ]

    def heartbeat_for_route(
        self, *, job_id: str, include_inventory: bool = True,
    ) -> NodeHeartbeat | None:
        # Every persisted sandbox and exec route has a non-empty immutable job
        # binding. An exact miss means that worker heartbeat is unavailable;
        # scanning unrelated node inventories cannot make the route current.
        return (
            self.store.get_heartbeat(job_id) if include_inventory
            else self.store.get_heartbeat(job_id, include_inventory=False)
        )

    def body_keepalive_origin(self, heartbeat: NodeHeartbeat | None) -> str | None:
        """The origin that may reuse a connection after a fully framed body."""
        return (
            heartbeat.node_url.rstrip("/")
            if heartbeat is not None and heartbeat.node_url
            and heartbeat.is_fresh(utc_now(), self.heartbeat_ttl_seconds)
            else None
        )

    def nodes_with_cached_image(
        self, image: str, heartbeats: list[NodeHeartbeat], *, image_id: str = "",
    ) -> set[str]:
        """Nodes whose heartbeat cache proves the image; unknown caches are absent."""
        if not image.strip() and not image_id.strip():
            return set()
        image_keys = requested_image_cache_keys(
            image, image_id, require_digest=self.registry_refs.requires_digest_identity(image),
        )
        return {
            heartbeat.node_id
            for heartbeat in heartbeats
            if heartbeat.cached_images_known
            and image_keys.intersection(heartbeat.cached_images)
        }


def node_metadata(heartbeat: NodeHeartbeat) -> dict[str, Any]:
    return {
        "node_id": heartbeat.node_id,
        "job_id": heartbeat.job_id,
        "node_url": heartbeat.node_url or "",
        "active_sandboxes": heartbeat.active_sandboxes,
    }


def heartbeat_has_image(
    heartbeat: NodeHeartbeat,
    image: str,
    image_id: str = "",
    *,
    require_digest: bool = False,
) -> bool:
    if not heartbeat.cached_images_known:
        return False
    image_keys = requested_image_cache_keys(
        image,
        image_id,
        require_digest=require_digest,
    )
    return bool(image_keys.intersection(heartbeat.cached_images))


def requested_image_cache_keys(
    image: str,
    image_id: str = "",
    *,
    require_digest: bool = False,
) -> set[str]:
    """Return only cache identities that prove the requested image is present."""

    digest_ref = canonical_image_digest_ref(image)
    if digest_ref:
        return {image.strip(), digest_ref}
    # A mutable host-qualified tag can move independently of a node heartbeat.
    # It must be resolved to a digest (or pulled again) before it is a cache hit.
    if require_digest and registry_host_from_image_ref(image):
        return set()
    return {item for item in (image, image_id, image_id_from_tag(image)) if item}


NODE_RECONCILE_PROXY_TIMEOUT_SECONDS = 5


def sandbox_list_bytes(
    store: Any,
    routing_store: Any,
    heartbeat_ttl_seconds: int,
    *,
    renderer: Any = None,
    status_only: bool = False,
    sandbox_ids: tuple[str, ...] = (),
) -> bytes:
    from ..fleet_reader import FleetResponseRenderer

    heartbeats = store.load_heartbeats(shared=True)
    heartbeats_by_node_id = {
        heartbeat.node_id: heartbeat for heartbeat in heartbeats.values()
    }
    rows = (
        routing_store.sandbox_status_rows_readonly(sandbox_ids)
        if status_only
        else routing_store.sandbox_route_rows_readonly()
    )
    return (renderer or FleetResponseRenderer(status_only=status_only)).render(
        rows,
        heartbeats_by_node_id,
        heartbeat_ttl_seconds,
    )


def list_sandboxes_from_cache(state: Any) -> bytes:
    def _compute() -> bytes:
        if state.fleet_snapshot_reader is not None:
            return state.fleet_snapshot_reader.read()
        fleet = state.services.fleet
        return sandbox_list_bytes(fleet.store, state.routing_store, fleet.heartbeat_ttl_seconds)

    return state.runtime_state.fleet_list.run(None, _compute)


def list_sandbox_statuses(state: Any, sandbox_ids: tuple[str, ...]) -> bytes:
    def _compute() -> bytes:
        if state.fleet_snapshot_reader is not None:
            return state.fleet_snapshot_reader.read_status(sandbox_ids)
        fleet = state.services.fleet
        return sandbox_list_bytes(
            fleet.store,
            state.routing_store,
            fleet.heartbeat_ttl_seconds,
            status_only=True,
            sandbox_ids=sandbox_ids,
        )

    return state.runtime_state.fleet_status.run(sandbox_ids, _compute)


def enrich_sandbox_record(record: dict[str, Any], heartbeat: NodeHeartbeat) -> dict[str, Any]:
    enriched = dict(record)
    enriched["node"] = node_metadata(heartbeat)
    return enriched


def route_only_sandbox_record(
    route: Any,
    heartbeat: NodeHeartbeat | None,
    *,
    heartbeat_ttl_seconds: int = 120,
) -> dict[str, Any]:
    from .. import models as _models
    from ..exec_routing import heartbeat_proves_route_absent
    from ..routing import is_portable_parked_route

    spec = dict(route.spec)
    if spec.get("id") != route.sandbox_id:
        raise ValueError("sandbox route spec does not match its id")
    image = str(spec.get("image") or "")
    labels = spec.get("labels")
    labels = dict(labels) if isinstance(labels, dict) else {}
    node_fresh = heartbeat is not None and heartbeat.is_fresh(_models.utc_now(), heartbeat_ttl_seconds)
    cached_state = route.state or "unknown"
    route_absent = heartbeat_proves_route_absent(
        heartbeat,
        sandbox_id=route.sandbox_id,
        route_created_at=route.created_at,
        route_updated_at=route.updated_at,
        heartbeat_ttl_seconds=heartbeat_ttl_seconds,
    )
    visible_state = (
        "parked"
        if route.worker_state == "detached" and is_portable_parked_route(route)
        else cached_state
        if cached_state == "creating" or (node_fresh and not route_absent)
        else "unknown"
    )
    record: dict[str, Any] = {
        "id": route.sandbox_id,
        "state": visible_state,
        "cached_state": cached_state,
        "cached": True,
        "route_only": visible_state != "running",
        "spec": spec,
        "resources": route.resources.to_dict(),
        "labels": {str(key): str(value) for key, value in labels.items()},
        "node": {
            "node_id": route.node_id,
            "job_id": route.job_id,
            "node_url": route.node_url,
            "fresh": node_fresh,
            "attached": route.worker_state == "attached",
        },
        "created_at": route.created_at,
        "updated_at": route.updated_at,
    }
    if image:
        record["image"] = image
    if heartbeat is not None:
        node = node_metadata(heartbeat)
        node["fresh"] = node_fresh
        node["attached"] = route.worker_state == "attached"
        record["node"] = node
    return record


def list_sandboxes_across_nodes(state: Any) -> dict[str, Any]:
    from dataclasses import replace
    from ..models import SandboxInventoryEntry
    from ..placement_accounting import route_targets_node
    from ..worker_receipts import route_with_sandbox_record, sandbox_inventory_from_record
    from .registry_refs import RegistryImageReferenceUnavailable

    sandboxes: list[dict[str, Any]] = []
    observed_ids: set[str] = set()
    reconciled_node_urls: set[str] = set()
    heartbeats = state.services.fleet.ready_sandbox_heartbeats()
    heartbeats_by_node_id = {heartbeat.node_id: heartbeat for heartbeat in heartbeats}
    for heartbeat in heartbeats:
        observed_at = utc_now().isoformat()
        response = state.proxy_request(
            heartbeat.node_url or "",
            "/v1/sandboxes",
            method="GET",
            timeout_seconds=NODE_RECONCILE_PROXY_TIMEOUT_SECONDS,
        )
        if response.status >= 400:
            continue
        reconciled_node_urls.add((heartbeat.node_url or "").rstrip("/"))
        payload = response.json()
        raw_sandboxes = payload.get("sandboxes")
        if not isinstance(raw_sandboxes, list):
            continue
        observations: list[SandboxInventoryEntry] = []
        reported_ids: set[str] = set()
        records_by_id: dict[str, dict[str, Any]] = {}
        for record in raw_sandboxes:
            if not isinstance(record, dict):
                continue
            spec = record.get("spec")
            sandbox_id = spec.get("id") if isinstance(spec, dict) else None
            if isinstance(sandbox_id, str) and sandbox_id:
                reported_ids.add(sandbox_id)
                try:
                    observation = sandbox_inventory_from_record(record)
                except (TypeError, ValueError):
                    continue
                observed_ids.add(sandbox_id)
                observations.append(observation)
                records_by_id[sandbox_id] = record
        removed_routes, stale_snapshot_routes = state.routing_store.reconcile_sandboxes_for_node(
            heartbeat.node_url or "",
            observations,
            node_id=heartbeat.node_id,
            job_id=heartbeat.job_id,
            reported_sandbox_ids=reported_ids,
            observed_at=observed_at,
            node_epoch=heartbeat.node_epoch,
            activity_epoch=heartbeat.activity_epoch,
        )
        for route in stale_snapshot_routes:
            state.services.registry_refs.release_snapshot_reference(route)
        for route in removed_routes:
            state.services.registry_refs.release_route_reference(route)
        for sandbox_id in reported_ids:
            stored_route = state.routing_store.get_sandbox_readonly(sandbox_id)
            record = records_by_id.get(sandbox_id)
            if stored_route is None or record is None:
                continue
            if route_targets_node(stored_route, heartbeat):
                try:
                    observed_route = replace(
                        stored_route,
                        node_epoch=heartbeat.node_epoch,
                        activity_epoch=heartbeat.activity_epoch,
                    )
                    confirmed = route_with_sandbox_record(observed_route, record)
                except (TypeError, ValueError):
                    continue
                if (
                    confirmed.generation == stored_route.generation
                    and confirmed.create_operation_id == stored_route.create_operation_id
                    and confirmed.spec_hash == stored_route.spec_hash
                ):
                    try:
                        state.services.registry_refs.ensure_route_reference(confirmed, touch=True)
                    except RegistryImageReferenceUnavailable:
                        current_route = state.routing_store.get_sandbox_readonly(sandbox_id)
                        state.services.registry_refs.release_route_reference(
                            confirmed, keep_route=current_route,
                        )
                        continue
                    try:
                        stored_route = state.routing_store.confirm_sandbox_observation(
                            confirmed, allow_node_epoch_adoption=False,
                        )
                    except BaseException:
                        current_route = state.routing_store.get_sandbox_readonly(sandbox_id)
                        state.services.registry_refs.release_route_reference(
                            confirmed, keep_route=current_route,
                        )
                        raise
                    state.services.registry_refs.release_route_reference(
                        confirmed, keep_route=stored_route,
                    )
                    if stored_route is not None:
                        state.services.sandbox_proxy.cache_parked_job(state, stored_route, record)
            if stored_route is None:
                continue
            sandboxes.append(enrich_sandbox_record(record, heartbeat))
            state.services.registry_refs.ensure_route_reference(stored_route, touch=True)
    for route in state.routing_store.sandbox_routes_readonly():
        if route.sandbox_id in observed_ids:
            continue
        if route.node_url.rstrip("/") in reconciled_node_urls:
            continue
        sandboxes.append(
            route_only_sandbox_record(
                route,
                heartbeats_by_node_id.get(route.node_id),
                heartbeat_ttl_seconds=state.services.fleet.heartbeat_ttl_seconds,
            )
        )
    return {"sandboxes": sandboxes, "cached": False}
