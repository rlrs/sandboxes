"""Provider node observation, continuity checks, and route-reservation projection."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
import sys
import time
from typing import Any, Callable, Iterable
from urllib.error import HTTPError, URLError

from ..agent import fetch_node_agent_heartbeat
from ..capabilities import STORAGE_NATIVE_CAPABILITY, STORAGE_NATIVE_DETACH_CAPABILITY
from ..config import DeploymentConfig
from ..control_state import (
    CONTINUITY_VERIFIED_THROUGH,
    QUARANTINE_EPOCH,
    QUARANTINE_REASON,
    ControlStateStore,
    quarantined_labels,
    recovered_labels,
)
from ..deployment import BUILDER_LABEL, DEPLOYMENT_LABEL, NODE_LABEL
from ..disk_claims import IDLE_MEMORY_CLAIM_MB
from ..models import (
    InstancePhase,
    NodeHeartbeat,
    ProviderInstance,
    ResourceQuantity,
    SandboxDemand,
    SandboxNode,
    SandboxPlacementRequest,
    ScalePolicy,
    parse_iso_datetime,
    utc_now,
)
from ..policy import unreachable_node_stop_ready
from ..providers.base import ComputeProvider, ProviderError
from ..registry import merge_jobs_and_heartbeats
from ..routing import (
    RoutingStore,
    SandboxRoute,
    is_portable_parked_route,
    is_worker_detachable_parked_route,
)
from ..usage_history import (
    UsageHistory,
    demand_with_usage_forecast,
    record_inventory_usage,
)

_USAGE_HISTORIES: dict[Path, UsageHistory] = {}


@dataclass(frozen=True)
class ProviderObservation:
    jobs: list[ProviderInstance]
    nodes: list[SandboxNode]
    sandbox_nodes: list[SandboxNode]
    builder_nodes: list[SandboxNode]
    unreachable_probe_results: list[dict[str, Any]]
    # Lease-expired empty workers whose direct probe failed in transport.
    unreachable_probe_failed_job_ids: frozenset[str]
    final_heartbeat_job_ids: tuple[str, ...]
    orphaned_stale_heartbeat_job_ids: tuple[str, ...]
    # Routes a verified same-boot quarantine probe proved absent.
    retired_routes: tuple[SandboxRoute, ...] = ()


def is_managed_compute_instance(job: ProviderInstance, deployment_id: str) -> bool:
    """Return whether a provider instance belongs to this managed deployment."""

    return bool(
        deployment_id
        and job.labels.get(DEPLOYMENT_LABEL) == deployment_id
        and (
            job.labels.get(NODE_LABEL) == "true"
            or job.labels.get(BUILDER_LABEL) == "true"
        )
    )


def should_include_job(
    job: ProviderInstance,
    config: DeploymentConfig,
    provider: ComputeProvider,
    include_ids: set[str],
) -> bool:
    if job.id in include_ids:
        return True
    if not is_managed_compute_instance(job, config.deployment_id):
        return False
    return provider.instance_is_eligible(job)


def sandbox_pool_nodes(nodes: list[Any]) -> list[Any]:
    return [node for node in nodes if node.job.labels.get(NODE_LABEL) == "true"]


def builder_pool_nodes(nodes: list[Any]) -> list[Any]:
    return [node for node in nodes if node.job.labels.get(BUILDER_LABEL) == "true"]


def nodes_with_drain_admission_reopened(
    nodes: list[SandboxNode],
    job_ids: set[str],
) -> list[SandboxNode]:
    """Return a planning-only view where selected drain intents are canceled."""

    reopened: list[SandboxNode] = []
    for node in nodes:
        heartbeat = node.heartbeat
        if node.job_id not in job_ids or heartbeat is None:
            reopened.append(node)
            continue
        reopened.append(
            replace(
                node,
                heartbeat=replace(
                    heartbeat,
                    draining=False,
                    admission_open=True,
                ),
            )
        )
    return reopened


def guest_continuity_matches(
    previous: NodeHeartbeat,
    fresh: NodeHeartbeat,
    routes: tuple[SandboxRoute, ...],
) -> bool:
    """A reachable endpoint alone cannot restore placement authority."""
    if (
        not fresh.node_epoch
        or not fresh.inventory_complete
        or fresh.active_sandbox_creates
        or fresh.node_epoch in previous.retired_node_epochs
    ):
        return False
    anchor = previous.labels.get(QUARANTINE_EPOCH, previous.node_epoch)
    if anchor != fresh.node_epoch and (
        routes or fresh.inventory or fresh.active_workloads
    ):
        return False
    inventory = {item.sandbox_id: item for item in fresh.inventory}
    if len(inventory) != len(fresh.inventory):
        return False
    for route in routes:
        item = inventory.get(route.sandbox_id)
        if (
            item is None
            or route.node_epoch != fresh.node_epoch
            or route.node_id != fresh.node_id
            or (route.generation, route.create_operation_id, route.spec_hash)
            != (item.generation, item.operation_id, item.spec_hash)
        ):
            return False
    return True


def unverified_interruption(job: ProviderInstance, heartbeat: NodeHeartbeat) -> bool:
    """A provider interruption newer than the last verified guest continuity."""
    verified = parse_iso_datetime(heartbeat.labels.get(CONTINUITY_VERIFIED_THROUGH))
    return job.interrupted_at is not None and (
        verified is None or job.interrupted_at > verified
    )


def sandbox_route_reservations(
    routes: Iterable[SandboxRoute],
) -> dict[str, tuple[SandboxRoute, ...]]:
    routes_by_job: dict[str, list[SandboxRoute]] = {}
    for route in routes:
        if route.worker_state == "detached" and is_portable_parked_route(route):
            continue
        job_id = route.job_id.strip()
        if not job_id:
            continue
        routes_by_job.setdefault(job_id, []).append(route)
    return {
        job_id: tuple(sorted(items, key=lambda route: route.sandbox_id))
        for job_id, items in routes_by_job.items()
    }


def _heartbeat_inventory_contains_route(
    inventory: dict[str, Any],
    route: SandboxRoute,
) -> bool:
    item = inventory.get(route.sandbox_id)
    if item is None:
        return False
    if route.generation <= 0 and item.generation <= 0:
        return True
    return bool(
        route.generation == item.generation
        and route.create_operation_id == item.operation_id
        and route.spec_hash == item.spec_hash
    )


def _storage_native_stop_set_has_detachable_storage(
    nodes_by_job_id: dict[str, SandboxNode],
    stop_job_ids: tuple[str, ...],
    routes_by_job: dict[str, tuple[SandboxRoute, ...]],
) -> bool:
    for job_id in stop_job_ids:
        routes = tuple(
            route
            for route in routes_by_job.get(job_id, ())
            if route.worker_state != "detached"
        )
        if not routes:
            continue
        node = nodes_by_job_id.get(job_id)
        heartbeat = node.heartbeat if node is not None else None
        if not (
            node is not None
            and node.heartbeat_fresh
            and heartbeat is not None
            and heartbeat.inventory_complete
            and STORAGE_NATIVE_CAPABILITY in heartbeat.capabilities
            and STORAGE_NATIVE_DETACH_CAPABILITY in heartbeat.capabilities
            and all(is_worker_detachable_parked_route(route) for route in routes)
        ):
            return False
        inventory = {item.sandbox_id: item for item in heartbeat.inventory}
        for route in routes:
            if route.worker_state == "attached" and not _heartbeat_inventory_contains_route(
                inventory, route
            ):
                return False
    return True


def partition_storage_native_detachable_stop_job_ids(
    nodes: list[SandboxNode],
    requested_job_ids: tuple[str, ...],
    routes_by_job: dict[str, tuple[SandboxRoute, ...]],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Allow stops whose remaining routes can release worker-local storage."""
    if not requested_job_ids:
        return (), ()
    nodes_by_job_id = {node.job_id: node for node in nodes}
    allowed: list[str] = []
    blocked: list[str] = []
    for job_id in dict.fromkeys(requested_job_ids):
        if _storage_native_stop_set_has_detachable_storage(
            nodes_by_job_id, (job_id,), routes_by_job
        ):
            allowed.append(job_id)
        else:
            blocked.append(job_id)
    return tuple(allowed), tuple(blocked)


def apply_route_reservations_to_heartbeats(
    heartbeats: dict[str, NodeHeartbeat],
    routes_by_job: dict[str, tuple[SandboxRoute, ...]],
) -> dict[str, NodeHeartbeat]:
    """Conservatively merge newer route reservations into stale heartbeats."""

    reconciled: dict[str, NodeHeartbeat] = {}
    for job_id, heartbeat in heartbeats.items():
        inventory = {item.sandbox_id: item for item in heartbeat.inventory}
        missing_routes = [
            route
            for route in routes_by_job.get(job_id, ())
            if route.worker_state != "detached"
            if not _heartbeat_inventory_contains_route(inventory, route)
        ]
        missing_resources = ResourceQuantity()
        for route in missing_routes:
            missing_resources = missing_resources + ResourceQuantity(
                disk_mb=route.resources.disk_mb
            )
        used = heartbeat.used_resources + missing_resources
        # A newly assigned create/wake may precede its worker reservation.
        # Forecast that near-term RAM demand, but do not reserve every parked
        # owner's limit. The worker and route views describe overlapping work;
        # taking their maximum avoids charging the same transition twice.
        transitioning = {
            (item.sandbox_id, item.generation, item.spec_hash, item.operation_id):
                item.resources.memory_mb
            for item in heartbeat.inventory
            if item.state in {"creating", "waking"}
        }
        for route in routes_by_job.get(job_id, ()):
            if route.worker_state == "attached" and route.state in {
                "creating",
                "waking",
            }:
                identity = (
                    route.sandbox_id,
                    route.generation,
                    route.spec_hash,
                    route.create_operation_id,
                )
                transitioning[identity] = max(
                    transitioning.get(identity, 0),
                    route.resources.memory_mb,
                )
        reserved = replace(
            heartbeat.reserved_resources,
            memory_mb=max(
                heartbeat.reserved_resources.memory_mb,
                sum(transitioning.values()),
            ),
        )
        active_sandboxes = heartbeat.active_sandboxes + len(missing_routes)
        reconciled[job_id] = replace(
            heartbeat,
            used_resources=used,
            reserved_resources=reserved,
            active_sandboxes=active_sandboxes,
        )
    return reconciled


def apply_route_reservations_to_nodes(
    nodes: list[SandboxNode],
    routes_by_job: dict[str, tuple[SandboxRoute, ...]],
) -> list[SandboxNode]:
    """Keep route ownership visible even when a job has no heartbeat record."""

    reconciled: list[SandboxNode] = []
    for node in nodes:
        heartbeat = node.heartbeat
        owns_releasable_inventory = bool(
            node.heartbeat_fresh
            and heartbeat is not None
            and heartbeat.inventory_complete
            and STORAGE_NATIVE_CAPABILITY in heartbeat.capabilities
            and STORAGE_NATIVE_DETACH_CAPABILITY in heartbeat.capabilities
            and all(
                is_worker_detachable_parked_route(route)
                for route in routes_by_job.get(node.job_id, ())
                if route.worker_state != "detached"
            )
        )
        reconciled.append(
            replace(
                node,
                active_sandboxes=(
                    node.active_sandboxes
                    if owns_releasable_inventory
                    else max(
                        node.active_sandboxes,
                        len(routes_by_job.get(node.job_id, ())),
                    )
                ),
            )
        )
    return reconciled


def build_activity_sandbox_warm_resources(
    *,
    active_image_builds: int,
    pending_image_builds: int,
    prepared_builder_count: int,
    policy: ScalePolicy,
) -> ResourceQuantity:
    del prepared_builder_count
    if max(0, active_image_builds) <= 0 and max(0, pending_image_builds) <= 0:
        return ResourceQuantity()
    capacity = policy.default_node_resources
    return ResourceQuantity(
        vcpu=min(1.0, capacity.vcpu),
        memory_mb=min(512, capacity.memory_mb),
        disk_mb=min(1024, capacity.disk_mb),
    )


def demand_with_build_warm_resources(
    demand: SandboxDemand,
    build_warm_resources: ResourceQuantity,
) -> SandboxDemand:
    desired = demand.desired_resources
    supplement = ResourceQuantity(
        vcpu=max(0.0, build_warm_resources.vcpu - desired.vcpu),
        memory_mb=max(0, build_warm_resources.memory_mb - desired.memory_mb),
        disk_mb=max(0, build_warm_resources.disk_mb - desired.disk_mb),
    )
    if supplement == ResourceQuantity():
        return demand
    return replace(
        demand,
        prepared_placement_requests=(
            *demand.prepared_placement_requests,
            SandboxPlacementRequest(resources=supplement),
        ),
    )


def _initial_disk_claim_mb(config: DeploymentConfig, heartbeats: Iterable[NodeHeartbeat]) -> int:
    """What a worker charges a new sandbox's disk at create; 0 if not dynamic."""

    for heartbeat in heartbeats:
        metrics = heartbeat.runtime_metrics
        if metrics is not None and metrics.storage_workspace_grant_mb > 0:
            return (
                metrics.storage_workspace_grant_mb
                + metrics.storage_memory_idle_claim_mb
            )
    sandbox = config.sandbox
    if sandbox.direct_workspace_initial_grant_mb > 0:
        return sandbox.direct_workspace_initial_grant_mb + IDLE_MEMORY_CLAIM_MB
    return 0


def demand_forecast_from_usage(
    config: DeploymentConfig,
    demand: SandboxDemand,
    heartbeats: list[NodeHeartbeat],
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
) -> SandboxDemand:
    """Record running sandboxes' usage, then size cold demand from that history."""

    path = config.usage_history_file()
    history = _USAGE_HISTORIES.get(path)
    if history is None:
        history = _USAGE_HISTORIES[path] = UsageHistory.load(path)
    now = time.time()
    images = {
        (route.sandbox_id, route.generation): str(route.spec.get("image") or "")
        for routes in route_reservations.values()
        for route in routes
    }
    record_inventory_usage(history, heartbeats, images, now)
    history.prune(now)
    forecast = demand_with_usage_forecast(
        demand,
        history,
        initial_disk_claim_mb=_initial_disk_claim_mb(config, heartbeats),
        now=now,
    )
    try:
        history.save_if_due(now)
    except OSError as exc:
        print(f"warning: could not save sandbox usage history: {exc}", file=sys.stderr)
    return forecast


def probe_unreachable_node(
    heartbeat: NodeHeartbeat,
    bearer_token: str | None,
    heartbeat_ttl_seconds: int = 60,
    *,
    fetch_heartbeat: Callable[..., NodeHeartbeat] = fetch_node_agent_heartbeat,
    now: datetime | None = None,
) -> tuple[NodeHeartbeat | None, bool]:
    """Recover a lost push path; only transport failure supports retirement."""
    if not heartbeat.node_url:
        return None, False
    try:
        fresh = fetch_heartbeat(
            heartbeat.node_url,
            bearer_token=bearer_token,
            timeout_seconds=3.0,
        )
    except Exception as exc:
        reason = exc.__cause__ or exc
        # HTTP/auth/schema failures prove contact, not VM loss. Do not turn a
        # token or protocol misconfiguration into destructive VM retirement.
        return None, isinstance(reason, (URLError, OSError)) and not isinstance(
            reason, HTTPError
        )
    if (fresh.job_id, fresh.node_id, fresh.deployment_id) != (
        heartbeat.job_id,
        heartbeat.node_id,
        heartbeat.deployment_id,
    ):
        return None, False
    checked_at = now or utc_now()
    if not fresh.is_fresh(checked_at, heartbeat_ttl_seconds):
        return None, False
    # The probe reached this canonical endpoint; that is the proven node URL.
    return replace(fresh, node_url=heartbeat.node_url, received_at=checked_at), False


def probe_nodes(
    heartbeats: dict[str, NodeHeartbeat],
    bearer_token: str | None,
    ttl_seconds: int,
    *,
    probe_one: Callable[..., tuple[NodeHeartbeat | None, bool]] = probe_unreachable_node,
) -> dict[str, tuple[NodeHeartbeat | None, bool]]:
    """Probe each worker directly, eight at a time; results in input order."""
    if not heartbeats:
        return {}
    with ThreadPoolExecutor(max_workers=min(8, len(heartbeats))) as pool:
        futures = {
            job_id: pool.submit(probe_one, heartbeat, bearer_token, ttl_seconds)
            for job_id, heartbeat in heartbeats.items()
        }
    return {job_id: future.result() for job_id, future in futures.items()}


def _retire_absent_routes(
    routing_store: RoutingStore,
    fresh: NodeHeartbeat,
    routes: tuple[SandboxRoute, ...],
) -> tuple[tuple[SandboxRoute, ...], list[SandboxRoute]]:
    """Apply a verified same-boot inventory's absences by the ingest rules."""
    removed, _ = routing_store.reconcile_sandboxes_for_node(
        fresh.node_url or "",
        (),
        node_id=fresh.node_id,
        job_id=fresh.job_id,
        reported_sandbox_ids=[item.sandbox_id for item in fresh.inventory],
        observed_at=fresh.freshness_at.isoformat(),
        node_epoch=fresh.node_epoch,
        activity_epoch=fresh.activity_epoch,
    )
    return tuple(
        route
        for route in routes
        if (current := routing_store.get_sandbox_readonly(route.sandbox_id)) is not None
        and current.job_id == route.job_id
        and current.worker_state != "detached"
    ), removed


def quarantine_unverified_guests(
    jobs: list[ProviderInstance],
    heartbeats: dict[str, NodeHeartbeat],
    *,
    control_state: ControlStateStore,
    policy: ScalePolicy,
    deployment_id: str,
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    execution_authorized: bool,
    bearer_token: str | None,
    routing_store: RoutingStore | None = None,
    retired_routes: list[SandboxRoute] | None = None,
    probe_nodes_fn: Callable[
        [dict[str, NodeHeartbeat], str | None, int],
        dict[str, tuple[NodeHeartbeat | None, bool]],
    ] = probe_nodes,
) -> tuple[list[ProviderInstance], dict[str, NodeHeartbeat]]:
    """Fence unverified guests; ``retired_routes`` receives verified absences."""
    candidates: dict[str, NodeHeartbeat] = {}
    jobs_by_id = {job.id: job for job in jobs}
    for job in jobs:
        previous = heartbeats.get(job.id)
        if job.is_final or not is_managed_compute_instance(job, deployment_id):
            continue
        if previous is None:
            continue
        unready = job.is_unavailable or unverified_interruption(job, previous)
        if not (
            unready
            or previous.labels.get(QUARANTINE_REASON)
            or not previous.is_fresh(utc_now(), policy.heartbeat_ttl_seconds)
        ):
            continue
        reason = (
            "provider_readiness_unverified"
            if unready
            else "heartbeat_continuity_unverified"
        )
        if execution_authorized:
            guarded = control_state.quarantine_node(job.id, reason)
            if guarded is None:
                continue
        else:
            guarded = replace(
                previous,
                admission_open=False,
                labels=quarantined_labels(previous, reason),
            )
        heartbeats[job.id] = guarded
        if job.state == "RUNNING":
            candidates[job.id] = guarded
    recovered: set[str] = set()
    probes = probe_nodes_fn(candidates, bearer_token, policy.heartbeat_ttl_seconds)
    for jid, (fresh, _transport_failed) in probes.items():
        previous, routes = candidates[jid], route_reservations.get(jid, ())
        if fresh is None:
            continue
        reported = {item.sandbox_id for item in fresh.inventory}
        if (
            routing_store is not None
            and fresh.node_epoch
            == previous.node_epoch
            == previous.labels.get(QUARANTINE_EPOCH)
            and guest_continuity_matches(
                previous,
                fresh,
                tuple(route for route in routes if route.sandbox_id in reported),
            )
        ):
            routes, removed = _retire_absent_routes(routing_store, fresh, routes)
            if retired_routes is not None:
                retired_routes.extend(removed)
        if not guest_continuity_matches(previous, fresh, routes):
            continue
        verified_through = jobs_by_id[jid].interrupted_at
        if not execution_authorized:
            fresh = replace(
                fresh, labels=recovered_labels(fresh, previous, verified_through)
            )
        elif (
            fresh := control_state.recover_quarantined_node(
                fresh, verified_through=verified_through
            )
        ) is None:
            continue
        heartbeats[jid] = fresh
        recovered.add(jid)
    jobs = [
        replace(job, phase=InstancePhase.RUNNING)
        if job.id in recovered
        else replace(job, phase=InstancePhase.UNAVAILABLE)
        if job.id in heartbeats
        and heartbeats[job.id].labels.get(QUARANTINE_REASON)
        and not job.is_final
        else job
        for job in jobs
    ]
    return jobs, heartbeats


def observe_provider_nodes(
    *,
    jobs: list[ProviderInstance],
    provider: ComputeProvider,
    provider_state: Any,
    control_state: ControlStateStore,
    policy: ScalePolicy,
    deployment_id: str,
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    execution_authorized: bool,
    retrieve_history: bool,
    node_control_bearer_token: str | None = None,
    routing_store: RoutingStore | None = None,
    probe_nodes_fn: Callable[
        [dict[str, NodeHeartbeat], str | None, int],
        dict[str, tuple[NodeHeartbeat | None, bool]],
    ] = probe_nodes,
    quarantine_fn: Callable[..., tuple[list[ProviderInstance], dict[str, NodeHeartbeat]]] | None = None,
) -> ProviderObservation:
    """Normalize provider continuity and heartbeat evidence into node state."""
    del provider_state
    heartbeats = control_state.load_heartbeats()
    jobs_by_id = {job.id: job for job in jobs}
    if retrieve_history:
        for job in tuple(jobs):
            heartbeat = heartbeats.get(job.id)
            owned_routes = route_reservations.get(job.id, ())
            stale_heartbeat = bool(
                heartbeat is not None
                and not heartbeat.is_fresh(utc_now(), policy.heartbeat_ttl_seconds)
            )
            route_epoch_mismatch = bool(
                heartbeat is not None
                and heartbeat.node_epoch
                and any(
                    route.node_epoch and route.node_epoch != heartbeat.node_epoch
                    for route in owned_routes
                )
            )
            continuity_history_required = bool(
                provider.requires_continuity_history
                and is_managed_compute_instance(job, deployment_id)
            )
            should_retrieve_history = bool(
                job.state == "RUNNING"
                and not job.is_lost
                and (
                    continuity_history_required
                    or (owned_routes and (stale_heartbeat or route_epoch_mismatch))
                )
            )
            if not should_retrieve_history:
                continue
            try:
                jobs_by_id[job.id] = provider.retrieve_instance(
                    job.id,
                    include_updates=True,
                )
            except ProviderError:
                continue
        jobs = [jobs_by_id[job.id] for job in jobs]

    provider_job_ids = {job.id for job in jobs}
    orphaned_stale_heartbeat_job_ids = tuple(
        sorted(
            job_id
            for job_id, heartbeat in heartbeats.items()
            if job_id not in provider_job_ids
            and not route_reservations.get(job_id)
            and not heartbeat.is_fresh(utc_now(), policy.heartbeat_ttl_seconds)
        )
    )
    if orphaned_stale_heartbeat_job_ids and execution_authorized:
        control_state.remove_heartbeats(orphaned_stale_heartbeat_job_ids)
        heartbeats = {
            job_id: heartbeat
            for job_id, heartbeat in heartbeats.items()
            if job_id not in orphaned_stale_heartbeat_job_ids
        }

    retired_routes: list[SandboxRoute] = []
    if provider.requires_guest_continuity:
        if quarantine_fn is not None:
            jobs, heartbeats = quarantine_fn(
                jobs,
                heartbeats,
                control_state=control_state,
                policy=policy,
                deployment_id=deployment_id,
                route_reservations=route_reservations,
                execution_authorized=execution_authorized,
                bearer_token=node_control_bearer_token,
                routing_store=routing_store if execution_authorized else None,
                retired_routes=retired_routes,
            )
        else:
            jobs, heartbeats = quarantine_unverified_guests(
                jobs,
                heartbeats,
                control_state=control_state,
                policy=policy,
                deployment_id=deployment_id,
                route_reservations=route_reservations,
                execution_authorized=execution_authorized,
                bearer_token=node_control_bearer_token,
                routing_store=routing_store if execution_authorized else None,
                retired_routes=retired_routes,
                probe_nodes_fn=probe_nodes_fn,
            )

    observed_nodes = merge_jobs_and_heartbeats(
        jobs,
        apply_route_reservations_to_heartbeats(heartbeats, route_reservations),
        policy,
    )
    unreachable_probe_results: list[dict[str, Any]] = []
    probe_failed: set[str] = set()
    expired = {
        node.job_id: node.heartbeat
        for node in observed_nodes
        if is_managed_compute_instance(node.job, deployment_id)
        and node.heartbeat is not None
        and unreachable_node_stop_ready(node, policy)
    }
    probes = probe_nodes_fn(
        expired, node_control_bearer_token, policy.heartbeat_ttl_seconds
    )
    for job_id, (fresh, transport_failed) in probes.items():
        unreachable_probe_results.append(
            {
                "jobId": job_id,
                "status": (
                    "healthy"
                    if fresh
                    else "unreachable"
                    if transport_failed
                    else "unverified"
                ),
            }
        )
        stored = heartbeats[job_id]
        if transport_failed:
            probe_failed.add(job_id)
        elif fresh is not None and fresh.node_epoch == stored.node_epoch:
            heartbeats[job_id] = (
                control_state.receive_heartbeat(fresh).stored
                if execution_authorized
                else fresh
            )
        else:
            heartbeats[job_id] = replace(stored, inventory_complete=False)

    final_heartbeat_job_ids = tuple(
        sorted(job.id for job in jobs if job.is_final and job.id in heartbeats)
    )
    if final_heartbeat_job_ids and execution_authorized:
        control_state.remove_heartbeats(final_heartbeat_job_ids)
        heartbeats = {
            job_id: heartbeat
            for job_id, heartbeat in heartbeats.items()
            if job_id not in final_heartbeat_job_ids
        }
    heartbeats = apply_route_reservations_to_heartbeats(heartbeats, route_reservations)
    nodes = merge_jobs_and_heartbeats(jobs, heartbeats, policy)
    nodes = apply_route_reservations_to_nodes(nodes, route_reservations)
    return ProviderObservation(
        jobs=jobs,
        nodes=nodes,
        sandbox_nodes=sandbox_pool_nodes(nodes),
        builder_nodes=builder_pool_nodes(nodes),
        unreachable_probe_results=unreachable_probe_results,
        unreachable_probe_failed_job_ids=frozenset(probe_failed),
        final_heartbeat_job_ids=final_heartbeat_job_ids,
        orphaned_stale_heartbeat_job_ids=orphaned_stale_heartbeat_job_ids,
        retired_routes=tuple(retired_routes),
    )
