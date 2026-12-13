"""Staged autoscaler reconcile cycle: observe -> decide -> execute."""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
import math
from typing import Any, Callable

from ..autoscaler_state import (
    AutoscalerStateError,
    AutoscalerStateStore,
    DrainIntent,
    ProviderOperation,
    ProviderOperationOutcome,
)
from ..bootstrap import (
    VmBootstrapIntent,
    VmBootstrapRecord,
    build_vm_bootstrap_intents,
    mark_bootstrap_access_refresh,
    prune_bootstrap_records,
)
from ..cold_offload import plan_cold_offload
from ..config import DeploymentConfig
from ..control_state import ControlStateStore
from ..deployment import BUILDER_LABEL, DEDICATED_LABEL, NODE_LABEL
from ..metrics import MetricsStore, build_live_scale_signals
from ..models import (
    LiveScaleSignals,
    ProviderInstance,
    ResourceQuantity,
    SandboxDemand,
    SandboxNode,
    ScaleDecision,
    ScalePolicy,
    utc_now,
)
from ..policy import evaluate_scale, unreachable_node_stop_ready
from ..providers.base import (
    ComputeProvider,
    InstanceBootstrapAccess,
    ProviderError,
)
from ..reconcile import (
    build_create_intents,
    evaluate_builder_scale,
    partition_safe_stop_job_ids,
    requested_builder_nodes,
)
from ..routing import ProgramRequestState, RoutingStore, SandboxRoute
from ..stuck_starts import (
    PRE_OWNED_STATES,
    stuck_start_candidates,
    stuck_starts_due,
    unowned,
)
from ..telemetry import Telemetry
from .actions import (
    DrainReconcileOutcome,
    apply_prepared_provider_operations,
    apply_soft_drain,
    builder_capacity_operation_succeeded,
    delete_stuck_starts,
    drain_intent_to_dict,
    execute_cold_offload,
    journal_create_operations,
    journal_stop_operations,
    reconcile_drain_intents,
    reconcile_provider_operation_inventory,
    replay_pending_deletes,
    sandbox_capacity_operation_succeeded,
)
from .observe import (
    ProviderObservation,
    build_activity_sandbox_warm_resources,
    demand_forecast_from_usage,
    demand_with_build_warm_resources,
    nodes_with_drain_admission_reopened,
    observe_provider_nodes,
    partition_storage_native_detachable_stop_job_ids,
)
from .ports import AutoscalerPorts

_DISABLED_AUTOSCALER_TELEMETRY = Telemetry.disabled("autoscaler")


@dataclass(frozen=True)
class _ScaleEvaluation:
    decision: ScaleDecision
    builder_decision: ScaleDecision
    dedicated_decision: ScaleDecision | None
    pending_drain_intents: list[DrainIntent]
    irreversible_stop_job_ids: set[str]


def partition_sandbox_demand(demand: SandboxDemand) -> tuple[SandboxDemand, SandboxDemand]:
    """Split CPU sandbox demand into shared and dedicated pools (excluding GPU requests)."""

    has_special = any(
        req.resource_class == "dedicated" or req.gpu is not None
        for req in (*demand.placement_requests, *demand.prepared_placement_requests)
    )
    if not has_special:
        return demand, SandboxDemand()
    shared_reqs = tuple(
        req
        for req in demand.placement_requests
        if req.gpu is None and req.resource_class != "dedicated"
    )
    dedicated_reqs = tuple(
        req
        for req in demand.placement_requests
        if req.gpu is None and req.resource_class == "dedicated"
    )
    shared_prepared = tuple(
        req
        for req in demand.prepared_placement_requests
        if req.gpu is None and req.resource_class != "dedicated"
    )
    dedicated_prepared = tuple(
        req
        for req in demand.prepared_placement_requests
        if req.gpu is None and req.resource_class == "dedicated"
    )

    def _sum_resources(reqs: tuple[Any, ...]) -> ResourceQuantity:
        total = ResourceQuantity()
        for req in reqs:
            total = total + req.resources.scaled(
                cpu=req.count, memory=req.count, disk=req.count
            )
        return total

    shared_demand = SandboxDemand(
        pending_resources=_sum_resources(shared_reqs),
        suppressed_pending_resources=demand.suppressed_pending_resources,
        pending_count=sum(req.count for req in shared_reqs),
        suppressed_pending_count=demand.suppressed_pending_count,
        oldest_pending_seconds=demand.oldest_pending_seconds if (shared_reqs or shared_prepared) else 0,
        oldest_capacity_pending_seconds=demand.oldest_capacity_pending_seconds if shared_reqs else 0,
        placement_requests=shared_reqs,
        prepared_placement_requests=shared_prepared,
    )
    dedicated_demand = SandboxDemand(
        pending_resources=_sum_resources(dedicated_reqs),
        pending_count=sum(req.count for req in dedicated_reqs),
        oldest_pending_seconds=demand.oldest_pending_seconds if (dedicated_reqs or dedicated_prepared) else 0,
        oldest_capacity_pending_seconds=demand.oldest_capacity_pending_seconds if dedicated_reqs else 0,
        placement_requests=dedicated_reqs,
        prepared_placement_requests=dedicated_prepared,
    )
    return shared_demand, dedicated_demand


def dedicated_scale_policy(
    config: DeploymentConfig,
    base_policy: ScalePolicy,
    *,
    has_dedicated_nodes: bool = False,
) -> ScalePolicy | None:
    dedicated = config.dedicated_sandbox
    if dedicated is not None and dedicated.enabled:
        return replace(
            base_policy,
            min_nodes=dedicated.min_nodes,
            max_nodes=dedicated.max_nodes,
            warm_resources=ResourceQuantity(),
            scale_down_idle_seconds=dedicated.scale_down_idle_seconds,
            default_node_resources=dedicated.resources,
            target_cpu_utilization=1.0,
            target_memory_utilization=1.0,
            live_pressure_enabled=False,
            create_pressure_enabled=False,
        )
    if has_dedicated_nodes:
        return replace(
            base_policy,
            min_nodes=0,
            max_nodes=0,
            warm_resources=ResourceQuantity(),
            live_pressure_enabled=False,
            create_pressure_enabled=False,
        )
    return None


@dataclass(frozen=True)
class _StopPartitions:
    requested_stop_job_ids: tuple[str, ...]
    sandbox_stop_job_ids: tuple[str, ...]
    builder_stop_job_ids: tuple[str, ...]
    stop_job_ids: tuple[str, ...]
    blocked_stop_job_ids: tuple[str, ...]
    blocked_storage_native_detach_stop_job_ids: tuple[str, ...]
    unreachable_stop_job_ids: tuple[str, ...]


def _validate_execution_preconditions(
    *,
    execution_requested: bool,
    provider_mutations_allowed: bool,
    provider_state: AutoscalerStateStore | None,
) -> None:
    if execution_requested and not provider_mutations_allowed and provider_state is None:
        raise AutoscalerStateError(
            "provider mutations require the local autoscaler controller lock"
        )
    if execution_requested and provider_mutations_allowed and provider_state is None:
        raise AutoscalerStateError(
            "provider mutations require the autoscaler operation journal"
        )


def _load_live_scale_signals(
    metrics_store: MetricsStore | None,
    effective_policy: ScalePolicy,
) -> LiveScaleSignals | None:
    if metrics_store is None:
        return None
    pressure_events = metrics_store.load_events(
        max_events=10_000,
        kinds=("node_heartbeat", "sandbox_create_busy"),
        since_seconds=max(
            effective_policy.live_pressure_window_seconds,
            effective_policy.create_pressure_window_seconds,
        ),
    )
    lifecycle_events = metrics_store.load_events(
        max_events=20_000,
        kinds=("vm_submitted", "node_first_heartbeat", "sandbox_scheduled"),
        since_seconds=effective_policy.provisioning_latency_lookback_seconds,
    )
    return build_live_scale_signals(
        sorted(
            [*pressure_events, *lifecycle_events],
            key=lambda event: event.timestamp,
        ),
        effective_policy,
    )


def _evaluate_with_counterfactual_drains(
    *,
    jobs: list[ProviderInstance],
    nodes: list[SandboxNode],
    sandbox_nodes: list[SandboxNode],
    dedicated_sandbox_nodes: list[SandboxNode],
    builder_nodes: list[SandboxNode],
    sandbox_demand: SandboxDemand,
    dedicated_demand: SandboxDemand,
    builder_pending: int,
    builder_prepared: int,
    effective_policy: ScalePolicy,
    dedicated_policy: ScalePolicy | None,
    max_builder_nodes: int,
    live_scale_signals: LiveScaleSignals | None,
    drain_workflow_enabled: bool,
    provider_state: AutoscalerStateStore | None,
    operation_deployment_id: str,
) -> _ScaleEvaluation:
    decision = evaluate_scale(
        sandbox_nodes,
        sandbox_demand,
        effective_policy,
        live_signals=live_scale_signals,
    )
    dedicated_decision = (
        evaluate_scale(
            dedicated_sandbox_nodes,
            dedicated_demand,
            dedicated_policy,
            live_signals=None,
        )
        if dedicated_policy is not None
        else None
    )
    builder_decision = evaluate_builder_scale(
        builder_nodes,
        pending_builds=builder_pending,
        prepared_builders=builder_prepared,
        policy=effective_policy,
        max_builder_nodes=max_builder_nodes,
    )
    pending_drain_intents: list[DrainIntent] = []
    irreversible_stop_job_ids: set[str] = set()
    if not drain_workflow_enabled or provider_state is None:
        return _ScaleEvaluation(
            decision=decision,
            builder_decision=builder_decision,
            dedicated_decision=dedicated_decision,
            pending_drain_intents=pending_drain_intents,
            irreversible_stop_job_ids=irreversible_stop_job_ids,
        )

    pending_drain_intents = provider_state.pending_drain_intents(
        deployment_id=operation_deployment_id
    )
    final_job_ids = {job.id for job in jobs if job.id and job.is_final}
    for intent in pending_drain_intents:
        if intent.job_id in final_job_ids:
            provider_state.retire_drain_intent(
                deployment_id=intent.deployment_id, job_id=intent.job_id
            )
    pending_drain_intents = provider_state.pending_drain_intents(
        deployment_id=operation_deployment_id
    )
    for operation in provider_state.list_operations(kind="stop"):
        provider_call_started = operation.state in {"uncertain", "accepted"} or (
            operation.state == "prepared"
            and (
                operation.response.get("providerCallStarted") is True
                or operation.updated_at > operation.created_at
                or bool(operation.last_error)
            )
        )
        if provider_call_started:
            irreversible_stop_job_ids.update(operation.target_job_ids)

    nodes_by_job_id = {node.job_id: node for node in nodes}
    reopen_job_ids = {
        intent.job_id
        for intent in pending_drain_intents
        if intent.state == "active"
        and intent.job_id not in irreversible_stop_job_ids
        and (node := nodes_by_job_id.get(intent.job_id)) is not None
        and node.heartbeat is not None
        and node.heartbeat_fresh
    }
    if reopen_job_ids:
        decision = evaluate_scale(
            nodes_with_drain_admission_reopened(sandbox_nodes, reopen_job_ids),
            sandbox_demand,
            effective_policy,
            live_signals=live_scale_signals,
        )
        if dedicated_policy is not None:
            dedicated_decision = evaluate_scale(
                nodes_with_drain_admission_reopened(
                    dedicated_sandbox_nodes, reopen_job_ids
                ),
                dedicated_demand,
                dedicated_policy,
                live_signals=None,
            )
        builder_decision = evaluate_builder_scale(
            nodes_with_drain_admission_reopened(builder_nodes, reopen_job_ids),
            pending_builds=builder_pending,
            prepared_builders=builder_prepared,
            policy=effective_policy,
            max_builder_nodes=max_builder_nodes,
        )
    return _ScaleEvaluation(
        decision=decision,
        builder_decision=builder_decision,
        dedicated_decision=dedicated_decision,
        pending_drain_intents=pending_drain_intents,
        irreversible_stop_job_ids=irreversible_stop_job_ids,
    )


def _partition_stop_targets(
    *,
    sandbox_nodes: list[SandboxNode],
    builder_nodes: list[SandboxNode],
    decision: ScaleDecision,
    builder_decision: ScaleDecision,
    dedicated_decision: ScaleDecision | None,
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    deployment_id: str,
    effective_policy: ScalePolicy,
    observation: ProviderObservation,
    drain_workflow_enabled: bool,
    pending_drain_intents: list[DrainIntent],
) -> _StopPartitions:
    requested_sandbox = tuple(
        dict.fromkeys(
            [
                *decision.stops,
                *(dedicated_decision.stops if dedicated_decision is not None else ()),
            ]
        )
    )
    requested_builder = builder_decision.stops
    detachable, blocked_detach = partition_storage_native_detachable_stop_job_ids(
        sandbox_nodes, requested_sandbox, route_reservations
    )
    sandbox_stops, blocked_sandbox = partition_safe_stop_job_ids(
        sandbox_nodes,
        detachable,
        deployment_id=deployment_id,
        ownership_label=NODE_LABEL,
    )
    builder_stops, blocked_builder = partition_safe_stop_job_ids(
        builder_nodes,
        requested_builder,
        deployment_id=deployment_id,
        ownership_label=BUILDER_LABEL,
    )
    requested_stops = tuple(dict.fromkeys([*requested_sandbox, *requested_builder]))
    stop_job_ids = tuple(dict.fromkeys([*sandbox_stops, *builder_stops]))
    blocked_stops = tuple(
        dict.fromkeys([*blocked_sandbox, *blocked_detach, *blocked_builder])
    )
    if drain_workflow_enabled:
        canceling_job_ids = {
            intent.job_id
            for intent in pending_drain_intents
            if intent.state == "canceling"
        }
        if canceling_job_ids:
            blocked_canceling = tuple(
                job_id for job_id in stop_job_ids if job_id in canceling_job_ids
            )
            sandbox_stops = tuple(
                job_id for job_id in sandbox_stops if job_id not in canceling_job_ids
            )
            builder_stops = tuple(
                job_id for job_id in builder_stops if job_id not in canceling_job_ids
            )
            stop_job_ids = (*sandbox_stops, *builder_stops)
            blocked_stops = (*blocked_stops, *blocked_canceling)

    stop_nodes_by_job_id = {
        node.job_id: node for node in (*sandbox_nodes, *builder_nodes)
    }
    unreachable_stops = tuple(
        job_id
        for job_id in stop_job_ids
        if (node := stop_nodes_by_job_id.get(job_id)) is not None
        and unreachable_node_stop_ready(node, effective_policy)
        and (
            node.heartbeat is None
            or job_id in observation.unreachable_probe_failed_job_ids
        )
    )
    return _StopPartitions(
        requested_stop_job_ids=requested_stops,
        sandbox_stop_job_ids=sandbox_stops,
        builder_stop_job_ids=builder_stops,
        stop_job_ids=stop_job_ids,
        blocked_stop_job_ids=blocked_stops,
        blocked_storage_native_detach_stop_job_ids=blocked_detach,
        unreachable_stop_job_ids=unreachable_stops,
    )


def _run_maintenance_actions(
    *,
    config: DeploymentConfig,
    sandbox_nodes: list[SandboxNode],
    sandbox_routes: tuple[SandboxRoute, ...],
    quarantined_job_ids: set[str],
    provider_state: AutoscalerStateStore,
    operation_deployment_id: str,
    detach_gateway_url: str,
    gateway_control_bearer_token: str,
    node_control_bearer_token: str,
    routing_store: RoutingStore | None,
    assert_provider_fence: Callable[[], None],
    ports: AutoscalerPorts,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if ports.replay_pending_deletes is not None:
        pending_delete_results = ports.replay_pending_deletes(
            [route for route in sandbox_routes if route.delete_operation_id],
            skip_job_ids=quarantined_job_ids,
            provider_state=provider_state,
            deployment_id=operation_deployment_id,
            budget=config.autoscaler_max_pending_delete_retries_per_cycle,
            gateway_url=detach_gateway_url,
            bearer_token=gateway_control_bearer_token,
        )
    else:
        pending_delete_results = replay_pending_deletes(
            [route for route in sandbox_routes if route.delete_operation_id],
            skip_job_ids=quarantined_job_ids,
            provider_state=provider_state,
            deployment_id=operation_deployment_id,
            budget=config.autoscaler_max_pending_delete_retries_per_cycle,
            gateway_url=detach_gateway_url,
            bearer_token=gateway_control_bearer_token,
            delete_gateway_sandbox=ports.delete_gateway_sandbox,
            timeout_seconds=ports.pending_delete_timeout_seconds,
        )
    stuck_start_results: list[dict[str, Any]] = []
    stuck_budget = config.autoscaler_max_stuck_start_deletes_per_cycle
    unrouted_budget = config.autoscaler_max_unrouted_sandbox_deletes_per_cycle
    if (stuck_budget > 0 or unrouted_budget > 0) and routing_store is not None:
        candidates = stuck_start_candidates(
            [node for node in sandbox_nodes if node.job_id not in quarantined_job_ids],
            sandbox_routes,
            unrouted=unrouted_budget > 0,
        )
        first_seen = provider_state.track_stuck_starts(
            deployment_id=operation_deployment_id,
            keys=[item.key for item in candidates],
        )
        now = utc_now()
        due = stuck_starts_due(
            [item for item in candidates if item.state in PRE_OWNED_STATES],
            first_seen,
            now,
            budget=stuck_budget,
        )
        due += stuck_starts_due(
            [item for item in candidates if item.state not in PRE_OWNED_STATES],
            first_seen,
            now,
            budget=unrouted_budget,
        )
        due = [
            item
            for item in due
            if unowned(
                item.state,
                item.generation,
                routing_store.get_sandbox_readonly(item.sandbox_id),
            )
        ]
        assert_provider_fence()
        if ports.delete_stuck_starts is not None:
            stuck_start_results = ports.delete_stuck_starts(
                due, bearer_token=node_control_bearer_token
            )
        else:
            stuck_start_results = delete_stuck_starts(
                due,
                bearer_token=node_control_bearer_token,
                delete_node_sandbox=ports.delete_node_sandbox,
                timeout_seconds=ports.pending_delete_timeout_seconds,
            )
    return pending_delete_results, stuck_start_results


def _plan_bootstrap_intents(
    *,
    config: DeploymentConfig,
    args: argparse.Namespace,
    provider: ComputeProvider,
    sandbox_nodes: list[SandboxNode],
    builder_nodes: list[SandboxNode],
    control_state: ControlStateStore,
    bootstrap_coordinator: Any,
    execution_authorized: bool,
    excluded_job_ids: set[str],
    ports: AutoscalerPorts,
) -> tuple[dict[str, VmBootstrapRecord], list[dict[str, Any]], list[VmBootstrapIntent]]:
    active_bootstrap_job_ids = {
        node.job_id
        for node in (*sandbox_nodes, *builder_nodes)
        if not node.job.is_final
    }
    bootstrap_records = prune_bootstrap_records(
        control_state.load_bootstrap_records(), active_bootstrap_job_ids
    )
    completed_bootstrap_results: list[dict[str, Any]] = []
    if bootstrap_coordinator is not None and execution_authorized:
        bootstrap_records, completed_bootstrap_results = (
            bootstrap_coordinator.collect_completed(
                bootstrap_records,
                control_state,
                active_job_ids=active_bootstrap_job_ids,
            )
        )

    def refresh_access_for_instance(
        instance: ProviderInstance,
    ) -> InstanceBootstrapAccess:
        try:
            refreshed = provider.retrieve_instance(instance.id, include_updates=True)
        except ProviderError as exc:
            current = provider.bootstrap_access(instance)
            return replace(
                current,
                runnable=False,
                reason=f"Provider access refresh failed: {exc}",
            )
        return provider.bootstrap_access(refreshed)

    bootstrap_nodes = [*sandbox_nodes, *builder_nodes]
    max_bootstraps = config.autoscaler_max_init_per_cycle
    if bootstrap_coordinator is not None:
        in_flight_job_ids = bootstrap_coordinator.in_flight_job_ids
        bootstrap_nodes = [
            node for node in bootstrap_nodes if node.job_id not in in_flight_job_ids
        ]
        max_bootstraps = min(max_bootstraps, bootstrap_coordinator.available_slots)

    bootstrap_intents = build_vm_bootstrap_intents(
        bootstrap_nodes,
        bootstrap_records,
        retry_seconds=config.autoscaler_init_retry_seconds,
        max_per_cycle=max_bootstraps,
        options_for_node=lambda node, role: ports.vm_init_options_for_node(
            node, role, args, config
        ),
        access_for_instance=provider.bootstrap_access,
        refresh_access_for_instance=(
            refresh_access_for_instance
            if args.execute and not getattr(args, "jobs_file", None)
            else None
        ),
        max_access_refreshes=max_bootstraps,
        excluded_job_ids=excluded_job_ids,
    )
    refreshed_access = False
    for intent in bootstrap_intents:
        if intent.access_refreshed_at is not None:
            refreshed_access = True
            bootstrap_records = mark_bootstrap_access_refresh(bootstrap_records, intent)
    if refreshed_access:
        control_state.save_bootstrap_records(bootstrap_records)
    bootstrap_intents = [
        ports.apply_bootstrap_requirements(intent) for intent in bootstrap_intents
    ]
    return bootstrap_records, completed_bootstrap_results, bootstrap_intents


def _apply_planned_provider_operations(
    *,
    provider_state: AutoscalerStateStore,
    provider: ComputeProvider,
    execute: bool,
    journaled_create_operations: list[ProviderOperation],
    journaled_stop_operations: list[ProviderOperation],
    provider_operation_results: list[ProviderOperationOutcome],
    telemetry: Telemetry,
) -> list[str] | None:
    has_prepared_stop = any(
        operation.kind == "stop"
        for operation in provider_state.list_operations(states={"prepared"})
    )
    if not (
        journaled_create_operations or journaled_stop_operations or has_prepared_stop
    ):
        return None
    planned_allowed_kinds = {"create", "stop"} if execute else set()
    planned_results = apply_prepared_provider_operations(
        provider_state,
        provider,
        source="planned",
        allowed_kinds=planned_allowed_kinds,
        allowed_stop_operation_ids={
            operation.operation_id for operation in journaled_stop_operations
        },
        telemetry=telemetry,
    )
    provider_operation_results.extend(planned_results)
    for operation in journaled_stop_operations:
        current = provider_state.get_operation(operation.operation_id)
        if (
            current is not None
            and current.state == "accepted"
            and not any(
                item.operation_id == current.operation_id
                for item in provider_operation_results
            )
        ):
            provider_operation_results.append(
                ProviderOperationOutcome.from_operation(current, source="journal")
            )
    return [
        job_id
        for item in planned_results
        if item.kind == "create" and item.state == "accepted"
        for job_id in item.job_ids
    ]


def run_reconcile_cycle(
    config: DeploymentConfig,
    args: argparse.Namespace,
    *,
    ports: AutoscalerPorts,
    provider: ComputeProvider | None = None,
    demand: SandboxDemand,
    pending_image_builds: int | None = None,
    prepared_builder_count: int | None = None,
    metrics_store: MetricsStore | None = None,
    provider_state: AutoscalerStateStore | None = None,
    provider_mutations_allowed: bool = False,
    route_reservations: dict[str, tuple[SandboxRoute, ...]] | None = None,
    sandbox_routes: tuple[SandboxRoute, ...] = (),
    program_requests: tuple[ProgramRequestState, ...] = (),
    pending_wake_sandbox_ids: set[str] | None = None,
    bootstrap_coordinator: Any = None,
    provider_fence: Callable[[], None] | None = None,
    telemetry: Telemetry | None = None,
    routing_store: RoutingStore | None = None,
) -> dict[str, Any]:
    execution_requested = bool(args.execute)
    _validate_execution_preconditions(
        execution_requested=execution_requested,
        provider_mutations_allowed=provider_mutations_allowed,
        provider_state=provider_state,
    )
    execution_authorized = bool(provider_mutations_allowed)
    routes_by_job = route_reservations or {}

    def assert_provider_fence() -> None:
        if not provider_mutations_allowed:
            raise AutoscalerStateError("autoscaler controller lock is not held")
        if provider_fence is not None:
            provider_fence()

    # 1. Observe provider inventory, heartbeats, continuity, and live pressure.
    provider = provider or ports.compute_provider_from_args(args, config)
    telemetry = telemetry or _DISABLED_AUTOSCALER_TELEMETRY
    jobs = ports.load_instances(config, provider, args, telemetry=telemetry)
    operation_deployment_id = config.deployment_id or provider.scope_id
    (
        provider_operation_results,
        create_visibility_guards,
        blocked_create_roles,
    ) = reconcile_provider_operation_inventory(
        provider_state=provider_state,
        provider=provider,
        jobs=jobs,
        execution_authorized=execution_authorized,
        execute=execution_requested,
        telemetry=telemetry,
    )
    control_state_file = config.routing_file()
    control_state = ControlStateStore(routing_store if routing_store is not None else control_state_file)
    effective_policy = config.policy
    node_control_bearer_token = ports.read_required_token_file(
        config.node_control_token_file(), "node control bearer token"
    )
    observation = observe_provider_nodes(
        jobs=jobs,
        provider=provider,
        provider_state=provider_state,
        control_state=control_state,
        policy=effective_policy,
        deployment_id=config.deployment_id,
        route_reservations=routes_by_job,
        execution_authorized=execution_authorized,
        retrieve_history=not bool(getattr(args, "jobs_file", None)),
        node_control_bearer_token=node_control_bearer_token,
        routing_store=routing_store,
        probe_nodes_fn=ports.probe_nodes,
        quarantine_fn=ports.quarantine_unverified_guests,
    )
    jobs = observation.jobs
    nodes = observation.nodes
    sandbox_nodes = observation.sandbox_nodes
    builder_nodes = observation.builder_nodes
    quarantined_job_ids = {node.job_id for node in nodes if node.job.is_unavailable}

    # 2. Forecast demand and run pure scale decisions (with counterfactual drains).
    builder_pending = max(
        0,
        int(
            pending_image_builds
            if pending_image_builds is not None
            else getattr(args, "pending_image_builds", 0) or 0
        ),
    )
    builder_prepared = max(
        0, int(prepared_builder_count if prepared_builder_count is not None else 0)
    )
    active_image_builds = sum(
        max(0, node.heartbeat.active_image_builds)
        for node in builder_nodes
        if node.heartbeat is not None and node.heartbeat_fresh
    )
    build_warm_resources = build_activity_sandbox_warm_resources(
        active_image_builds=active_image_builds,
        pending_image_builds=builder_pending,
        prepared_builder_count=builder_prepared,
        policy=effective_policy,
    )
    shared_demand, dedicated_demand = partition_sandbox_demand(demand)
    shared_sandbox_nodes = [
        node for node in sandbox_nodes if node.job.labels.get(DEDICATED_LABEL) != "true"
    ]
    dedicated_sandbox_nodes = [
        node for node in sandbox_nodes if node.job.labels.get(DEDICATED_LABEL) == "true"
    ]
    dedicated_policy = dedicated_scale_policy(
        config,
        effective_policy,
        has_dedicated_nodes=bool(dedicated_sandbox_nodes),
    )
    shared_demand = demand_forecast_from_usage(
        config,
        shared_demand,
        [
            node.heartbeat
            for node in shared_sandbox_nodes
            if node.heartbeat is not None and node.heartbeat_fresh
        ],
        routes_by_job,
    )
    sandbox_demand = demand_with_build_warm_resources(shared_demand, build_warm_resources)
    live_scale_signals = _load_live_scale_signals(metrics_store, effective_policy)
    drain_workflow_enabled = bool(
        execution_requested and execution_authorized and provider_state is not None
    )
    evaluation = _evaluate_with_counterfactual_drains(
        jobs=jobs,
        nodes=nodes,
        sandbox_nodes=shared_sandbox_nodes,
        dedicated_sandbox_nodes=dedicated_sandbox_nodes,
        builder_nodes=builder_nodes,
        sandbox_demand=sandbox_demand,
        dedicated_demand=dedicated_demand,
        builder_pending=builder_pending,
        builder_prepared=builder_prepared,
        effective_policy=effective_policy,
        dedicated_policy=dedicated_policy,
        max_builder_nodes=config.builder.max_nodes,
        live_scale_signals=live_scale_signals,
        drain_workflow_enabled=drain_workflow_enabled,
        provider_state=provider_state,
        operation_deployment_id=operation_deployment_id,
    )
    decision = evaluation.decision
    dedicated_decision = evaluation.dedicated_decision
    builder_decision = evaluation.builder_decision

    shared_create_intents = (
        []
        if "sandbox" in blocked_create_roles
        else build_create_intents(
            config, decision, role="sandbox", seed_prefix=args.seed_prefix
        )
    )
    dedicated_create_intents = (
        []
        if (
            dedicated_decision is None
            or dedicated_decision.creates <= 0
            or "sandbox" in blocked_create_roles
            or config.dedicated_sandbox is None
            or not config.dedicated_sandbox.enabled
        )
        else build_create_intents(
            config,
            dedicated_decision,
            role="sandbox",
            seed_prefix=args.seed_prefix,
            dedicated=True,
        )
    )
    sandbox_create_intents = [*shared_create_intents, *dedicated_create_intents]
    builder_create_intents = (
        []
        if "builder" in blocked_create_roles
        else build_create_intents(
            config, builder_decision, role="builder", seed_prefix=args.seed_prefix
        )
    )
    create_intents = [*sandbox_create_intents, *builder_create_intents]
    stops = _partition_stop_targets(
        sandbox_nodes=sandbox_nodes,
        builder_nodes=builder_nodes,
        decision=decision,
        builder_decision=builder_decision,
        dedicated_decision=dedicated_decision,
        route_reservations=routes_by_job,
        deployment_id=config.deployment_id,
        effective_policy=effective_policy,
        observation=observation,
        drain_workflow_enabled=drain_workflow_enabled,
        pending_drain_intents=evaluation.pending_drain_intents,
    )

    # 3. Execute maintenance (pending deletes, stuck starts, cold offload) and drains.
    detach_gateway_url = f"http://127.0.0.1:{config.gateway_port}"
    gateway_control_bearer_token = ports.read_required_token_file(
        config.gateway_token_file(), "gateway control bearer token"
    )
    pending_delete_results: list[dict[str, Any]] = []
    stuck_start_results: list[dict[str, Any]] = []
    if execution_requested and execution_authorized:
        assert provider_state is not None
        pending_delete_results, stuck_start_results = _run_maintenance_actions(
            config=config,
            sandbox_nodes=sandbox_nodes,
            sandbox_routes=sandbox_routes,
            quarantined_job_ids=quarantined_job_ids,
            provider_state=provider_state,
            operation_deployment_id=operation_deployment_id,
            detach_gateway_url=detach_gateway_url,
            gateway_control_bearer_token=gateway_control_bearer_token,
            node_control_bearer_token=node_control_bearer_token,
            routing_store=routing_store,
            assert_provider_fence=assert_provider_fence,
            ports=ports,
        )

    remaining_detach_budget = max(
        0, config.autoscaler_max_storage_native_detaches_per_cycle
    )
    cold_offload_plan = plan_cold_offload(
        sandbox_nodes,
        sandbox_routes,
        program_requests,
        pending_wake_sandbox_ids=pending_wake_sandbox_ids or (),
        excluded_job_ids=(*stops.stop_job_ids, *quarantined_job_ids),
        limit=remaining_detach_budget,
        pending_disk_mb=(
            max((item.resources.disk_mb for item in demand.placement_requests), default=0)
            or math.ceil(demand.pending_resources.disk_mb / max(1, demand.pending_count))
        )
        if demand.pending_count
        else 0,
    )
    storage_native_detach_results: list[dict[str, Any]] = []
    if execution_requested and execution_authorized:
        storage_native_detach_results = execute_cold_offload(
            cold_offload_plan,
            gateway_url=detach_gateway_url,
            bearer_token=gateway_control_bearer_token,
            assert_provider_fence=assert_provider_fence,
            post_gateway_detach=ports.post_gateway_detach,
        )
        remaining_detach_budget -= len(storage_native_detach_results)

    drain_outcome = DrainReconcileOutcome(
        pending_drain_intents=evaluation.pending_drain_intents,
        active_drain_intents=[],
        drain_results=[],
        drain_ready_stop_job_ids=[],
        canceled_drain_job_ids=[],
        detach_results=[],
    )
    if drain_workflow_enabled:
        assert provider_state is not None
        drain_outcome = reconcile_drain_intents(
            provider_state=provider_state,
            operation_deployment_id=operation_deployment_id,
            nodes=nodes,
            stop_job_ids=stops.stop_job_ids,
            sandbox_stop_job_ids=stops.sandbox_stop_job_ids,
            unreachable_stop_job_id_set=set(stops.unreachable_stop_job_ids),
            irreversible_stop_job_ids=evaluation.irreversible_stop_job_ids,
            quarantined_job_ids=quarantined_job_ids,
            route_reservations=routes_by_job,
            remaining_detach_budget=remaining_detach_budget,
            detach_gateway_url=detach_gateway_url,
            node_control_bearer_token=node_control_bearer_token,
            gateway_control_bearer_token=gateway_control_bearer_token,
            post_node_drain=ports.post_node_drain,
            post_gateway_detach=ports.post_gateway_detach,
        )
        storage_native_detach_results.extend(drain_outcome.detach_results)

    active_drain_job_ids = {intent.job_id for intent in drain_outcome.active_drain_intents}
    canceling_drain_job_ids = {
        intent.job_id
        for intent in drain_outcome.pending_drain_intents
        if intent.state == "canceling"
    }
    pending_drain_job_ids = active_drain_job_ids | canceling_drain_job_ids
    soft_drain_fn = ports.apply_soft_drain
    if soft_drain_fn is not None:
        soft_drain_result, soft_drain_move_results = soft_drain_fn(
            decision,
            sandbox_nodes,
            control_state=control_state,
            policy=effective_policy,
            route_reservations=routes_by_job,
            blocked_job_ids=(
                pending_drain_job_ids | set(stops.stop_job_ids) | quarantined_job_ids
            ),
            pending_wake_sandbox_ids=pending_wake_sandbox_ids or set(),
            gateway_url=detach_gateway_url,
            bearer_token=gateway_control_bearer_token,
            execute=bool(execution_requested and execution_authorized),
            assert_provider_fence=assert_provider_fence,
        )
    else:
        soft_drain_result, soft_drain_move_results = apply_soft_drain(
            decision,
            sandbox_nodes,
            control_state=control_state,
            policy=effective_policy,
            route_reservations=routes_by_job,
            blocked_job_ids=(
                pending_drain_job_ids | set(stops.stop_job_ids) | quarantined_job_ids
            ),
            pending_wake_sandbox_ids=pending_wake_sandbox_ids or set(),
            gateway_url=detach_gateway_url,
            bearer_token=gateway_control_bearer_token,
            execute=bool(execution_requested and execution_authorized),
            assert_provider_fence=assert_provider_fence,
            post_migration=ports.post_gateway_migration,
        )

    # 4. Plan bootstraps and journal + apply provider mutations.
    bootstrap_records, completed_bootstrap_results, bootstrap_intents = (
        _plan_bootstrap_intents(
            config=config,
            args=args,
            provider=provider,
            sandbox_nodes=sandbox_nodes,
            builder_nodes=builder_nodes,
            control_state=control_state,
            bootstrap_coordinator=bootstrap_coordinator,
            execution_authorized=execution_authorized,
            excluded_job_ids=set(stops.stop_job_ids) | pending_drain_job_ids,
            ports=ports,
        )
    )

    journaled_create_operations: list[ProviderOperation] = []
    journaled_stop_operations: list[ProviderOperation] = []
    if execution_authorized and execution_requested and provider_state is not None:
        (
            journaled_create_operations,
            sandbox_create_intents,
            builder_create_intents,
        ) = journal_create_operations(
            provider_state=provider_state,
            provider=provider,
            operation_deployment_id=operation_deployment_id,
            sandbox_create_intents=sandbox_create_intents,
            builder_create_intents=builder_create_intents,
        )
        create_intents = [*sandbox_create_intents, *builder_create_intents]
        journaled_stop_operations = journal_stop_operations(
            provider_state=provider_state,
            operation_deployment_id=operation_deployment_id,
            drain_ready_stop_job_ids=drain_outcome.drain_ready_stop_job_ids,
            unreachable_stop_job_ids=stops.unreachable_stop_job_ids,
            sandbox_stop_job_ids=stops.sandbox_stop_job_ids,
            active_drain_intents=drain_outcome.active_drain_intents,
            stop_nodes_by_job_id={
                node.job_id: node for node in (*sandbox_nodes, *builder_nodes)
            },
            route_reservations=routes_by_job,
        )

    result: dict[str, Any] = {
        "provider": {"kind": provider.kind, "scopeId": provider.scope_id},
        "controlStateFile": str(control_state_file),
        "nodes": [ports.node_to_dict(node) for node in nodes],
        "decision": ports.scale_decision_to_dict(decision),
        "effectivePolicy": ports.dashboard_scale_policy_to_dict(effective_policy),
        "builderDecision": ports.scale_decision_to_dict(builder_decision),
        "pendingImageBuilds": builder_pending,
        "activeImageBuilds": active_image_builds,
        "preparedBuilderCount": builder_prepared,
        "unexpectedly_suspended_job_ids": sorted(
            node.job_id for node in (*sandbox_nodes, *builder_nodes) if node.job.is_lost
        ),
        "quarantined_job_ids": sorted(quarantined_job_ids),
        "unreachableNodeProbes": observation.unreachable_probe_results,
        "buildWarmSandboxResources": build_warm_resources.to_dict(),
        "createIntents": [intent.to_dict() for intent in create_intents],
        "requestedStopJobIds": list(stops.requested_stop_job_ids),
        "stopJobIds": list(stops.stop_job_ids),
        "blockedStopJobIds": list(stops.blocked_stop_job_ids),
        "blocked_storage_native_detach_stop_job_ids": list(
            stops.blocked_storage_native_detach_stop_job_ids
        ),
        "drainingJobIds": sorted(active_drain_job_ids),
        "cancelingDrainJobIds": sorted(canceling_drain_job_ids),
        "canceledDrainJobIds": list(drain_outcome.canceled_drain_job_ids),
        "drainReadyStopJobIds": list(drain_outcome.drain_ready_stop_job_ids),
        "unreachableReadyStopJobIds": list(stops.unreachable_stop_job_ids),
        "drainIntents": [
            drain_intent_to_dict(intent)
            for intent in drain_outcome.pending_drain_intents
        ],
        "drainResults": drain_outcome.drain_results,
        "pending_delete_results": pending_delete_results,
        "stuck_start_results": stuck_start_results,
        "storage_native_migration_results": [],
        "storage_native_detach_results": storage_native_detach_results,
        "softDrain": soft_drain_result,
        "softDrainMoveResults": soft_drain_move_results,
        "coldOffloadPlan": [candidate.to_dict() for candidate in cold_offload_plan],
        "prunedFinalHeartbeats": list(observation.final_heartbeat_job_ids),
        "prunedOrphanedStaleHeartbeats": list(
            observation.orphaned_stale_heartbeat_job_ids
        ),
        "removedStoppedHeartbeats": [],
        "bootstrapIntents": [
            ports.vm_bootstrap_intent_to_dict(intent) for intent in bootstrap_intents
        ],
        "bootstrapResults": list(completed_bootstrap_results),
        "execute": bool(execution_requested and execution_authorized),
        "controllerLockHeld": provider_mutations_allowed,
        "blockedCreateRoles": sorted(blocked_create_roles),
        "createVisibilityGuards": create_visibility_guards,
        "providerOperationResults": [],
        "sandboxCapacityOperationSucceeded": False,
        "builderCapacityOperationSucceeded": False,
        "definitelyTerminatedJobIds": [],
        "rawNodes": nodes,
        "rawRetiredRoutes": observation.retired_routes,
        "rawSandboxNodes": sandbox_nodes,
        "rawBuilderNodes": builder_nodes,
        "rawDecision": decision,
        "rawBuilderDecision": builder_decision,
        **(
            {
                "dedicatedDecision": ports.scale_decision_to_dict(dedicated_decision),
                "rawDedicatedDecision": dedicated_decision,
            }
            if dedicated_decision is not None
            else {}
        ),
        "rawCreateIntents": create_intents,
        "rawBootstrapIntents": bootstrap_intents,
    }

    if execution_authorized and provider_state is not None:
        created_job_ids = _apply_planned_provider_operations(
            provider_state=provider_state,
            provider=provider,
            execute=execution_requested,
            journaled_create_operations=journaled_create_operations,
            journaled_stop_operations=journaled_stop_operations,
            provider_operation_results=provider_operation_results,
            telemetry=telemetry,
        )
        if created_job_ids is not None:
            result["createdJobIds"] = created_job_ids

    definitely_terminated = sorted(
        {
            job_id
            for item in provider_operation_results
            if item.kind == "stop" and item.state in {"accepted", "recovered"}
            for job_id in item.job_ids
        }
    )
    result["definitelyTerminatedJobIds"] = definitely_terminated
    if definitely_terminated:
        result["removedStoppedHeartbeats"] = sorted(
            control_state.remove_heartbeats(definitely_terminated)
        )
    result["sandboxCapacityOperationSucceeded"] = sandbox_capacity_operation_succeeded(
        provider_operation_results,
        decision.resource_deficit,
        effective_policy.default_node_resources,
    )
    desired_builders = min(
        requested_builder_nodes(
            builder_nodes,
            pending_builds=builder_pending,
            prepared_builders=builder_prepared,
        ),
        config.builder.max_nodes,
    )
    result["builderCapacityOperationSucceeded"] = builder_capacity_operation_succeeded(
        provider_operation_results,
        existing_builders=builder_decision.total_nodes,
        desired_builders=desired_builders,
    )

    if execution_requested and execution_authorized:
        bootstrap_records, result["bootstrapResults"] = ports.execute_bootstrap_phase(
            coordinator=bootstrap_coordinator,
            intents=bootstrap_intents,
            records=bootstrap_records,
            completed_results=completed_bootstrap_results,
            config=config,
            control_state=control_state,
            assert_provider_fence=assert_provider_fence,
            metrics_store=metrics_store,
            telemetry=telemetry,
        )
    if execution_authorized and provider_state is not None:
        result["compactedProviderOperations"] = (
            provider_state.compact_terminal_history(keep=1000)
        )
    result["providerOperationResults"] = [
        item.to_dict() for item in provider_operation_results
    ]
    return result
