"""Staged autoscaler reconcile cycle: observe -> decide -> execute."""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field, replace
import math
from typing import Any, Callable

from ..autoscaler_state import (
    AutoscalerStateError,
    AutoscalerStateStore,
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
    ScaleDecision,
    ScalePolicy,
    utc_now,
)
from ..pools import partition_pool_demands
from ..policy import evaluate_scale, unreachable_node_stop_ready
from ..providers.base import (
    ComputeProvider,
    InstanceBootstrapAccess,
    InstanceCreateIntent,
    ProviderError,
)
from ..reconcile import (
    build_create_intents,
    evaluate_builder_scale,
    partition_safe_stop_job_ids,
    requested_builder_nodes,
)
from ..routing import PendingSandboxDemand, ProgramRequestState, RoutingState, RoutingStore, SandboxRoute
from ..stuck_starts import (
    PRE_OWNED_STATES,
    stuck_start_candidates,
    stuck_starts_due,
    unowned,
)
from ..telemetry import Telemetry
from .actions import (
    DrainReconcileOutcome,
    StopPlan,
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
from .named_pools import PoolReconcileOutcome, reconcile_named_pools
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


@dataclass(frozen=True)
class _Drains:
    reopen: tuple[str, ...] = ()
    canceling: frozenset[str] = frozenset()


def _observe_drains(
    journal: AutoscalerStateStore, deployment_id: str, fleet: ProviderObservation,
) -> _Drains:
    # Only an active drain with fresh evidence and no possible provider call
    # can be undone. Plan against that view, never change the observed nodes.
    final = {job.id for job in fleet.jobs if job.id and job.is_final}
    healthy = {n.job_id for n in fleet.nodes if n.heartbeat and n.heartbeat_fresh}
    irreversible, canceling, reopen = set(), set(), []
    for op in journal.list_operations(kind="stop"):
        if op.state in {"uncertain", "accepted"} or (
            op.state == "prepared" and (
                op.response.get("providerCallStarted") is True
                or op.updated_at > op.created_at or op.last_error
            )
        ):
            irreversible.update(op.target_job_ids)

    for intent in journal.pending_drain_intents(deployment_id=deployment_id):
        job_id = intent.job_id
        if job_id in final:
            journal.retire_drain_intent(deployment_id=intent.deployment_id, job_id=job_id)
        elif intent.state == "canceling":
            canceling.add(job_id)
        elif intent.state == "active" and job_id in healthy and job_id not in irreversible:
            reopen.append(job_id)
    return _Drains(tuple(reopen), frozenset(canceling))


def _plan_stops(
    config: DeploymentConfig,
    fleet: ProviderObservation,
    routes: dict[str, tuple[SandboxRoute, ...]],
    requested_sandbox: tuple[str, ...],
    requested_builder: tuple[str, ...],
    drains: _Drains,
) -> StopPlan:
    canceling = drains.canceling
    detachable, blocked_detach = partition_storage_native_detachable_stop_job_ids(
        fleet.sandbox_nodes, requested_sandbox, routes,
    )
    sandbox, blocked_sandbox = partition_safe_stop_job_ids(
        fleet.sandbox_nodes, detachable, deployment_id=config.deployment_id, ownership_label=NODE_LABEL,
    )
    builders, blocked_builder = partition_safe_stop_job_ids(
        fleet.builder_nodes, requested_builder, deployment_id=config.deployment_id, ownership_label=BUILDER_LABEL,
    )
    safe = tuple(dict.fromkeys((*sandbox, *builders)))
    allowed = tuple(job for job in safe if job not in canceling)
    blocked_canceling = tuple(job for job in safe if job in canceling)
    blocked = dict.fromkeys((*blocked_sandbox, *blocked_detach, *blocked_builder, *blocked_canceling))
    nodes = {node.job_id: node for node in (*fleet.sandbox_nodes, *fleet.builder_nodes)}
    unreachable = tuple(
        job for job in allowed
        if (node := nodes.get(job)) is not None
        and unreachable_node_stop_ready(node, config.policy)
        and (node.heartbeat is None or job in fleet.unreachable_probe_failed_job_ids)
    )
    return StopPlan(
        requested=tuple(dict.fromkeys((*requested_sandbox, *requested_builder))),
        allowed=allowed, sandbox=tuple(job for job in sandbox if job not in canceling),
        blocked=tuple(blocked), blocked_detach=blocked_detach, unreachable=unreachable,
        cancel=tuple(job for job in drains.reopen if job not in allowed),
    )


@dataclass(frozen=True)
class ScalePlan:
    shared: ScaleDecision
    dedicated: ScaleDecision | None
    builder: ScaleDecision
    named_demands: dict[str, SandboxDemand]
    active_builds: int
    warm_resources: ResourceQuantity
    creates: list[InstanceCreateIntent]
    stops: StopPlan


@dataclass(frozen=True)
class CycleResult:
    fleet: ProviderObservation
    plan: ScalePlan
    named: list[PoolReconcileOutcome]
    created: list[str]
    terminated: list[str]
    sandbox_capacity_added: bool
    builder_capacity_added: bool
    report: dict[str, Any]

    @property
    def create_count(self) -> int:
        return len(self.created) + sum(len(pool.created_ids) for pool in self.named)

    @property
    def stop_count(self) -> int:
        return len(self.plan.stops.allowed) + sum(len(pool.stopped_ids) for pool in self.named)

    def fulfilled_demand(self, snapshot: RoutingState) -> list[PendingSandboxDemand]:
        """Only acknowledge the pending versions assigned to pools that added capacity."""
        gpu_ids = {
            request.sandbox_id for pool in self.named if pool.created_ids
            for request in self.plan.named_demands[pool.pool_name].placement_requests
        }
        return [
            item for item in snapshot.pending.values() if item.is_capacity_demand
            and (self.sandbox_capacity_added if item.gpu is None else item.sandbox_id in gpu_ids)
        ]


@dataclass(frozen=True, kw_only=True)
class ReconcileCycle:
    config: DeploymentConfig
    args: argparse.Namespace
    ports: AutoscalerPorts
    provider: ComputeProvider
    demand: SandboxDemand
    named_providers: dict[str, ComputeProvider] = field(default_factory=dict)
    pending_image_builds: int = 0
    prepared_builder_count: int = 0
    metrics_store: MetricsStore | None = None
    provider_state: AutoscalerStateStore | None = None
    provider_mutations_allowed: bool = False
    route_reservations: dict[str, tuple[SandboxRoute, ...]] = field(default_factory=dict)
    sandbox_routes: tuple[SandboxRoute, ...] = ()
    program_requests: tuple[ProgramRequestState, ...] = ()
    pending_wake_sandbox_ids: set[str] = field(default_factory=set)
    bootstrap_coordinator: Any = None
    provider_fence: Callable[[], None] | None = None
    telemetry: Telemetry = _DISABLED_AUTOSCALER_TELEMETRY
    routing_store: RoutingStore | None = None

    @property
    def deployment_id(self) -> str:
        return self.config.deployment_id or self.provider.scope_id

    def assert_fence(self) -> None:
        if not self.provider_mutations_allowed:
            raise AutoscalerStateError("autoscaler controller lock is not held")
        if self.provider_fence is not None:
            self.provider_fence()

    def plan(self, fleet: ProviderObservation, drains: _Drains, blocked_roles: set[str]) -> ScalePlan:
        config, policy = self.config, self.config.policy
        pools = partition_pool_demands(self.demand, config.pools)
        active = sum(
            max(0, node.heartbeat.active_image_builds) for node in fleet.builder_nodes
            if node.heartbeat is not None and node.heartbeat_fresh
        )
        warm = build_activity_sandbox_warm_resources(
            active_image_builds=active, pending_image_builds=self.pending_image_builds,
            prepared_builder_count=self.prepared_builder_count, policy=policy,
        )
        reopen = set(drains.reopen)
        shared_nodes, dedicated_nodes = [], []
        for node in nodes_with_drain_admission_reopened(fleet.sandbox_nodes, reopen):
            pool = dedicated_nodes if node.job.labels.get(DEDICATED_LABEL) == "true" else shared_nodes
            pool.append(node)
        forecast = demand_forecast_from_usage(
            config, pools.shared,
            [n.heartbeat for n in shared_nodes if n.heartbeat is not None and n.heartbeat_fresh],
            self.route_reservations,
        )
        shared = evaluate_scale(
            shared_nodes, demand_with_build_warm_resources(forecast, warm), policy,
            live_signals=_load_live_scale_signals(self.metrics_store, policy),
        )
        dedicated_policy = dedicated_scale_policy(config, policy, has_dedicated_nodes=bool(dedicated_nodes))
        dedicated = (
            evaluate_scale(dedicated_nodes, pools.dedicated, dedicated_policy)
            if dedicated_policy is not None else None
        )
        builder = evaluate_builder_scale(
            nodes_with_drain_admission_reopened(fleet.builder_nodes, reopen),
            pending_builds=self.pending_image_builds, prepared_builders=self.prepared_builder_count,
            policy=policy, max_builder_nodes=config.builder.max_nodes,
        )
        creates = []
        seed = self.args.seed_prefix
        if "sandbox" not in blocked_roles:
            creates.extend(build_create_intents(config, shared, role="sandbox", seed_prefix=seed))
            if dedicated and config.dedicated_sandbox and config.dedicated_sandbox.enabled:
                creates.extend(build_create_intents(
                    config, dedicated, role="sandbox", seed_prefix=seed, dedicated=True,
                ))
        if "builder" not in blocked_roles:
            creates.extend(build_create_intents(config, builder, role="builder", seed_prefix=seed))
        stops = _plan_stops(
            config, fleet, self.route_reservations,
            shared.stops + (dedicated.stops if dedicated else ()), builder.stops, drains,
        )
        return ScalePlan(
            shared=shared, dedicated=dedicated, builder=builder, named_demands=pools.named,
            active_builds=active, warm_resources=warm, creates=creates, stops=stops,
        )

    def maintenance(
        self, journal: AutoscalerStateStore, fleet: ProviderObservation, quarantined: set[str],
        gateway_url: str, gateway_token: str | None, node_token: str | None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        config, ports = self.config, self.ports
        pending = replay_pending_deletes(
            [route for route in self.sandbox_routes if route.delete_operation_id],
            skip_job_ids=quarantined, provider_state=journal, deployment_id=self.deployment_id,
            budget=config.autoscaler_max_pending_delete_retries_per_cycle,
            gateway_url=gateway_url, bearer_token=gateway_token,
            delete_gateway_sandbox=ports.delete_gateway_sandbox,
            timeout_seconds=ports.pending_delete_timeout_seconds,
        )
        stuck = config.autoscaler_max_stuck_start_deletes_per_cycle
        unrouted = config.autoscaler_max_unrouted_sandbox_deletes_per_cycle
        store = self.routing_store
        if store is None or (stuck <= 0 and unrouted <= 0):
            return pending, []
        candidates = stuck_start_candidates(
            [n for n in fleet.sandbox_nodes if n.job_id not in quarantined],
            self.sandbox_routes, unrouted=unrouted > 0,
        )
        first_seen = journal.track_stuck_starts(
            deployment_id=self.deployment_id, keys=[item.key for item in candidates],
        )
        now = utc_now()
        due = []
        for pre_owned, budget in ((True, stuck), (False, unrouted)):
            due.extend(stuck_starts_due(
                [c for c in candidates if (c.state in PRE_OWNED_STATES) == pre_owned],
                first_seen, now, budget=budget,
            ))
        # Ownership may have changed since the snapshot. Check again before deleting.
        due = [
            c for c in due
            if unowned(c.state, c.generation, store.get_sandbox_readonly(c.sandbox_id))
        ]
        self.assert_fence()
        return pending, delete_stuck_starts(
            due, bearer_token=node_token, delete_node_sandbox=ports.delete_node_sandbox,
            timeout_seconds=ports.pending_delete_timeout_seconds,
        )

    def refresh_access(self, instance: ProviderInstance) -> InstanceBootstrapAccess:
        try:
            refreshed = self.provider.retrieve_instance(instance.id, include_updates=True)
        except ProviderError as exc:
            return replace(
                self.provider.bootstrap_access(instance), runnable=False,
                reason=f"Provider access refresh failed: {exc}",
            )
        return self.provider.bootstrap_access(refreshed)

    def plan_bootstrap(
        self, fleet: ProviderObservation, control: ControlStateStore, excluded: set[str],
    ) -> tuple[dict[str, VmBootstrapRecord], list[dict[str, Any]], list[VmBootstrapIntent]]:
        coordinator, ports = self.bootstrap_coordinator, self.ports
        nodes = [*fleet.sandbox_nodes, *fleet.builder_nodes]
        active = {node.job_id for node in nodes if not node.job.is_final}
        records = prune_bootstrap_records(control.load_bootstrap_records(), active)
        completed = []
        limit = self.config.autoscaler_max_init_per_cycle
        if coordinator is not None:
            if self.provider_mutations_allowed:
                records, completed = coordinator.collect_completed(records, control, active_job_ids=active)
            in_flight = coordinator.in_flight_job_ids
            nodes = [node for node in nodes if node.job_id not in in_flight]
            limit = min(limit, coordinator.available_slots)

        refresh = self.args.execute and not getattr(self.args, "jobs_file", None)
        intents = build_vm_bootstrap_intents(
            nodes, records, retry_seconds=self.config.autoscaler_init_retry_seconds,
            max_per_cycle=limit, max_access_refreshes=limit, excluded_job_ids=excluded,
            options_for_node=lambda node, role: ports.vm_init_options_for_node(node, role, self.args, self.config),
            access_for_instance=self.provider.bootstrap_access,
            refresh_access_for_instance=self.refresh_access if refresh else None,
        )
        refreshed = [i for i in intents if i.access_refreshed_at is not None]
        if refreshed:
            for intent in refreshed:
                records = mark_bootstrap_access_refresh(records, intent)
            control.save_bootstrap_records(records)
        return records, completed, [ports.apply_bootstrap_requirements(i) for i in intents]

    def apply_operations(
        self, journal: AutoscalerStateStore, fleet: ProviderObservation, plan: ScalePlan,
        outcome: DrainReconcileOutcome, results: list[ProviderOperationOutcome],
    ) -> tuple[list[InstanceCreateIntent], list[str] | None]:
        self.assert_fence()
        creates = journal_create_operations(journal, self.provider, self.deployment_id, plan.creates)
        stops = journal_stop_operations(
            provider_state=journal, operation_deployment_id=self.deployment_id,
            stops=plan.stops, outcome=outcome,
            stop_nodes_by_job_id={n.job_id: n for n in (*fleet.sandbox_nodes, *fleet.builder_nodes)},
            route_reservations=self.route_reservations,
        )
        if not (creates or stops or journal.list_operations(kind="stop", states={"prepared"})):
            return creates, None

        # A previous stop is only safe to retry if this cycle proves it again.
        self.assert_fence()
        applied = apply_prepared_provider_operations(
            journal, self.provider, source="planned", assert_fence=self.assert_fence,
            allowed_stop_operation_ids={op.operation_id for op in stops}, telemetry=self.telemetry,
        )
        results.extend(applied)
        seen = {op.operation_id for op in results}
        for stop in stops:
            if stop.operation_id not in seen:
                current = journal.get_operation(stop.operation_id)
                if current is not None and current.state == "accepted":
                    results.append(ProviderOperationOutcome.from_operation(current, source="journal"))
        return creates, [
            job for op in applied if op.kind == "create" and op.state == "accepted" for job in op.job_ids
        ]

    def named_pools(
        self, control: ControlStateStore, plan: ScalePlan, *, execute: bool,
        node_token: str | None, gateway_url: str, gateway_token: str | None,
    ) -> list[PoolReconcileOutcome]:
        if not self.named_providers:
            return []
        heartbeats = control.load_heartbeats()
        by_job = {hb.job_id: hb for hb in heartbeats.values() if hb.job_id}
        by_node = {hb.node_id: hb for hb in heartbeats.values() if hb.node_id}

        def drain_node(job_id: str) -> None:
            heartbeat = by_job.get(job_id) or by_node.get(job_id)
            if heartbeat and heartbeat.node_url and node_token:
                self.ports.post_node_drain(
                    heartbeat.node_url, f"pool-drain:{job_id}", draining=True, bearer_token=node_token,
                )

        has_queue = any(pool.enabled and pool.mode == "gpu_job_worker" for pool in self.config.pools.values())
        queued = self.ports.fetch_queued_gpu_jobs(gateway_url, gateway_token) if has_queue else []
        return reconcile_named_pools(
            self.config.pools, providers=self.named_providers, heartbeats=heartbeats,
            sandbox_demands=plan.named_demands, queued_gpu_jobs=queued, base_policy=self.config.policy,
            deployment_id=self.config.deployment_id, drain_node=drain_node, execute=execute,
            provider_fence=self.assert_fence,
        )

    def run(self) -> CycleResult:
        config, args, ports = self.config, self.args, self.ports
        if args.execute and self.provider_state is None:
            required = ("autoscaler operation journal" if self.provider_mutations_allowed
                        else "local autoscaler controller lock")
            raise AutoscalerStateError(f"provider mutations require the {required}")
        # A standby controller may observe, but only the lock holder gets a writable journal.
        journal = self.provider_state if args.execute and self.provider_mutations_allowed else None
        jobs = ports.load_instances(config, self.provider, args, telemetry=self.telemetry)
        if journal is not None:
            self.assert_fence()
        operations, guards, blocked_roles = reconcile_provider_operation_inventory(
            provider_state=journal, provider=self.provider, jobs=jobs, telemetry=self.telemetry, assert_fence=self.assert_fence,
        )
        control = ControlStateStore(self.routing_store or config.routing_file())
        node_token = ports.read_required_token_file(config.node_control_token_file(), "node control bearer token")
        fleet = observe_provider_nodes(
            jobs=jobs, provider=self.provider, control_state=control, policy=config.policy,
            deployment_id=config.deployment_id, route_reservations=self.route_reservations,
            execution_authorized=journal is not None, retrieve_history=not getattr(args, "jobs_file", None),
            node_control_bearer_token=node_token, routing_store=self.routing_store, probe_nodes_fn=ports.probe_nodes,
        )
        drains = _observe_drains(journal, self.deployment_id, fleet) if journal is not None else _Drains()
        plan = self.plan(fleet, drains, blocked_roles)
        stops = plan.stops
        quarantined = {n.job_id for n in fleet.nodes if n.job.is_unavailable}

        gateway_url = f"http://127.0.0.1:{config.gateway_port}"
        gateway_token = ports.read_required_token_file(config.gateway_token_file(), "gateway control bearer token")
        budget = max(0, config.autoscaler_max_storage_native_detaches_per_cycle)
        demand = self.demand
        cold = plan_cold_offload(
            fleet.sandbox_nodes, self.sandbox_routes, self.program_requests,
            pending_wake_sandbox_ids=self.pending_wake_sandbox_ids,
            excluded_job_ids=(*stops.allowed, *quarantined), limit=budget,
            pending_disk_mb=(
                max((item.resources.disk_mb for item in demand.placement_requests), default=0)
                or math.ceil(demand.pending_resources.disk_mb / max(1, demand.pending_count))
            ) if demand.pending_count else 0,
        )
        pending_deletes, stuck_starts, detached = [], [], []
        outcome = DrainReconcileOutcome()
        if journal is not None:
            self.assert_fence()
            pending_deletes, stuck_starts = self.maintenance(
                journal, fleet, quarantined, gateway_url, gateway_token, node_token,
            )
            detached = execute_cold_offload(
                cold, gateway_url=gateway_url, bearer_token=gateway_token,
                assert_provider_fence=self.assert_fence, post_gateway_detach=ports.post_gateway_detach,
            )
            self.assert_fence()
            outcome = reconcile_drain_intents(
                provider_state=journal, operation_deployment_id=self.deployment_id,
                nodes=fleet.nodes, stops=stops,
                quarantined_job_ids=quarantined, route_reservations=self.route_reservations,
                remaining_detach_budget=budget - len(detached), detach_gateway_url=gateway_url,
                node_control_bearer_token=node_token, gateway_control_bearer_token=gateway_token,
                post_node_drain=ports.post_node_drain, post_gateway_detach=ports.post_gateway_detach,
            )
            detached.extend(outcome.detach_results)

        active = {i.job_id for i in outcome.active_drain_intents}
        canceling = {i.job_id for i in outcome.pending_drain_intents if i.state == "canceling"}
        excluded = active | canceling | set(stops.allowed)
        soft, moves = apply_soft_drain(
            plan.shared, fleet.sandbox_nodes, control_state=control, policy=config.policy,
            route_reservations=self.route_reservations, blocked_job_ids=excluded | quarantined,
            pending_wake_sandbox_ids=self.pending_wake_sandbox_ids, gateway_url=gateway_url,
            bearer_token=gateway_token, execute=journal is not None,
            assert_provider_fence=self.assert_fence, post_migration=ports.post_gateway_migration,
        )
        records, completed, intents = self.plan_bootstrap(fleet, control, excluded)
        creates, created = plan.creates, None
        if journal is not None:
            creates, created = self.apply_operations(journal, fleet, plan, outcome, operations)
        terminated = sorted({
            job for op in operations if op.kind == "stop" and op.state in {"accepted", "recovered"}
            for job in op.job_ids
        })
        removed = sorted(control.remove_heartbeats(terminated)) if terminated else []
        sandbox_added = sandbox_capacity_operation_succeeded(
            operations, plan.shared.resource_deficit, config.policy.default_node_resources,
        )
        desired = requested_builder_nodes(
            fleet.builder_nodes, pending_builds=self.pending_image_builds, prepared_builders=self.prepared_builder_count,
        )
        builder_added = builder_capacity_operation_succeeded(
            operations, existing_builders=plan.builder.total_nodes, desired_builders=min(desired, config.builder.max_nodes),
        )
        report: dict[str, Any] = {}
        if journal is not None:
            _, completed = ports.execute_bootstrap_phase(
                coordinator=self.bootstrap_coordinator, intents=intents, records=records,
                completed_results=completed, config=config, control_state=control,
                assert_provider_fence=self.assert_fence, telemetry=self.telemetry,
            )
            report["compactedProviderOperations"] = journal.compact_terminal_history(keep=1000)
        named = self.named_pools(
            control, plan, execute=journal is not None,
            node_token=node_token, gateway_url=gateway_url, gateway_token=gateway_token,
        )
        if plan.dedicated is not None:
            report["dedicatedDecision"] = ports.scale_decision_to_dict(plan.dedicated)
        if created is not None:
            report["createdJobIds"] = created
        report.update({
            "provider": {"kind": self.provider.kind, "scopeId": self.provider.scope_id},
            "controlStateFile": str(config.routing_file()),
            "nodes": [ports.node_to_dict(node) for node in fleet.nodes],
            "decision": ports.scale_decision_to_dict(plan.shared),
            "effectivePolicy": ports.dashboard_scale_policy_to_dict(config.policy),
            "builderDecision": ports.scale_decision_to_dict(plan.builder),
            "namedPools": [pool.to_dict() for pool in named],
            "pendingImageBuilds": self.pending_image_builds,
            "activeImageBuilds": plan.active_builds,
            "preparedBuilderCount": self.prepared_builder_count,
            "unexpectedly_suspended_job_ids": sorted(
                node.job_id for node in (*fleet.sandbox_nodes, *fleet.builder_nodes) if node.job.is_lost
            ),
            "quarantined_job_ids": sorted(quarantined),
            "unreachableNodeProbes": fleet.unreachable_probe_results,
            "buildWarmSandboxResources": plan.warm_resources.to_dict(),
            "createIntents": [intent.to_dict() for intent in creates],
            "requestedStopJobIds": list(stops.requested),
            "stopJobIds": list(stops.allowed),
            "blockedStopJobIds": list(stops.blocked),
            "blocked_storage_native_detach_stop_job_ids": list(stops.blocked_detach),
            "drainingJobIds": sorted(active),
            "cancelingDrainJobIds": sorted(canceling),
            "canceledDrainJobIds": outcome.canceled_drain_job_ids,
            "drainReadyStopJobIds": outcome.drain_ready_stop_job_ids,
            "unreachableReadyStopJobIds": list(stops.unreachable),
            "drainIntents": [drain_intent_to_dict(i) for i in outcome.pending_drain_intents],
            "drainResults": outcome.drain_results,
            "pending_delete_results": pending_deletes,
            "stuck_start_results": stuck_starts,
            "storage_native_migration_results": [],
            "storage_native_detach_results": detached,
            "softDrain": soft,
            "softDrainMoveResults": moves,
            "coldOffloadPlan": [candidate.to_dict() for candidate in cold],
            "prunedFinalHeartbeats": list(fleet.final_heartbeat_job_ids),
            "prunedOrphanedStaleHeartbeats": list(fleet.orphaned_stale_heartbeat_job_ids),
            "removedStoppedHeartbeats": removed,
            "bootstrapIntents": [ports.vm_bootstrap_intent_to_dict(intent) for intent in intents],
            "bootstrapResults": completed,
            "execute": journal is not None,
            "controllerLockHeld": self.provider_mutations_allowed,
            "blockedCreateRoles": sorted(blocked_roles),
            "createVisibilityGuards": guards,
            "providerOperationResults": [op.to_dict() for op in operations],
            "sandboxCapacityOperationSucceeded": sandbox_added,
            "builderCapacityOperationSucceeded": builder_added,
            "definitelyTerminatedJobIds": terminated,
        })
        return CycleResult(
            fleet=fleet, plan=plan, named=named, created=created or [], terminated=terminated,
            sandbox_capacity_added=sandbox_added, builder_capacity_added=builder_added, report=report,
        )
