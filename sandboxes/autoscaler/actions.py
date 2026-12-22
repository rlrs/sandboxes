"""Autoscaler actions: drain handshakes, soft drain, maintenance, and provider ops."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from http import HTTPStatus
from typing import Any, Callable, Iterable
from urllib.error import HTTPError
from urllib.parse import quote

from ..autoscaler_state import (
    AutoscalerStateError,
    AutoscalerStateStore,
    DrainIntent,
    ProviderOperation,
    ProviderOperationOutcome,
    stable_provider_operation_id,
)
from ..capabilities import STORAGE_NATIVE_CAPABILITY, STORAGE_NATIVE_DETACH_CAPABILITY
from ..http_contract import SANDBOX_GENERATION_HEADER, SANDBOX_OPERATION_ID_HEADER
from ..control_state import ControlStateStore
from ..models import (
    ProviderInstance,
    ResourceQuantity,
    SandboxNode,
    ScalePolicy,
    is_soft_drained,
    utc_now,
)
from ..policy import unreachable_node_reference
from ..providers.base import ComputeProvider, InstanceCreateIntent, QUOTA_EXCEEDED
from ..reconcile import node_drain_ready, with_provider_operation_label
from ..routing import SandboxRoute, is_worker_detachable_parked_route
from ..stuck_starts import StuckStart
from ..telemetry import Telemetry

_DISABLED_TELEMETRY = Telemetry.disabled("autoscaler")
_SOFT_DRAIN_MOVE_TIMEOUT_SECONDS = 60.0
_PENDING_DELETE_REPLAY_CONCURRENCY = 8

# An account limit does not lift within a cycle. Retrying it every cycle spends
# the provider's API rate limit, which inventory and stops share.
CREATE_QUOTA_BACKOFF = timedelta(minutes=5)


def soft_drain_migration_id(route: SandboxRoute) -> str:
    """Stable migration ID per parked incarnation for idempotent retries."""
    return f"drain-{route.job_id}-{route.sandbox_id}-{route.generation}"


def soft_drain_movable_routes(
    routes: Iterable[SandboxRoute],
    *,
    pending_wake_sandbox_ids: set[str],
    limit: int,
) -> list[SandboxRoute]:
    return [
        route
        for route in routes
        if route.worker_state == "attached"
        and (route.state or "").lower() == "parked"
        and not route.delete_operation_id
        and route.sandbox_id not in pending_wake_sandbox_ids
    ][: max(0, limit)]


def _move_soft_drained_sandbox(
    route: SandboxRoute,
    *,
    gateway_url: str,
    bearer_token: str | None,
    post_migration: Callable[..., dict[str, Any]],
) -> dict[str, Any]:
    migration_id = soft_drain_migration_id(route)
    entry: dict[str, Any] = {
        "jobId": route.job_id,
        "sandboxId": route.sandbox_id,
        "migrationId": migration_id,
        "requestSucceeded": False,
        "skipped": False,
        "destinationJobId": "",
        "error": "",
    }
    try:
        payload = post_migration(
            gateway_url,
            route.sandbox_id,
            bearer_token=bearer_token,
            timeout_seconds=_SOFT_DRAIN_MOVE_TIMEOUT_SECONDS,
            migration_id=migration_id,
            soft_drain=True,
        )
    except HTTPError as exc:
        entry["skipped"] = exc.code == HTTPStatus.SERVICE_UNAVAILABLE
        entry["error"] = f"HTTP {exc.code}: {exc.reason}"
        return entry
    except Exception as exc:
        entry["error"] = str(exc)
        return entry
    migration = payload.get("migration")
    migration = migration if isinstance(migration, dict) else {}
    entry["requestSucceeded"] = migration.get("phase") == "complete"
    entry["destinationJobId"] = str(migration.get("destination_job_id") or "")
    return entry


def apply_soft_drain(
    decision: Any,
    nodes: list[SandboxNode],
    *,
    control_state: ControlStateStore,
    policy: ScalePolicy,
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    blocked_job_ids: set[str],
    pending_wake_sandbox_ids: set[str],
    gateway_url: str,
    bearer_token: str | None,
    execute: bool,
    assert_provider_fence: Callable[[], None],
    post_migration: Callable[..., dict[str, Any]],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Persist the soft-drain plan, then move the worker's published parks."""

    job_id = decision.soft_drain_job_id
    selected = bool(job_id and decision.soft_drain_selected)
    if selected and job_id in blocked_job_ids:
        job_id, selected = "", False
    result: dict[str, Any] = {
        "jobId": job_id,
        "selected": selected,
        "clearedJobIds": list(decision.soft_drain_clear_job_ids),
        "applied": False,
    }
    if not execute:
        return result, []
    for cleared in decision.soft_drain_clear_job_ids:
        control_state.clear_soft_drain(cleared)
    heartbeats = {node.job_id: node.heartbeat for node in nodes}
    if job_id and not is_soft_drained(heartbeats.get(job_id)):
        control_state.set_soft_drain(job_id, utc_now().isoformat())
    result["applied"] = True
    if not job_id or job_id in blocked_job_ids:
        return result, []
    routes = soft_drain_movable_routes(
        route_reservations.get(job_id, ()),
        pending_wake_sandbox_ids=pending_wake_sandbox_ids,
        limit=policy.drain_on_park_moves_per_cycle,
    )
    if not routes:
        return result, []
    assert_provider_fence()
    with ThreadPoolExecutor(max_workers=len(routes)) as pool:
        moves = list(
            pool.map(
                lambda route: _move_soft_drained_sandbox(
                    route,
                    gateway_url=gateway_url,
                    bearer_token=bearer_token,
                    post_migration=post_migration,
                ),
                routes,
            )
        )
    return result, moves


def delete_stuck_starts(
    items: list[StuckStart],
    *,
    bearer_token: str,
    delete_node_sandbox: Callable[..., Any],
    timeout_seconds: float = 30.0,
) -> list[dict[str, Any]]:
    """Delete each stuck registration on its worker, fenced to its own incarnation."""

    def delete(item: StuckStart) -> dict[str, Any]:
        error = ""
        try:
            delete_node_sandbox(
                item.node_url,
                f"/v1/sandboxes/{quote(item.sandbox_id, safe='')}",
                bearer_token=bearer_token,
                invalid_url_error="node heartbeat has an invalid node URL",
                empty_token_error="node control bearer token cannot be empty",
                timeout_seconds=timeout_seconds,
                response_name="node stuck start delete",
                extra_headers={
                    SANDBOX_GENERATION_HEADER: str(item.generation),
                    SANDBOX_OPERATION_ID_HEADER: item.operation_id,
                },
            )
        except Exception as exc:
            error = str(exc)
        return {
            "job_id": item.job_id,
            "sandbox_id": item.sandbox_id,
            "generation": item.generation,
            "operation_id": item.operation_id,
            "deleted": not error,
            "error": error,
        }

    if not items:
        return []
    with ThreadPoolExecutor(
        min(_PENDING_DELETE_REPLAY_CONCURRENCY, len(items))
    ) as pool:
        return list(pool.map(delete, items))


def replay_pending_deletes(
    routes: list[SandboxRoute],
    *,
    skip_job_ids: set[str],
    provider_state: AutoscalerStateStore,
    deployment_id: str,
    budget: int,
    gateway_url: str,
    bearer_token: str | None,
    delete_gateway_sandbox: Callable[..., dict[str, Any]],
    timeout_seconds: float = 30.0,
) -> list[dict[str, Any]]:
    """Deliver recorded client DELETE intents, least recently attempted first."""
    by_key = {
        (route.sandbox_id, route.delete_operation_id): route
        for route in sorted(
            routes, key=lambda route: (route.updated_at, route.sandbox_id)
        )
    }
    eligible = [
        key for key, route in by_key.items() if route.job_id not in skip_job_ids
    ]

    def replay(key: tuple[str, str]) -> dict[str, Any]:
        route, error, payload = by_key[key], "", {}
        try:
            payload = delete_gateway_sandbox(
                gateway_url,
                route.sandbox_id,
                bearer_token=bearer_token,
                timeout_seconds=timeout_seconds,
            )
        except Exception as exc:
            error = str(exc)
        return {
            "job_id": route.job_id,
            "sandbox_id": route.sandbox_id,
            "gateway_url": gateway_url,
            "delete_operation_id": route.delete_operation_id,
            "request_succeeded": not error,
            "deleted": payload.get("deleted"),
            "error": error,
        }

    selected = provider_state.rotate_pending_deletes(
        deployment_id=deployment_id,
        pending=eligible,
        recorded=by_key,
        budget=budget,
    )
    if not selected:
        return []
    with ThreadPoolExecutor(
        min(_PENDING_DELETE_REPLAY_CONCURRENCY, len(selected))
    ) as pool:
        return list(pool.map(replay, selected))


def execute_cold_offload(
    cold_offload_plan: list[Any],
    *,
    gateway_url: str,
    bearer_token: str | None,
    assert_provider_fence: Callable[[], None],
    post_gateway_detach: Callable[..., dict[str, Any]],
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for candidate in cold_offload_plan:
        assert_provider_fence()
        detach_payload: dict[str, Any] = {}
        detach_error = ""
        try:
            detach_payload = post_gateway_detach(
                gateway_url,
                candidate.route.sandbox_id,
                bearer_token=bearer_token,
                if_cold=candidate.route,
            )
        except Exception as exc:
            detach_error = str(exc)
        results.append(
            {
                **candidate.to_dict(),
                "gateway_url": gateway_url,
                "request_succeeded": not detach_error,
                "sandbox": detach_payload.get("sandbox", {}),
                "error": detach_error,
            }
        )
    return results


def drain_response_acknowledges(
    response: dict[str, Any],
    *,
    token: str,
    draining: bool,
) -> bool:
    drain = response.get("drain")
    return bool(
        isinstance(drain, dict)
        and str(drain.get("token") or "").strip() == str(token).strip()
        and drain.get("draining") is draining
        and drain.get("admission_open") is (not draining)
    )


def drain_intent_to_dict(intent: DrainIntent) -> dict[str, Any]:
    return {
        "deploymentId": intent.deployment_id,
        "jobId": intent.job_id,
        "role": intent.role,
        "token": intent.token,
        "state": intent.state,
        "updatedAt": intent.updated_at.isoformat(),
    }


def stop_operation_has_safety_proof(
    provider_state: AutoscalerStateStore,
    provider: ComputeProvider,
    operation: ProviderOperation,
) -> bool:
    del provider
    if operation.kind != "stop" or len(operation.target_job_ids) != 1:
        return operation.kind != "stop"
    if operation.request.get("unreachableStaleReady") is True:
        route_count = operation.request.get("routeCount")
        active_sandboxes = operation.request.get("lastKnownActiveSandboxes")
        return bool(
            str(operation.request.get("unreachableReference") or "").strip()
            and type(route_count) is int
            and route_count == 0
            and type(active_sandboxes) is int
            and active_sandboxes == 0
            and operation.request.get("lastHeartbeatSafeToStop") is True
            and (
                operation.request.get("lastHeartbeatPresent") is False
                or operation.request.get("directProbeFailed") is True
            )
        )
    token = str(operation.request.get("drainToken") or "").strip()
    if not token or operation.request.get("drainReady") is not True:
        return False
    intent = provider_state.get_drain_intent(
        operation.deployment_id,
        operation.target_job_ids[0],
    )
    return bool(
        intent is not None
        and intent.state == "active"
        and intent.token == token
        and intent.role == operation.role
    )


def apply_prepared_provider_operations(
    provider_state: AutoscalerStateStore,
    provider: ComputeProvider,
    *,
    source: str,
    assert_fence: Callable[[], None],
    allowed_stop_operation_ids: set[str],
    telemetry: Telemetry | None = None,
) -> list[ProviderOperationOutcome]:
    telemetry = telemetry or _DISABLED_TELEMETRY
    results: list[ProviderOperationOutcome] = []
    prepared_operations = provider_state.list_operations(states={"prepared"})
    for prepared in prepared_operations:
        if prepared.kind == "stop":
            if prepared.operation_id not in allowed_stop_operation_ids:
                continue
            if not stop_operation_has_safety_proof(provider_state, provider, prepared):
                continue
        elif prepared.kind != "create":
            continue
        assert_fence()
        submitting = provider_state.begin_provider_call(prepared.operation_id)
        try:
            with telemetry.span(
                f"provider.{submitting.kind}",
                attributes={
                    "provider.operation.id": submitting.operation_id,
                    "provider.operation.kind": submitting.kind,
                    "provider.role": submitting.role,
                    "provider.target_count": len(submitting.target_job_ids),
                },
            ) as provider_span:
                if submitting.kind == "create":
                    outcome = provider.create(submitting.request)
                else:
                    outcome = provider.terminate(submitting.target_job_ids)
                provider_span.set_attribute("provider.outcome", outcome.status)
        except Exception as exc:
            operation = provider_state.mark_operation_uncertain(
                submitting.operation_id, error=str(exc)
            )
        else:
            if outcome.status == "rejected":
                operation = provider_state.mark_operation_failed(
                    submitting.operation_id,
                    error=outcome.error or "provider explicitly rejected the operation",
                    response=outcome.response,
                )
            elif outcome.status == "accepted":
                operation = provider_state.mark_operation_accepted(
                    submitting.operation_id,
                    response=outcome.response,
                    target_job_ids=outcome.instance_ids,
                )
            else:
                operation = provider_state.mark_operation_uncertain(
                    submitting.operation_id,
                    error=outcome.error
                    or "provider response did not prove whether the operation applied",
                )
        results.append(
            ProviderOperationOutcome.from_operation(operation, source=source)
        )
    return results


def successful_create_operation_count(
    operation_results: list[ProviderOperationOutcome],
    role: str,
) -> int:
    relevant = [
        item
        for item in operation_results
        if item.kind == "create" and item.role == role
    ]
    job_ids = [job_id for item in relevant for job_id in item.job_ids]
    if (
        not relevant
        or not all(item.state in {"accepted", "recovered"} for item in relevant)
        or len(job_ids) != len(relevant)
        or len(set(job_ids)) != len(job_ids)
    ):
        return 0
    return len(job_ids)


def sandbox_capacity_operation_succeeded(
    operation_results: list[ProviderOperationOutcome],
    resource_deficit: ResourceQuantity,
    default_node_resources: ResourceQuantity,
) -> bool:
    count = successful_create_operation_count(operation_results, "sandbox")
    if count <= 0:
        return False
    created = ResourceQuantity(
        vcpu=default_node_resources.vcpu * count,
        memory_mb=default_node_resources.memory_mb * count,
        disk_mb=default_node_resources.disk_mb * count,
    )
    return resource_deficit.fits_within(created)


def builder_capacity_operation_succeeded(
    operation_results: list[ProviderOperationOutcome],
    *,
    existing_builders: int,
    desired_builders: int,
) -> bool:
    count = successful_create_operation_count(operation_results, "builder")
    return count > 0 and existing_builders + count >= desired_builders


def quota_blocked_roles(
    failed_creates: Iterable[ProviderOperation],
    now: datetime,
    backoff: timedelta = CREATE_QUOTA_BACKOFF,
) -> set[str]:
    """Roles whose creates the provider refused for quota within ``backoff``."""

    return {
        operation.role
        for operation in failed_creates
        if operation.response.get(QUOTA_EXCEEDED)
        and now - operation.updated_at < backoff
    }


def reconcile_provider_operation_inventory(
    *,
    provider_state: AutoscalerStateStore | None,
    provider: ComputeProvider,
    jobs: list[ProviderInstance],
    telemetry: Telemetry,
    assert_fence: Callable[[], None],
) -> tuple[list[ProviderOperationOutcome], list[dict[str, Any]], set[str]]:
    """Replay safe creates and fence creates not yet visible in inventory."""

    if provider_state is None:
        return [], [], set()
    results = list(provider_state.reconcile_provider_inventory(jobs))
    replay_results = apply_prepared_provider_operations(
        provider_state,
        provider,
        source="prepared-replay",
        assert_fence=assert_fence,
        allowed_stop_operation_ids=set(),
        telemetry=telemetry,
    )
    results.extend(replay_results)
    blocked_roles = {
        operation.role
        for operation in provider_state.list_operations(
            kind="create", states={"uncertain", "accepted"}
        )
    }
    blocked_roles.update(
        item.role
        for item in replay_results
        if item.kind == "create" and item.state == "accepted"
    )
    blocked_roles.update(
        quota_blocked_roles(
            provider_state.list_operations(kind="create", states={"failed"}),
            utc_now(),
        )
    )
    observed_job_ids = {job.id for job in jobs if job.id}
    guards: list[dict[str, Any]] = []
    for operation in provider_state.list_operations(kind="create", states={"accepted"}):
        missing_job_ids = sorted(set(operation.target_job_ids) - observed_job_ids)
        if not missing_job_ids:
            continue
        blocked_roles.add(operation.role)
        guards.append(
            {
                "operationId": operation.operation_id,
                "role": operation.role,
                "state": operation.state,
                "missingJobIds": missing_job_ids,
            }
        )
    return results, guards, blocked_roles


@dataclass(frozen=True)
class StopPlan:
    requested: tuple[str, ...]
    allowed: tuple[str, ...]
    sandbox: tuple[str, ...]
    blocked: tuple[str, ...]
    blocked_detach: tuple[str, ...]
    unreachable: tuple[str, ...]
    cancel: tuple[str, ...]


@dataclass(frozen=True)
class DrainReconcileOutcome:
    pending_drain_intents: list[DrainIntent] = field(default_factory=list)
    active_drain_intents: list[DrainIntent] = field(default_factory=list)
    drain_results: list[dict[str, Any]] = field(default_factory=list)
    drain_ready_stop_job_ids: list[str] = field(default_factory=list)
    canceled_drain_job_ids: list[str] = field(default_factory=list)
    detach_results: list[dict[str, Any]] = field(default_factory=list)


def _detach_draining_worker_routes(
    intent: DrainIntent,
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    *,
    remaining_detach_budget: int,
    detach_gateway_url: str,
    gateway_control_bearer_token: str | None,
    post_gateway_detach: Callable[..., dict[str, Any]],
) -> tuple[list[dict[str, Any]], int]:
    results: list[dict[str, Any]] = []
    parked_routes = [
        route
        for route in route_reservations.get(intent.job_id, ())
        if is_worker_detachable_parked_route(route)
    ]
    for route in parked_routes[:remaining_detach_budget]:
        detach_error = ""
        detach_payload: dict[str, Any] = {}
        if not detach_gateway_url:
            detach_error = (
                "gateway control URL is required for storage-native worker detach"
            )
        if not detach_error:
            try:
                detach_payload = post_gateway_detach(
                    detach_gateway_url,
                    route.sandbox_id,
                    bearer_token=gateway_control_bearer_token,
                )
            except Exception as exc:
                detach_error = str(exc)
        results.append(
            {
                "job_id": intent.job_id,
                "sandbox_id": route.sandbox_id,
                "gateway_url": detach_gateway_url,
                "request_succeeded": not detach_error,
                "sandbox": detach_payload.get("sandbox", {}),
                "error": detach_error,
            }
        )
        remaining_detach_budget -= 1
        if remaining_detach_budget <= 0:
            break
    return results, remaining_detach_budget


def reconcile_drain_intents(
    *,
    provider_state: AutoscalerStateStore,
    operation_deployment_id: str,
    nodes: list[SandboxNode],
    stops: StopPlan,
    quarantined_job_ids: set[str],
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    remaining_detach_budget: int,
    detach_gateway_url: str,
    node_control_bearer_token: str | None,
    gateway_control_bearer_token: str | None,
    post_node_drain: Callable[..., dict[str, Any]],
    post_gateway_detach: Callable[..., dict[str, Any]],
) -> DrainReconcileOutcome:
    nodes_by_job_id = {node.job_id: node for node in nodes}
    for job_id in stops.cancel:
        provider_state.begin_drain_cancellation(deployment_id=operation_deployment_id, job_id=job_id)
    unreachable = set(stops.unreachable)
    sandbox = set(stops.sandbox)
    for job_id in stops.allowed:
        if job_id not in unreachable:
            provider_state.prepare_drain_intent(
                deployment_id=operation_deployment_id, job_id=job_id,
                role="sandbox" if job_id in sandbox else "builder",
            )

    outcome = DrainReconcileOutcome()
    for intent in provider_state.pending_drain_intents(deployment_id=operation_deployment_id):
        draining = intent.state == "active"
        node = nodes_by_job_id.get(intent.job_id)
        heartbeat = node.heartbeat if node is not None else None
        node_url = str(heartbeat.node_url or "").strip() if heartbeat else ""
        response: dict[str, Any] = {}
        error = ""
        if draining and intent.job_id in unreachable:
            error = "unreachable stale-node stop proof selected"
        elif draining and intent.job_id in quarantined_job_ids:
            error = "guest continuity is unverified; drain cannot authorize termination"
        elif not node_url:
            error = "fresh node heartbeat has no node URL"
        else:
            try:
                response = post_node_drain(
                    node_url, intent.token, draining=draining, bearer_token=node_control_bearer_token,
                )
            except Exception as exc:
                error = str(exc)

        acknowledged = not error and drain_response_acknowledges(response, token=intent.token, draining=draining)
        if (
            draining and acknowledged
            and intent.role == "sandbox"
            and heartbeat is not None
            and STORAGE_NATIVE_CAPABILITY in heartbeat.capabilities
            and STORAGE_NATIVE_DETACH_CAPABILITY in heartbeat.capabilities
            and remaining_detach_budget > 0
        ):
            worker_detaches, remaining_detach_budget = _detach_draining_worker_routes(
                intent,
                route_reservations,
                remaining_detach_budget=remaining_detach_budget,
                detach_gateway_url=detach_gateway_url,
                gateway_control_bearer_token=gateway_control_bearer_token,
                post_gateway_detach=post_gateway_detach,
            )
            outcome.detach_results.extend(worker_detaches)

        # Only a heartbeat can authorize a drain stop. Reopening requires the
        # node to acknowledge this exact cancellation token.
        ready = draining and not error and node is not None and node_drain_ready(node, intent.token)
        canceled = not draining and acknowledged
        if canceled:
            provider_state.retire_drain_intent(deployment_id=intent.deployment_id, job_id=intent.job_id)
            outcome.canceled_drain_job_ids.append(intent.job_id)
        if ready:
            outcome.drain_ready_stop_job_ids.append(intent.job_id)
        outcome.drain_results.append({
            "jobId": intent.job_id, "role": intent.role, "action": "drain" if draining else "undrain",
            "nodeUrl": node_url, "requestSucceeded": not error, "heartbeatReady": ready,
            "cancellationAcknowledged": canceled, "error": error,
        })

    pending = provider_state.pending_drain_intents(deployment_id=operation_deployment_id)
    outcome.pending_drain_intents.extend(pending)
    outcome.active_drain_intents.extend(intent for intent in pending if intent.state == "active")
    return outcome


def journal_create_operations(
    provider_state: AutoscalerStateStore,
    provider: ComputeProvider,
    deployment_id: str,
    intents: list[InstanceCreateIntent],
) -> list[InstanceCreateIntent]:
    labeled = []
    for intent in intents:
        key = provider_state.allocate_operation_intent_key(
            deployment_id=deployment_id, kind="create", base_key=f"{intent.role}:{intent.seed}",
        )
        operation_id = stable_provider_operation_id(deployment_id, "create", key)
        intent = with_provider_operation_label(intent, operation_id, deployment_id=deployment_id)
        provider_state.prepare_operation(
            intent_key=key, kind="create", deployment_id=deployment_id,
            role=intent.role, request=provider.render_create_request([intent]),
        )
        labeled.append(intent)
    return labeled


def journal_stop_operations(
    *,
    provider_state: AutoscalerStateStore,
    operation_deployment_id: str,
    stops: StopPlan,
    outcome: DrainReconcileOutcome,
    stop_nodes_by_job_id: dict[str, SandboxNode],
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
) -> list[ProviderOperation]:
    journaled: list[ProviderOperation] = []
    unreachable = set(stops.unreachable)
    sandbox = set(stops.sandbox)
    active = {intent.job_id: intent for intent in outcome.active_drain_intents}
    for job_id in dict.fromkeys((*outcome.drain_ready_stop_job_ids, *stops.unreachable)):
        drain_intent = active.get(job_id)
        request: dict[str, Any] = {"type": "bulk", "items": [{"id": job_id}]}
        if job_id in unreachable:
            role = "sandbox" if job_id in sandbox else "builder"
            node = stop_nodes_by_job_id[job_id]
            reference = unreachable_node_reference(node)
            request.update(
                {
                    "unreachableStaleReady": True,
                    "unreachableReference": (
                        reference.isoformat() if reference is not None else ""
                    ),
                    "routeCount": len(route_reservations.get(job_id, ())),
                    "lastKnownActiveSandboxes": node.active_sandboxes,
                    "lastHeartbeatSafeToStop": True,
                    "lastHeartbeatPresent": node.heartbeat is not None,
                    "directProbeFailed": node.heartbeat is not None,
                }
            )
            intent_key = (
                f"{role}:{job_id}:unreachable-empty:{request['unreachableReference']}"
            )
        elif drain_intent is None:
            raise AutoscalerStateError(
                f"drain-ready job has no durable intent: {job_id}"
            )
        else:
            role = drain_intent.role
            request.update({"drainToken": drain_intent.token, "drainReady": True})
            intent_key = f"{role}:{job_id}:{drain_intent.token}"
        journaled.append(
            provider_state.prepare_operation(
                intent_key=intent_key,
                kind="stop",
                deployment_id=operation_deployment_id,
                role=role,
                request=request,
                target_job_ids=(job_id,),
            )
        )
    return journaled
