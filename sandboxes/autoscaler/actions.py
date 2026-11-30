"""Autoscaler actions: drain handshakes, soft drain, maintenance, and provider ops."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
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
from ..control_plane import SANDBOX_GENERATION_HEADER, SANDBOX_OPERATION_ID_HEADER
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
    allowed_kinds: set[str],
    allowed_stop_operation_ids: set[str] | None = None,
    telemetry: Telemetry | None = None,
) -> list[ProviderOperationOutcome]:
    telemetry = telemetry or _DISABLED_TELEMETRY
    results: list[ProviderOperationOutcome] = []
    prepared_operations = provider_state.list_operations(states={"prepared"})
    for prepared in prepared_operations:
        if prepared.kind not in allowed_kinds:
            continue
        if prepared.kind == "stop" and prepared.operation_id not in (
            allowed_stop_operation_ids or set()
        ):
            continue
        if prepared.kind == "stop" and not stop_operation_has_safety_proof(
            provider_state, provider, prepared
        ):
            continue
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
    execution_authorized: bool,
    execute: bool,
    telemetry: Telemetry,
) -> tuple[list[ProviderOperationOutcome], list[dict[str, Any]], set[str]]:
    """Replay safe creates and fence creates not yet visible in inventory."""

    if not execution_authorized or provider_state is None:
        return [], [], set()
    results = list(provider_state.reconcile_provider_inventory(jobs))
    replay_results = apply_prepared_provider_operations(
        provider_state,
        provider,
        source="prepared-replay",
        allowed_kinds={"create"} if execute else set(),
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
class DrainReconcileOutcome:
    pending_drain_intents: list[DrainIntent]
    active_drain_intents: list[DrainIntent]
    drain_results: list[dict[str, Any]]
    drain_ready_stop_job_ids: list[str]
    canceled_drain_job_ids: list[str]
    detach_results: list[dict[str, Any]]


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
    stop_job_ids: tuple[str, ...],
    sandbox_stop_job_ids: tuple[str, ...],
    unreachable_stop_job_id_set: set[str],
    irreversible_stop_job_ids: set[str],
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
    pending_drain_intents = provider_state.pending_drain_intents(
        deployment_id=operation_deployment_id
    )
    desired_stop_job_ids = set(stop_job_ids)
    for intent in pending_drain_intents:
        node = nodes_by_job_id.get(intent.job_id)
        if (
            intent.state == "active"
            and intent.job_id not in desired_stop_job_ids
            and intent.job_id not in irreversible_stop_job_ids
            and node is not None
            and node.heartbeat is not None
            and node.heartbeat_fresh
        ):
            provider_state.begin_drain_cancellation(
                deployment_id=intent.deployment_id, job_id=intent.job_id
            )

    sandbox_stop_set = set(sandbox_stop_job_ids)
    for job_id in stop_job_ids:
        if job_id in unreachable_stop_job_id_set:
            continue
        provider_state.prepare_drain_intent(
            deployment_id=operation_deployment_id,
            job_id=job_id,
            role="sandbox" if job_id in sandbox_stop_set else "builder",
        )

    pending_drain_intents = provider_state.pending_drain_intents(
        deployment_id=operation_deployment_id
    )
    drain_results: list[dict[str, Any]] = []
    drain_ready_stop_job_ids: list[str] = []
    canceled_drain_job_ids: list[str] = []
    detach_results: list[dict[str, Any]] = []

    for intent in pending_drain_intents:
        node = nodes_by_job_id.get(intent.job_id)
        heartbeat = node.heartbeat if node is not None else None
        node_url = str(heartbeat.node_url or "").strip() if heartbeat else ""
        response: dict[str, Any] = {}
        error = ""
        if intent.state == "active" and intent.job_id in unreachable_stop_job_id_set:
            error = "unreachable stale-node stop proof selected"
        elif intent.state == "active" and intent.job_id in quarantined_job_ids:
            error = "guest continuity is unverified; drain cannot authorize termination"
        elif not node_url:
            error = "fresh node heartbeat has no node URL"
        else:
            try:
                if intent.state == "canceling":
                    response = post_node_drain(
                        node_url,
                        intent.token,
                        draining=False,
                        bearer_token=node_control_bearer_token,
                    )
                elif node_control_bearer_token is None:
                    response = post_node_drain(node_url, intent.token)
                else:
                    response = post_node_drain(
                        node_url,
                        intent.token,
                        bearer_token=node_control_bearer_token,
                    )
            except Exception as exc:
                error = str(exc)

        drain_acknowledged = bool(
            intent.state == "active"
            and not error
            and drain_response_acknowledges(response, token=intent.token, draining=True)
        )
        if (
            drain_acknowledged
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
            detach_results.extend(worker_detaches)

        cancellation_acknowledged = False
        ready = False
        if intent.state == "canceling":
            cancellation_acknowledged = bool(
                not error
                and drain_response_acknowledges(
                    response, token=intent.token, draining=False
                )
            )
            if cancellation_acknowledged:
                provider_state.retire_drain_intent(
                    deployment_id=intent.deployment_id, job_id=intent.job_id
                )
                canceled_drain_job_ids.append(intent.job_id)
        else:
            ready = (
                not error
                and node is not None
                and node_drain_ready(node, intent.token)
            )
            if ready:
                drain_ready_stop_job_ids.append(intent.job_id)

        drain_results.append(
            {
                "jobId": intent.job_id,
                "role": intent.role,
                "action": ("undrain" if intent.state == "canceling" else "drain"),
                "nodeUrl": node_url,
                "requestSucceeded": not error,
                "heartbeatReady": ready,
                "cancellationAcknowledged": cancellation_acknowledged,
                "error": error,
            }
        )

    pending_drain_intents = provider_state.pending_drain_intents(
        deployment_id=operation_deployment_id
    )
    active_drain_intents = [
        intent for intent in pending_drain_intents if intent.state == "active"
    ]
    return DrainReconcileOutcome(
        pending_drain_intents=pending_drain_intents,
        active_drain_intents=active_drain_intents,
        drain_results=drain_results,
        drain_ready_stop_job_ids=drain_ready_stop_job_ids,
        canceled_drain_job_ids=canceled_drain_job_ids,
        detach_results=detach_results,
    )


def journal_create_operations(
    *,
    provider_state: AutoscalerStateStore,
    provider: ComputeProvider,
    operation_deployment_id: str,
    sandbox_create_intents: list[InstanceCreateIntent],
    builder_create_intents: list[InstanceCreateIntent],
) -> tuple[
    list[ProviderOperation],
    list[InstanceCreateIntent],
    list[InstanceCreateIntent],
]:
    journaled: list[ProviderOperation] = []
    labeled_sandbox: list[InstanceCreateIntent] = []
    labeled_builder: list[InstanceCreateIntent] = []
    for role, intents, destination in (
        ("sandbox", sandbox_create_intents, labeled_sandbox),
        ("builder", builder_create_intents, labeled_builder),
    ):
        for intent in intents:
            intent_key = provider_state.allocate_operation_intent_key(
                deployment_id=operation_deployment_id,
                kind="create",
                base_key=f"{role}:{intent.seed}",
            )
            operation_id = stable_provider_operation_id(
                operation_deployment_id, "create", intent_key
            )
            labeled = with_provider_operation_label(
                intent, operation_id, deployment_id=operation_deployment_id
            )
            operation = provider_state.prepare_operation(
                intent_key=intent_key,
                kind="create",
                deployment_id=operation_deployment_id,
                role=role,
                request=provider.render_create_request([labeled]),
            )
            journaled.append(operation)
            destination.append(labeled)
    return journaled, labeled_sandbox, labeled_builder


def journal_stop_operations(
    *,
    provider_state: AutoscalerStateStore,
    operation_deployment_id: str,
    drain_ready_stop_job_ids: list[str],
    unreachable_stop_job_ids: tuple[str, ...],
    sandbox_stop_job_ids: tuple[str, ...],
    active_drain_intents: list[DrainIntent],
    stop_nodes_by_job_id: dict[str, SandboxNode],
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
) -> list[ProviderOperation]:
    journaled: list[ProviderOperation] = []
    stop_ids_to_journal = tuple(
        dict.fromkeys([*drain_ready_stop_job_ids, *unreachable_stop_job_ids])
    )
    unreachable_set = set(unreachable_stop_job_ids)
    sandbox_stop_set = set(sandbox_stop_job_ids)
    drain_intents_by_job = {intent.job_id: intent for intent in active_drain_intents}
    for job_id in stop_ids_to_journal:
        unreachable_ready = job_id in unreachable_set
        drain_intent = drain_intents_by_job.get(job_id)
        role = (
            drain_intent.role
            if drain_intent is not None and not unreachable_ready
            else ("sandbox" if job_id in sandbox_stop_set else "builder")
        )
        request: dict[str, Any] = {"type": "bulk", "items": [{"id": job_id}]}
        if unreachable_ready:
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
