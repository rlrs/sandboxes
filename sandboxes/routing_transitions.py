"""Pure routing state-transition and reconciliation rules (no SQL or clocks).

``RoutingStore`` loads rows inside a PostgreSQL transaction, calls these
functions with explicit timestamps, and writes the returned deltas. Keeping
incarnation fencing, reboot retirement, and lifecycle proofs pure lets the
invariants be tested directly without a database.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Iterable

from .models import (
    ResourceQuantity,
    SandboxInventoryEntry,
    parse_iso_datetime,
)
from .storage_native_registry import StorageSnapshotPublication

CANONICAL_ROUTE_STATES: frozenset[str] = frozenset(
    {"creating", "running", "parked", "waking"}
)

PROGRAM_REQUEST_STATES: tuple[str, ...] = (
    "model_wait",
    "ready_to_wake",
    "waking",
    "acting",
    "terminal",
)
PROGRAM_STATE_RANK: dict[str, int] = {
    state: index for index, state in enumerate(PROGRAM_REQUEST_STATES)
}


@dataclass(frozen=True)
class ProgramTransitionResult:
    state: Any  # ProgramRequestState
    changed: bool


@dataclass(frozen=True)
class ValidatedLifecycleProof:
    expected_states: frozenset[str]
    destination_state: str
    node_epoch: str | None
    activity_epoch: int | None


@dataclass(frozen=True)
class StorageDependencyWrite:
    sandbox_id: str
    generation: int
    publication: dict[str, Any] | None


@dataclass(frozen=True)
class ObservedRouteUpdates:
    """Result of applying a node heartbeat's observed inventory against routes."""

    writes: tuple[Any, ...]  # SandboxRoute rows whose full state changed
    touched_ids: frozenset[str]  # IDs where only activity_epoch/updated_at changed
    accepted_ids: frozenset[str]
    stale_snapshot_routes: tuple[Any, ...]  # prior SandboxRoute rows with replaced snapshots
    storage_dependencies: tuple[StorageDependencyWrite, ...]
    unique_observations: bool


@dataclass(frozen=True)
class AbsentRoutePlan:
    """Disposition of routes missing from a complete same-boot node inventory."""

    detach: tuple[Any, ...]  # SandboxRoute rows to detach (portable parks)
    delete: tuple[Any, ...]  # SandboxRoute rows to delete


@dataclass(frozen=True)
class EpochRetirementPlan:
    """Settlement plan for routes owned by retired boot epochs of a worker."""

    pending_deletes: tuple[Any, ...]
    readopted_routes: tuple[Any, ...]
    detach_routes: tuple[Any, ...]
    lost_routes: tuple[Any, ...]


def validate_program_transition_args(
    *,
    request_id: str,
    rollout_id: str,
    state: str,
) -> tuple[str, str]:
    cleaned_request_id = request_id.strip()
    cleaned_rollout_id = rollout_id.strip()
    if not cleaned_request_id or not cleaned_rollout_id:
        raise ValueError("program request and rollout ids are required")
    if state not in PROGRAM_STATE_RANK:
        raise ValueError(f"unsupported program request state: {state}")
    return cleaned_request_id, cleaned_rollout_id


def project_program_request_transition(
    existing: Any | None,
    route: Any,
    *,
    request_id: str,
    rollout_id: str,
    state: str,
    transition_at: str,
    accepted_at: str | None = None,
    parked_at: str | None = None,
    response_ready_at: str | None = None,
    wake_started_at: str | None = None,
    last_error: str = "",
    clear_error: bool = False,
    state_cls: type,
    conflict_error_cls: type[Exception],
) -> ProgramTransitionResult:
    """Project a monotonic program-request lifecycle transition."""
    if existing is not None and (
        existing.rollout_id != rollout_id
        or existing.sandbox_id != route.sandbox_id
        or existing.sandbox_generation != route.generation
    ):
        raise conflict_error_cls(
            "program request id belongs to another rollout or sandbox"
        )
    effective_state = state
    if (
        existing is not None
        and PROGRAM_STATE_RANK[existing.state] > PROGRAM_STATE_RANK[state]
    ):
        effective_state = existing.state
    timestamps = {
        "accepted_at": existing.accepted_at if existing else "",
        "parked_at": existing.parked_at if existing else "",
        "response_ready_at": existing.response_ready_at if existing else "",
        "wake_started_at": existing.wake_started_at if existing else "",
        "wake_completed_at": existing.wake_completed_at if existing else "",
    }
    if accepted_at and not timestamps["accepted_at"]:
        timestamps["accepted_at"] = accepted_at
    if not timestamps["accepted_at"]:
        timestamps["accepted_at"] = transition_at
    if parked_at and not timestamps["parked_at"]:
        timestamps["parked_at"] = parked_at
    if response_ready_at and not timestamps["response_ready_at"]:
        timestamps["response_ready_at"] = response_ready_at
    if wake_started_at and not timestamps["wake_started_at"]:
        timestamps["wake_started_at"] = wake_started_at
    transition_field = {
        "ready_to_wake": "response_ready_at",
        "waking": "wake_started_at",
        "acting": "wake_completed_at",
    }.get(state)
    if transition_field and not timestamps[transition_field]:
        timestamps[transition_field] = transition_at
    advanced = bool(
        existing is not None
        and PROGRAM_STATE_RANK[effective_state] > PROGRAM_STATE_RANK[existing.state]
    )
    error = (
        last_error
        if last_error
        else (
            ""
            if clear_error or advanced
            else (existing.last_error if existing else "")
        )
    )
    if existing is not None and (
        existing.state == effective_state
        and existing.resources == route.resources
        and existing.accepted_at == timestamps["accepted_at"]
        and existing.parked_at == timestamps["parked_at"]
        and existing.response_ready_at == timestamps["response_ready_at"]
        and existing.wake_started_at == timestamps["wake_started_at"]
        and existing.wake_completed_at == timestamps["wake_completed_at"]
        and existing.last_error == error
    ):
        return ProgramTransitionResult(state=existing, changed=False)
    projected = state_cls(
        request_id=request_id,
        rollout_id=rollout_id,
        sandbox_id=route.sandbox_id,
        sandbox_generation=route.generation,
        state=effective_state,
        resources=ResourceQuantity.from_dict(route.resources.to_dict()),
        **timestamps,
        updated_at=transition_at,
        last_error=error,
    )
    return ProgramTransitionResult(state=projected, changed=True)


def validate_sandbox_state_transition_args(
    *,
    expected_states: Iterable[str],
    state: str,
    node_epoch: str | None = None,
    activity_epoch: int | None = None,
) -> ValidatedLifecycleProof:
    expected = frozenset(
        str(item or "unknown").strip().lower() for item in expected_states
    )
    cleaned_state = str(state).strip()
    if not expected or not cleaned_state:
        raise ValueError("expected and destination sandbox states are required")
    if (node_epoch is None) != (activity_epoch is None):
        raise ValueError("node_epoch and activity_epoch must be supplied together")
    lifecycle_node_epoch: str | None = None
    lifecycle_activity_epoch: int | None = None
    if node_epoch is not None:
        lifecycle_node_epoch = node_epoch.strip()
        if not lifecycle_node_epoch:
            raise ValueError("lifecycle node_epoch must be nonempty")
        if isinstance(activity_epoch, bool) or not isinstance(activity_epoch, int):
            raise ValueError("lifecycle activity_epoch must be an integer")
        if activity_epoch < 0:
            raise ValueError("lifecycle activity_epoch must be non-negative")
        lifecycle_activity_epoch = activity_epoch
    return ValidatedLifecycleProof(
        expected_states=expected,
        destination_state=cleaned_state,
        node_epoch=lifecycle_node_epoch,
        activity_epoch=lifecycle_activity_epoch,
    )


def plan_sandbox_state_transition(
    current: Any | None,
    route: Any,
    proof: ValidatedLifecycleProof,
    *,
    same_incarnation: Any,
    updated_at: str,
    storage_schema: str | None = None,
    snapshot_manifest_digest: str | None = None,
    snapshot_repository: str | None = None,
    snapshot_tag: str | None = None,
    storage_snapshot: dict[str, Any] | None = None,
) -> Any | None:
    """Return the updated SandboxRoute if the lifecycle proof is current, else None."""
    if (
        current is None
        or (current.state or "unknown").lower() not in proof.expected_states
        or not same_incarnation(current, route)
        or current.worker_state != route.worker_state
        or bool(current.delete_operation_id)
        or (
            proof.node_epoch is not None
            and (
                proof.activity_epoch is None
                or proof.activity_epoch <= route.activity_epoch
                or bool(route.node_epoch and route.node_epoch != proof.node_epoch)
                or bool(current.node_epoch and current.node_epoch != proof.node_epoch)
                or current.activity_epoch > proof.activity_epoch
                or (
                    (
                        current.activity_epoch == proof.activity_epoch
                        or getattr(current, "route_epoch", 1) > getattr(route, "route_epoch", 1)
                    )
                    and (current.state or "").lower() == "waking"
                    and proof.destination_state == "parked"
                )
            )
        )
    ):
        return None
    return replace(
        current,
        state=proof.destination_state,
        node_epoch=(
            current.node_epoch if proof.node_epoch is None else proof.node_epoch
        ),
        activity_epoch=(
            current.activity_epoch
            if proof.activity_epoch is None
            else proof.activity_epoch
        ),
        route_epoch=getattr(current, "route_epoch", 1) + 1,
        storage_schema=(
            current.storage_schema if storage_schema is None else storage_schema
        ),
        snapshot_manifest_digest=(
            current.snapshot_manifest_digest
            if snapshot_manifest_digest is None
            else snapshot_manifest_digest
        ),
        snapshot_repository=(
            current.snapshot_repository
            if snapshot_repository is None
            else snapshot_repository
        ),
        snapshot_tag=current.snapshot_tag if snapshot_tag is None else snapshot_tag,
        storage_snapshot=(
            current.storage_snapshot
            if storage_snapshot is None
            else dict(storage_snapshot)
        ),
        updated_at=updated_at,
    )


def plan_observed_route_updates(
    existing_by_id: dict[str, Any],
    observations: tuple[SandboxInventoryEntry, ...],
    *,
    node_id: str,
    job_id: str,
    node_url: str,
    observed_at: str,
    node_epoch: str,
    activity_epoch: int,
    route_with_inventory_snapshot: Any,
    route_update_is_current: Any,
) -> ObservedRouteUpdates:
    """Compute route writes, touch-only updates, and dependency records from inventory."""
    working = dict(existing_by_id)
    writes: list[Any] = []
    touched_ids: set[str] = set()
    accepted_ids: set[str] = set()
    stale_snapshot_routes: list[Any] = []
    dependencies: list[StorageDependencyWrite] = []
    unique_observations = len({item.sandbox_id for item in observations}) == len(
        observations
    )

    for item in observations:
        existing = working.get(item.sandbox_id)
        if existing is None:
            continue
        observed_state = item.route_state
        if observed_state is None:
            continue
        parked = observed_state == "parked"
        published_snapshot = bool(parked and item.storage_snapshot)
        validated_snapshot = None
        if published_snapshot:
            try:
                validated_snapshot = route_with_inventory_snapshot(existing, item)
            except ValueError:
                published_snapshot = False
        candidate = replace(
            existing,
            node_id=node_id,
            job_id=job_id,
            node_url=node_url,
            resources=(
                item.resources
                if item.resources != ResourceQuantity()
                else existing.resources
            ),
            state=observed_state,
            generation=item.generation,
            create_operation_id=item.operation_id,
            spec_hash=item.spec_hash,
            node_epoch=node_epoch,
            activity_epoch=max(0, activity_epoch),
            storage_schema=(
                validated_snapshot.storage_schema
                if published_snapshot
                else (existing.storage_schema if parked else "")
            ),
            snapshot_manifest_digest=(
                validated_snapshot.snapshot_manifest_digest
                if published_snapshot
                else (existing.snapshot_manifest_digest if parked else "")
            ),
            snapshot_repository=(
                validated_snapshot.snapshot_repository
                if published_snapshot
                else (existing.snapshot_repository if parked else "")
            ),
            snapshot_tag=(
                validated_snapshot.snapshot_tag
                if published_snapshot
                else (existing.snapshot_tag if parked else "")
            ),
            storage_snapshot=(
                dict(validated_snapshot.storage_snapshot)
                if published_snapshot
                else (dict(existing.storage_snapshot) if parked else {})
            ),
            updated_at=observed_at,
        )
        if candidate.generation != existing.generation:
            continue
        if not route_update_is_current(
            existing, candidate, allow_node_epoch_adoption=False
        ):
            continue
        if existing.snapshot_manifest_digest and (
            existing.snapshot_manifest_digest != candidate.snapshot_manifest_digest
            or existing.snapshot_repository != candidate.snapshot_repository
            or existing.snapshot_tag != candidate.snapshot_tag
        ):
            stale_snapshot_routes.append(existing)
        if (
            replace(
                candidate,
                activity_epoch=existing.activity_epoch,
                updated_at=existing.updated_at,
            )
            == existing
        ):
            touched_ids.add(candidate.sandbox_id)
        else:
            writes.append(candidate)
        working[candidate.sandbox_id] = candidate
        accepted_ids.add(candidate.sandbox_id)
        if item.storage_dependency is not None:
            dependency = item.storage_dependency
            if dependency:
                dependency = StorageSnapshotPublication.from_dict(dependency).to_dict()
            dependencies.append(
                StorageDependencyWrite(
                    sandbox_id=candidate.sandbox_id,
                    generation=candidate.generation,
                    publication=dependency if dependency else None,
                )
            )

    return ObservedRouteUpdates(
        writes=tuple(writes),
        touched_ids=frozenset(touched_ids),
        accepted_ids=frozenset(accepted_ids),
        stale_snapshot_routes=tuple(stale_snapshot_routes),
        storage_dependencies=tuple(dependencies),
        unique_observations=unique_observations,
    )


def classify_absent_node_routes(
    current_routes: Iterable[Any],
    *,
    reported_ids: set[str] | frozenset[str],
    inventory_complete: bool,
    node_epoch: str,
    activity_epoch: int,
    observed_at_dt: datetime | None,
    owner_loss_disposition: Any,
    recover_detached_value: Any,
) -> AbsentRoutePlan:
    """Classify routes absent from a node's inventory into detaches vs deletes."""
    detach: list[Any] = []
    delete: list[Any] = []
    clamped_activity = max(0, activity_epoch)
    for route in current_routes:
        if route.sandbox_id in reported_ids or not inventory_complete:
            continue
        if route.node_epoch and route.node_epoch != node_epoch:
            continue
        if (route.state or "unknown").lower() in {"creating", "unknown"}:
            continue
        if route.activity_epoch > clamped_activity:
            continue
        route_updated_at = parse_iso_datetime(route.updated_at) or parse_iso_datetime(
            route.created_at
        )
        if not (
            observed_at_dt is None
            or route_updated_at is None
            or route_updated_at <= observed_at_dt
        ):
            continue
        if owner_loss_disposition(route) is recover_detached_value:
            detach.append(route)
        else:
            delete.append(route)
    return AbsentRoutePlan(detach=tuple(detach), delete=tuple(delete))


def plan_node_epoch_retirement(
    routes: Iterable[Any],
    retired_node_epochs: Iterable[str],
    *,
    node_epoch: str,
    activity_epoch: int,
    inventory: Iterable[SandboxInventoryEntry] | None,
    observed_at: str,
    owner_loss_disposition: Any,
    terminal_delete_value: Any,
    recover_detached_value: Any,
) -> EpochRetirementPlan:
    """Settle routes owned by retired boot epochs of a worker."""
    retired = {str(epoch) for epoch in retired_node_epochs} - {"", node_epoch}
    if not node_epoch or not retired:
        return EpochRetirementPlan((), (), (), ())
    parked = {
        (item.sandbox_id, item.generation, item.operation_id, item.spec_hash)
        for item in inventory or ()
        if item.route_state == "parked"
    }
    pending_deletes: list[Any] = []
    readopted_routes: list[Any] = []
    detach_routes: list[Any] = []
    lost_routes: list[Any] = []
    clamped_activity = max(0, activity_epoch)

    for route in routes:
        if route is None or route.node_epoch not in retired:
            continue
        disposition = owner_loss_disposition(route)
        if disposition is terminal_delete_value:
            pending_deletes.append(route)
        elif (
            route.worker_state == "attached"
            and (
                route.sandbox_id,
                route.generation,
                route.create_operation_id,
                route.spec_hash,
            )
            in parked
        ):
            readopted_routes.append(
                replace(
                    route,
                    state="parked",
                    node_epoch=node_epoch,
                    activity_epoch=clamped_activity,
                    route_epoch=getattr(route, "route_epoch", 1) + 1,
                    updated_at=observed_at,
                )
            )
        elif disposition is recover_detached_value:
            detach_routes.append(route)
        else:
            lost_routes.append(route)

    return EpochRetirementPlan(
        pending_deletes=tuple(pending_deletes),
        readopted_routes=tuple(readopted_routes),
        detach_routes=tuple(detach_routes),
        lost_routes=tuple(lost_routes),
    )
