from __future__ import annotations

from dataclasses import dataclass, field, fields, replace
from datetime import datetime, timedelta
from enum import Enum
import json
import os
from pathlib import Path
import re
from threading import Lock
from typing import Any, Iterable, Mapping

from .models import (
    GpuSpec,
    ResourceQuantity,
    SandboxDemand,
    SandboxInventoryEntry,
    SandboxPlacementRequest,
    parse_iso_datetime,
    utc_now,
)
from .routing_transitions import (
    PROGRAM_STATE_RANK as _PROGRAM_STATE_RANK,
)
from .sandbox import OPERATION_ID_RE


_POSTGRES_ROUTING_STORES_GUARD = Lock()
_POSTGRES_ROUTING_STORES: dict[tuple[int, Path], Any] = {}
PENDING_DEMAND_TTL_SECONDS = 300
# The durable demand count is a signed 64-bit integer. This is a
# representation bound, not an admission limit; fleet policy governs capacity.
MAX_PREPARED_CAPACITY_COUNT = (1 << 63) - 1
PROGRAM_TERMINAL_RETENTION_SECONDS = 7 * 24 * 60 * 60
ROUTING_DESCRIPTOR_FORMAT = "ucloud-postgres-routing-v1"
_UNINITIALISED = (
    "routing authority is not initialised; run python -m sandboxes.shared_control "
    "migrate --routing-file ..."
)


class RoutingUnavailable(RuntimeError):
    """The routing authority cannot answer now; the gateway answers 503, retryable."""


def open_routing_store(path: Path):
    """Resolve the deployment's PostgreSQL routing authority, failing closed.

    ``path`` holds a small JSON descriptor naming the schema and DSN file,
    written by ``python -m sandboxes.shared_control migrate --routing-file``.
    Every gateway, autoscaler and GC reader resolves routing here, and each
    process reuses one store per descriptor.
    """
    path = Path(path)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        raise RoutingUnavailable(_UNINITIALISED) from None
    if not raw:
        raise RoutingUnavailable(_UNINITIALISED)
    try:
        descriptor = json.loads(raw)
        if descriptor.get('format') != ROUTING_DESCRIPTOR_FORMAT:
            raise ValueError('unrecognized routing authority')
        from .shared_control.routing_store import RoutingStore
        dsn_path = Path(descriptor['dsn_file'])
        if not dsn_path.is_absolute():
            raise ValueError('routing DSN file must be absolute')
        key = (os.getpid(),path.resolve())
        with _POSTGRES_ROUTING_STORES_GUARD:
            cached = _POSTGRES_ROUTING_STORES.get(key)
            if cached is not None:
                cached.validate_authority()
                return cached
            store = RoutingStore(path,dsn=dsn_path.read_text().strip(),schema=descriptor['schema'])
            try:
                store.check_schema()
                store.bind_authority()
            except BaseException:
                store.close()
                raise
            _POSTGRES_ROUTING_STORES[key] = store
            return store
    except Exception as exc:
        raise RoutingUnavailable('routing authority is unavailable or invalid') from exc


def close_routing_store(path: Path) -> None:
    """Close this process's store for ``path``, if open; the next open reconnects."""
    with _POSTGRES_ROUTING_STORES_GUARD:
        store = _POSTGRES_ROUTING_STORES.pop((os.getpid(), Path(path).resolve()), None)
    if store is not None:
        store.close()


SANDBOX_WORKER_STATES = ("attached", "detaching", "detached")


class SandboxRouteConflictError(RuntimeError):
    pass


_SPEC_HASH_RE = re.compile(r"[0-9a-f]{64}")


def _validate_sandbox_route_identity(route: "SandboxRoute") -> None:
    if (
        not route.sandbox_id
        or not route.node_id
        or not route.job_id
        or not route.node_url
    ):
        raise ValueError("sandbox route requires exact sandbox and node identity")
    if route.spec.get("id") != route.sandbox_id:
        raise ValueError("sandbox route spec must contain its exact id")
    if not route.state.strip():
        raise ValueError("sandbox route state is required")
    if not route.resources.is_valid:
        raise ValueError("sandbox route resources are invalid")
    if route.generation < 1:
        raise ValueError("sandbox route generation must be positive")
    if not OPERATION_ID_RE.fullmatch(route.create_operation_id):
        raise ValueError("sandbox route create_operation_id is invalid")
    if route.delete_operation_id and not OPERATION_ID_RE.fullmatch(
        route.delete_operation_id
    ):
        raise ValueError("sandbox route delete_operation_id is invalid")
    if not _SPEC_HASH_RE.fullmatch(route.spec_hash):
        raise ValueError("sandbox route spec_hash must be a lowercase SHA-256 digest")
    if route.activity_epoch < 0:
        raise ValueError("sandbox route activity_epoch must be non-negative")
    if route.worker_state not in SANDBOX_WORKER_STATES:
        raise ValueError(
            "sandbox route worker_state must be one of: "
            + ", ".join(SANDBOX_WORKER_STATES)
        )
    if route.worker_state != "attached" and not is_portable_parked_route(route):
        raise ValueError("a detaching or detached route must be a fully published park")


def _fields_dict(obj: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for f in fields(obj):
        val = getattr(obj, f.name)
        if hasattr(val, "to_dict"):
            out[f.name] = val.to_dict()
        elif isinstance(val, dict):
            out[f.name] = dict(val)
        else:
            out[f.name] = val
    return out


@dataclass(frozen=True)
class SandboxRoute:
    sandbox_id: str
    node_id: str
    job_id: str
    node_url: str
    resources: ResourceQuantity
    spec: dict[str, Any]
    state: str
    generation: int
    create_operation_id: str
    spec_hash: str
    delete_operation_id: str = ""
    node_epoch: str = ""
    activity_epoch: int = 0
    route_epoch: int = 1
    worker_state: str = "attached"
    storage_schema: str = ""
    snapshot_manifest_digest: str = ""
    snapshot_repository: str = ""
    snapshot_tag: str = ""
    storage_snapshot: dict[str, Any] = field(default_factory=dict)
    created_at: str = ""
    updated_at: str = ""

    def __post_init__(self) -> None:
        _validate_sandbox_route_identity(self)

    def to_dict(self) -> dict[str, Any]:
        return _fields_dict(self)


@dataclass(frozen=True)
class SandboxRouteAllocation:
    sandbox_id: str
    node_id: str
    job_id: str
    node_url: str
    resources: ResourceQuantity
    spec: dict[str, Any]
    node_epoch: str = ""
    activity_epoch: int = 0

    def __post_init__(self) -> None:
        if self.spec.get("id") != self.sandbox_id:
            raise ValueError("sandbox allocation spec must contain its exact id")
        if not self.node_id or not self.job_id or not self.node_url:
            raise ValueError("sandbox allocation requires exact node identity")
        if not self.resources.is_valid:
            raise ValueError("sandbox allocation resources are invalid")


@dataclass(frozen=True)
class CreateIntent:
    """One assignment, optionally replacing a definitively rejected incarnation."""
    allocation: SandboxRouteAllocation
    spec_hash: str
    operation_id: str
    previous: SandboxRoute | None = None


def is_portable_parked_route(route: SandboxRoute) -> bool:
    """Return whether a route is recoverable without its former node.

    A storage-native park is portable only after both its opaque descriptor and
    content-addressed Registry publication have reached the gateway. Merely
    observing the ``parked`` state is insufficient because publication may
    still be in progress.
    """

    from .storage_native_migration import SUPPORTED_STORAGE_NATIVE_MIGRATION_SCHEMAS

    return bool(
        (route.state or "unknown").lower() == "parked"
        and route.storage_schema in SUPPORTED_STORAGE_NATIVE_MIGRATION_SCHEMAS
        and route.storage_snapshot
        and route.snapshot_manifest_digest
        and route.snapshot_repository
        and route.snapshot_tag
    )


class SandboxOwnerLossDisposition(str, Enum):
    RECOVER_DETACHED = "recover_detached"
    TERMINAL_REPLACE = "terminal_replace"
    TERMINAL_DELETE = "terminal_delete"


def sandbox_owner_loss_disposition(
    route: SandboxRoute,
) -> SandboxOwnerLossDisposition:
    """Classify every route exactly once when its worker owner is lost."""

    if route.delete_operation_id:
        return SandboxOwnerLossDisposition.TERMINAL_DELETE
    if is_portable_parked_route(route):
        return SandboxOwnerLossDisposition.RECOVER_DETACHED
    return SandboxOwnerLossDisposition.TERMINAL_REPLACE


def route_with_inventory_snapshot(
    route: SandboxRoute,
    item: SandboxInventoryEntry,
) -> SandboxRoute:
    """Validate and attach a worker's complete portable snapshot descriptor."""

    if (
        item.sandbox_id != route.sandbox_id
        or item.generation != route.generation
        or item.operation_id != route.create_operation_id
        or item.spec_hash != route.spec_hash
    ):
        raise ValueError("inventory snapshot does not own its sandbox route")
    if item.state.strip().lower() != "parked":
        raise ValueError("only a parked inventory entry can publish a snapshot")

    # Keep the heavy descriptor parser out of routing module import startup and
    # avoid a module cycle through the sandbox/storage lifecycle modules.
    from .storage_native_migration import StorageNativeMigration

    snapshot = StorageNativeMigration.from_dict(item.storage_snapshot)
    if (
        snapshot.schema != item.storage_schema
        or snapshot.manifest.sandbox_id != route.sandbox_id
        or snapshot.manifest.sandbox_generation != route.generation
        or snapshot.manifest.create_operation_id != route.create_operation_id
        or snapshot.manifest.spec_sha256 != route.spec_hash
        or snapshot.reference.manifest_digest != item.snapshot_manifest_digest
        or snapshot.reference.repository != item.snapshot_repository
        or snapshot.reference.tag != item.snapshot_tag
    ):
        raise ValueError("inventory snapshot descriptor does not match its route")
    return replace(
        route,
        storage_schema=item.storage_schema,
        snapshot_manifest_digest=item.snapshot_manifest_digest,
        snapshot_repository=item.snapshot_repository,
        snapshot_tag=item.snapshot_tag,
        storage_snapshot=snapshot.to_dict(),
    )


def wake_pending_demand_id(sandbox_id: str) -> str:
    return f"__wake__:{sandbox_id}"


def cold_offload_fence(route: SandboxRoute) -> dict[str, object]:
    """Compact exact owner/snapshot observation for conditional maintenance."""
    return {name: getattr(route, name) for name in (
        "generation", "create_operation_id", "spec_hash", "node_id", "job_id",
        "node_epoch", "activity_epoch", "snapshot_manifest_digest",
    )}


def is_worker_detachable_parked_route(route: SandboxRoute) -> bool:
    """Return whether drain can publish and remove this worker incarnation."""

    return bool(
        route.worker_state in {"attached", "detaching"}
        and (route.state or "unknown").lower() == "parked"
        and not route.delete_operation_id
    )


@dataclass(frozen=True)
class ProgramRequestState:
    """Current phase projection for one relay request.

    Product ownership remains in the relay journal and sandbox route. This
    projection is durable so relay fencing, cold offload and metrics never need
    to reconstruct current program phases by scanning metric history.
    """

    request_id: str
    rollout_id: str
    sandbox_id: str
    sandbox_generation: int
    state: str
    resources: ResourceQuantity
    accepted_at: str = ""
    parked_at: str = ""
    response_ready_at: str = ""
    wake_started_at: str = ""
    wake_completed_at: str = ""
    updated_at: str = ""
    last_error: str = ""

    @property
    def is_terminal(self) -> bool:
        return self.state == "terminal"

    def to_dict(self) -> dict[str, Any]:
        return _fields_dict(self)


@dataclass(frozen=True)
class ExecRoute:
    session_id: str
    sandbox_id: str
    node_id: str
    job_id: str
    node_url: str
    created_at: str = ""
    updated_at: str = ""

    def __post_init__(self) -> None:
        identity = (
            self.session_id,
            self.sandbox_id,
            self.node_id,
            self.job_id,
            self.node_url,
        )
        if any(
            not isinstance(value, str) or not value or value != value.strip()
            for value in identity
        ):
            raise ValueError("exec route requires exact session and worker identity")

    def to_dict(self) -> dict[str, Any]:
        return _fields_dict(self)


class _ExpiringDemand:
    created_at: str
    updated_at: str

    def is_expired(
        self,
        now: datetime,
        *,
        ttl_seconds: int = PENDING_DEMAND_TTL_SECONDS,
    ) -> bool:
        reference = parse_iso_datetime(self.updated_at) or parse_iso_datetime(
            self.created_at
        )
        if reference is None:
            return False
        return reference + timedelta(seconds=max(1, ttl_seconds)) <= now

    def expires_at(
        self,
        *,
        ttl_seconds: int = PENDING_DEMAND_TTL_SECONDS,
    ) -> str:
        reference = parse_iso_datetime(self.updated_at) or parse_iso_datetime(
            self.created_at
        )
        if reference is None:
            return ""
        return (reference + timedelta(seconds=max(1, ttl_seconds))).isoformat()


@dataclass(frozen=True)
class PendingSandboxDemand(_ExpiringDemand):
    sandbox_id: str
    resources: ResourceQuantity
    created_at: str
    updated_at: str
    attempts: int = 1
    generation: int = 0
    operation_id: str = ""
    spec_hash: str = ""
    failure_reason: str = ""
    resource_class: str = "shared"
    gpu: GpuSpec | None = None

    @property
    def is_capacity_demand(self) -> bool:
        """Whether another schedulable node can resolve this pending request.

        Image and registry-reference failures happen after placement selected a
        node with sufficient hard resources.  Treating those failures as
        capacity demand creates a positive feedback loop: a pull failure asks
        for a VM, the VM clears the signal, and the retried pull asks for
        another VM.  Keep the durable record for retry identity and operator
        diagnostics, but do not let it scale the fleet.
        """

        reason = self.failure_reason.strip().lower()
        return not (
            reason.startswith("image_pull_http_")
            or reason == "registry_lease_unavailable"
            or reason
            in {"wake_snapshot_publication_pending", "wake_storage_recovery_required"}
        )

    def to_dict(self) -> dict[str, Any]:
        payload = _fields_dict(self)
        payload["capacity_demand"] = self.is_capacity_demand
        if self.resource_class == "shared":
            payload.pop("resource_class", None)
        if self.gpu is None:
            payload.pop("gpu", None)
        expires_at = self.expires_at()
        if expires_at:
            payload["expires_at"] = expires_at
        return payload


@dataclass(frozen=True)
class PendingImageBuildDemand(_ExpiringDemand):
    image_id: str
    tag: str
    created_at: str
    updated_at: str
    attempts: int = 1

    def to_dict(self) -> dict[str, Any]:
        payload = _fields_dict(self)
        expires_at = self.expires_at()
        if expires_at:
            payload["expires_at"] = expires_at
        return payload


@dataclass(frozen=True)
class PreparedCapacityDemand:
    prepare_id: str
    resources: ResourceQuantity
    count: int
    created_at: str
    updated_at: str
    expires_at: str
    image: str = ""

    def __post_init__(self) -> None:
        if isinstance(self.count, bool) or not isinstance(self.count, int):
            raise ValueError("prepared capacity count must be an integer")
        if not 1 <= self.count <= MAX_PREPARED_CAPACITY_COUNT:
            raise ValueError(
                "prepared capacity count must be between 1 and "
                f"{MAX_PREPARED_CAPACITY_COUNT}"
            )

    @property
    def total_resources(self) -> ResourceQuantity:
        return self.resources.scaled(cpu=self.count, memory=self.count, disk=self.count)

    def is_expired(self, now: datetime) -> bool:
        expires_at = parse_iso_datetime(self.expires_at)
        return expires_at is not None and expires_at <= now

    def to_dict(self) -> dict[str, Any]:
        return {**_fields_dict(self), "total_resources": self.total_resources.to_dict()}


@dataclass(frozen=True)
class PreparedBuilderDemand:
    prepare_id: str
    count: int
    created_at: str
    updated_at: str
    expires_at: str

    def is_expired(self, now: datetime) -> bool:
        expires_at = parse_iso_datetime(self.expires_at)
        return expires_at is not None and expires_at <= now

    def to_dict(self) -> dict[str, Any]:
        return _fields_dict(self)


@dataclass(frozen=True)
class RoutingState:
    sandboxes: dict[str, SandboxRoute]
    pending: dict[str, PendingSandboxDemand]
    image_builds: dict[str, PendingImageBuildDemand]
    prepared: dict[str, PreparedCapacityDemand] = field(default_factory=dict)
    prepared_builders: dict[str, PreparedBuilderDemand] = field(default_factory=dict)


# sandbox_losses.reason: why the worker incarnation ended. Every loss answers
# error_code node_lost; "node_lost" itself means the cause was not recorded.
REBOOTED_LOSS_REASON = "rebooted"


@dataclass(frozen=True)
class NodeEpochRetirement:
    lost: tuple[SandboxRoute, ...]  # Their caller releases the references.
    # Recorded deletes: the worker registration survives a reboot, so the
    # intent stays to be delivered, never dropped.
    pending_deletes: tuple[SandboxRoute, ...]


class PlacementCommandRejected(ValueError):
    """A durable placement claim no longer authorizes this incarnation."""


class SandboxGroupDeletedError(RuntimeError):
    """The group was deleted; none of its members may be placed again."""


@dataclass(frozen=True)
class SandboxGroup:
    """C3.2: a group create's resolved member spec (no id) and its members
    the group confirmed, so a replay never recreates one deleted since."""

    group_id: str
    request_hash: str
    spec: dict[str, Any]
    count: int
    state: str = "active"
    placed: frozenset[str] = frozenset()

    def member_ids(self) -> list[str]:
        return [f"{self.group_id}-{index:04d}" for index in range(self.count)]



def __getattr__(name: str) -> Any:
    if name == "RoutingStore":
        from .shared_control.routing_store import RoutingStore

        return RoutingStore
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def route_update_is_current(
    existing: SandboxRoute,
    candidate: SandboxRoute,
    *,
    allow_node_epoch_adoption: bool = True,
) -> bool:
    if not _same_sandbox_route_incarnation(existing, candidate):
        return False
    # Exact incarnation identity on the same assigned node proves that the
    # route belongs to the new guest boot. Activity counters are boot-scoped
    # and cannot be compared across that boundary, so permit epoch adoption.
    if candidate.node_epoch and candidate.node_epoch != existing.node_epoch:
        return allow_node_epoch_adoption
    if existing.node_epoch == candidate.node_epoch:
        if candidate.activity_epoch < existing.activity_epoch:
            return False
        # A same-epoch "parked" heartbeat was captured at or before the state
        # Gateway already observed; never let it regress an in-flight "waking"
        # route back to "parked" (which would allow a reboot-retirement race
        # to detach and migrate an already-waking sandbox — P1 split-brain).
        if (
            candidate.activity_epoch == existing.activity_epoch
            and (existing.state or "").lower() == "waking"
            and (candidate.state or "").lower() == "parked"
        ):
            return False
    return True


def _same_sandbox_route_incarnation(
    existing: SandboxRoute,
    candidate: SandboxRoute,
) -> bool:
    return bool(
        existing.sandbox_id == candidate.sandbox_id
        and existing.generation == candidate.generation
        and existing.create_operation_id == candidate.create_operation_id
        and existing.spec_hash == candidate.spec_hash
        and existing.node_id == candidate.node_id
        and existing.job_id == candidate.job_id
        and _normalized_route_node_url(existing.node_url)
        == _normalized_route_node_url(candidate.node_url)
    )


def _normalized_route_node_url(node_url: str) -> str:
    return node_url.strip().rstrip("/")


def _object(value: object) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _route_image(route: SandboxRoute | None) -> str:
    if route is None or not isinstance(route.spec, dict):
        return ""
    return str(route.spec.get("image") or "").strip()


def _build_sandbox_demand(
    pending_items: Iterable[PendingSandboxDemand],
    prepared_items: Iterable[PreparedCapacityDemand],
    *,
    lookup_route: Any,
    now: datetime,
    include_owner_image: bool = True,
) -> SandboxDemand:
    pending_total = ResourceQuantity()
    suppressed_pending_total = ResourceQuantity()
    pending_count = 0
    suppressed_pending_count = 0
    placement_requests: list[SandboxPlacementRequest] = []
    prepared_placement_requests: list[SandboxPlacementRequest] = []
    oldest_pending_seconds = 0
    for item in pending_items:
        if item.is_expired(now):
            continue
        if not item.is_capacity_demand:
            suppressed_pending_total = suppressed_pending_total + item.resources
            suppressed_pending_count += 1
            continue
        pending_total = pending_total + item.resources
        pending_count += 1
        excluded_job_ids: tuple[str, ...] = ()
        owner_id = item.sandbox_id
        owner: SandboxRoute | None = None
        for prefix in ("__migration__:", "__wake__:"):
            if item.sandbox_id.startswith(prefix):
                owner_id = item.sandbox_id[len(prefix) :]
                owner = lookup_route(owner_id)
                if owner is not None and owner.job_id:
                    excluded_job_ids = (owner.job_id,)
                break
        if include_owner_image and owner is None:
            owner = lookup_route(owner_id)
        placement_requests.append(
            SandboxPlacementRequest(
                resources=item.resources,
                sandbox_id=item.sandbox_id,
                excluded_job_ids=excluded_job_ids,
                image=_route_image(owner) if include_owner_image else "",
                resource_class=item.resource_class,
                gpu=item.gpu,
            )
        )
        created_at = parse_iso_datetime(item.created_at)
        if created_at is not None:
            oldest_pending_seconds = max(oldest_pending_seconds, int((now - created_at).total_seconds()))
    oldest_capacity_pending_seconds = max(0, oldest_pending_seconds)
    for item in prepared_items:
        if item.is_expired(now):
            continue
        prepared_placement_requests.append(
            SandboxPlacementRequest(resources=item.resources, count=item.count, image=item.image)
        )
        created_at = parse_iso_datetime(item.created_at)
        if created_at is not None:
            oldest_pending_seconds = max(oldest_pending_seconds, int((now - created_at).total_seconds()))
    return SandboxDemand(
        pending_resources=pending_total,
        suppressed_pending_resources=suppressed_pending_total,
        pending_count=pending_count,
        suppressed_pending_count=suppressed_pending_count,
        oldest_pending_seconds=max(0, oldest_pending_seconds),
        oldest_capacity_pending_seconds=oldest_capacity_pending_seconds,
        placement_requests=tuple(placement_requests),
        prepared_placement_requests=tuple(prepared_placement_requests),
    )


def sandbox_demand_from_routing_state(
    state: RoutingState,
    *,
    now: datetime | None = None,
) -> SandboxDemand:
    return _build_sandbox_demand(
        state.pending.values(),
        state.prepared.values(),
        lookup_route=state.sandboxes.get,
        now=now or utc_now(),
        include_owner_image=True,
    )


def _resources_json(resources: ResourceQuantity) -> str:
    normalized = ResourceQuantity.from_dict(resources.to_dict())
    return json.dumps(normalized.to_dict(), sort_keys=True, separators=(",", ":"))


def _resources_from_json(raw: object) -> ResourceQuantity:
    if not isinstance(raw, str):
        return ResourceQuantity()
    try:
        return ResourceQuantity.from_dict(json.loads(raw))
    except json.JSONDecodeError:
        return ResourceQuantity()


def _object_json(raw: dict[str, Any]) -> str:
    return json.dumps(raw, sort_keys=True, separators=(",", ":"))


def _sandbox_route_from_row(row: Mapping[str, Any]) -> SandboxRoute:
    try:
        values = dict(row)
        values["resources"] = ResourceQuantity.from_dict(
            json.loads(values.pop("resources_json"))
        )
        values["spec"] = json.loads(values.pop("spec_json"))
        values["storage_snapshot"] = json.loads(values.pop("storage_snapshot_json"))
        if not isinstance(values["spec"], dict) or not isinstance(
            values["storage_snapshot"], dict
        ):
            raise ValueError("route JSON fields must be objects")
        return SandboxRoute(**values)
    except (
        AttributeError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ) as exc:
        raise RoutingUnavailable("invalid sandbox route row") from exc


def _program_request_from_row(row: Mapping[str, Any]) -> ProgramRequestState:
    state = str(row["state"])
    if state not in _PROGRAM_STATE_RANK:
        state = "terminal"
    return ProgramRequestState(
        request_id=str(row["request_id"]),
        rollout_id=str(row["rollout_id"]),
        sandbox_id=str(row["sandbox_id"]),
        sandbox_generation=max(0, int(row["sandbox_generation"])),
        state=state,
        resources=_resources_from_json(row["resources_json"]),
        accepted_at=str(row["accepted_at"] or ""),
        parked_at=str(row["parked_at"] or ""),
        response_ready_at=str(row["response_ready_at"] or ""),
        wake_started_at=str(row["wake_started_at"] or ""),
        wake_completed_at=str(row["wake_completed_at"] or ""),
        updated_at=str(row["updated_at"] or ""),
        last_error=str(row["last_error"] or ""),
    )


def _pending_from_row(row: Mapping[str, Any]) -> PendingSandboxDemand:
    return PendingSandboxDemand(
        sandbox_id=str(row["sandbox_id"]),
        resources=_resources_from_json(row["resources_json"]),
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
        attempts=max(1, int(row["attempts"])),
        generation=max(0, int(row["generation"])),
        operation_id=str(row["operation_id"]),
        spec_hash=str(row["spec_hash"]),
        failure_reason=str(row["failure_reason"]),
        resource_class=str(row["resource_class"] or "shared")
        if "resource_class" in row
        else "shared",
        gpu=_pending_gpu_from_row(row),
    )


def _pending_gpu_from_row(row: Mapping[str, Any]) -> GpuSpec | None:
    if "gpu_json" not in row:
        return None
    raw = str(row["gpu_json"] or "").strip()
    if not raw:
        return None
    try:
        return GpuSpec.from_dict(json.loads(raw))
    except (json.JSONDecodeError, ValueError):
        return None


def _image_build_from_row(row: Mapping[str, Any]) -> PendingImageBuildDemand:
    return PendingImageBuildDemand(
        image_id=str(row["image_id"]),
        tag=str(row["tag"]),
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
        attempts=max(1, int(row["attempts"])),
    )


def _prepared_from_row(row: Mapping[str, Any]) -> PreparedCapacityDemand:
    return PreparedCapacityDemand(
        prepare_id=str(row["prepare_id"]),
        resources=_resources_from_json(row["resources_json"]),
        count=int(row["count"]),
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
        expires_at=str(row["expires_at"]),
        image=str(row["image"] or ""),
    )


def _prepared_builder_from_row(row: Mapping[str, Any]) -> PreparedBuilderDemand:
    return PreparedBuilderDemand(
        prepare_id=str(row["prepare_id"]),
        count=max(1, int(row["count"])),
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
        expires_at=str(row["expires_at"]),
    )

