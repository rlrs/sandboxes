"""Route accounting and the reservation that wakes and migrations place under."""

from __future__ import annotations

from typing import Any

from ..capabilities import (
    DEDICATED_RESOURCES_CAPABILITY, DISK_QUOTA_CAPABILITY, ENVIRONMENT_CONTRACT_CAPABILITY,
    ENVIRONMENT_RAFS_CAPABILITY, ENVIRONMENT_ROOT_CAPABILITY, GPU_CAPABILITY,
    HIBERNATE_LOCAL_CAPABILITY, MANAGED_PRIMARY_CAPABILITY,
    MANAGED_PRIMARY_UNPARKABLE_CAPABILITY, STATIC_FILE_MANAGEMENT_CAPABILITY,
    gpu_model_capability,
)
from ..models import NodeHeartbeat, ResourceQuantity
from ..network_policy import SandboxNetworkPolicy
from ..placement_accounting import (
    PlacementRecord, node_available_resources,
)
from ..resource_admission import node_accepts_dynamic_request
from ..routing import RoutingStore
from ..telemetry import Telemetry
from ..wake_placement import (
    WakeCapacityRefreshRequired, WakePlacementStopped, WakeSnapshotPublicationRequired,
)


class Placement:
    """Committed route accounting and the placement transaction that wakes
    and migrations reserve under. One instance per server, shared by every
    request thread.
    """

    def __init__(self, routing_store: RoutingStore, *, telemetry: Telemetry) -> None:
        self.routing_store = routing_store
        self.telemetry = telemetry

    def routes(self) -> list[PlacementRecord]:
        return list(self.routing_store.placement_routes_readonly())

    def routes_for_node(self, heartbeat: NodeHeartbeat) -> list[PlacementRecord]:
        """Read fresh owner admission state."""

        return list(
            self.routing_store.sandbox_routes_matching_node_identity(
                node_id=heartbeat.node_id, job_id=heartbeat.job_id,
                node_url=heartbeat.node_url or "",
            )
        )

    def atomic(self, operation, *, worker_id=None):
        """Run a placement inside one routing transaction (see run_placement)."""
        with self.telemetry.span("gateway.placement.transaction"):
            return self.routing_store.run_placement(operation, worker_id=worker_id, outcomes=(
                WakePlacementStopped, WakeCapacityRefreshRequired, WakeSnapshotPublicationRequired,
            ))


def sandbox_required_capabilities(spec: dict[str, Any]) -> tuple[str, ...]:
    capabilities = []
    policy = SandboxNetworkPolicy.from_dict(spec.get("network_policy", {}))
    if policy.egress == "relay":
        capabilities.append(policy.capability)
    if bool(spec.get("parkable")):
        capabilities.extend((HIBERNATE_LOCAL_CAPABILITY, DISK_QUOTA_CAPABILITY))
    if bool(spec.get("managed_process")):
        capabilities.append(MANAGED_PRIMARY_CAPABILITY)
        if not bool(spec.get("parkable")):
            capabilities.append(MANAGED_PRIMARY_UNPARKABLE_CAPABILITY)
    filesystem = spec.get("filesystem") or {}
    security = spec.get("security") or {}
    if (
        spec.get("profile") == "linux_session"
        or spec.get("required_features")
        or spec.get("dns_servers")
        or security.get("supplementary_groups")
        or filesystem.get("shm_mb", 64) != 64
        or filesystem.get("workspace_storage") is not None
        or filesystem.get("management_helper", "shell") != "shell"
    ):
        capabilities.append(ENVIRONMENT_CONTRACT_CAPABILITY)
    if filesystem.get("management_helper") == "static":
        capabilities.append(STATIC_FILE_MANAGEMENT_CAPABILITY)
    if spec.get("environment_root"):
        # Chunk store M2: dispatched roots go to workers that honour them and
        # read RAFS, also for retries and moves, which re-read the route's spec.
        capabilities.extend((ENVIRONMENT_ROOT_CAPABILITY, ENVIRONMENT_RAFS_CAPABILITY))
    if spec.get("resource_class") == "dedicated":
        capabilities.append(DEDICATED_RESOURCES_CAPABILITY)
    gpu_raw = spec.get("gpu")
    if isinstance(gpu_raw, dict):
        capabilities.append(GPU_CAPABILITY)
        model = str(gpu_raw.get("model") or "").strip().lower()
        if model:
            capabilities.append(gpu_model_capability(model))
    return tuple(capabilities)


def node_can_fit(
    heartbeat: NodeHeartbeat,
    requested: ResourceQuantity,
    routes: list[PlacementRecord],
) -> bool:
    return node_can_fit_available(
        heartbeat,
        requested,
        node_available_resources(heartbeat, routes),
    )


def node_can_fit_available(
    heartbeat: NodeHeartbeat,
    requested: ResourceQuantity,
    available: ResourceQuantity,
) -> bool:
    return node_accepts_dynamic_request(heartbeat, requested, available)


def has_resource_values(resources: ResourceQuantity) -> bool:
    return resources.vcpu > 0 or resources.memory_mb > 0 or resources.disk_mb > 0
