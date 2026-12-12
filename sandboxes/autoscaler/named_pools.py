"""Multi-provider named-pool reconciliation for GPU and heterogeneous pools.

Each entry in ``DeploymentConfig.pools`` can target an independent
``ComputeProvider`` (for example, SDU UCloud B200/MIG container pods alongside
a Hetzner primary CPU fleet). This module keeps multi-pool orchestration clean
and isolated from the primary VM autoscaler cycle.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Mapping, Sequence
from uuid import uuid4

from ..deployment import NODE_LABEL, POOL_LABEL
from ..models import (
    NodeHeartbeat,
    ProviderInstance,
    SandboxDemand,
    SandboxNode,
    ScalePolicy,
    utc_now,
)
from ..pools import (
    PoolScalePlan,
    WorkerPoolConfig,
    evaluate_named_pool_scale,
    gpu_job_queue_demand,
    partition_pool_demands,
)
from ..providers.base import (
    ComputeProvider,
    InstanceCreateIntent,
    ProviderMutationResult,
)
from ..providers.ucloud.gpu_containers import (
    UCLOUD_GPU_CONTAINER_PROVIDER_KIND,
    UCloudGpuContainerProvider,
    UCloudGpuContainerSettings,
)


@dataclass(frozen=True)
class PoolReconcileOutcome:
    """Observable results of one named-pool reconcile cycle."""

    pool_name: str
    plan: PoolScalePlan
    created_ids: tuple[str, ...] = ()
    stopped_ids: tuple[str, ...] = ()
    drained_ids: tuple[str, ...] = ()
    active_job_ids: tuple[str, ...] = ()
    active_node_ids: tuple[str, ...] = ()
    error: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "poolName": self.pool_name,
            "scaleUpCount": self.plan.scale_up_count,
            "plannedStopJobIds": list(self.plan.stop_job_ids),
            "plannedDrainJobIds": list(self.plan.drain_job_ids),
            "plannedRetireJobIds": list(self.plan.retire_job_ids),
            "createdIds": list(self.created_ids),
            "stoppedIds": list(self.stopped_ids),
            "drainedIds": list(self.drained_ids),
            "activeJobIds": list(self.active_job_ids),
            "activeNodeIds": list(self.active_node_ids),
            "error": self.error,
        }


def provider_for_pool(
    pool: WorkerPoolConfig,
    *,
    deployment_id: str = "",
) -> ComputeProvider:
    """Construct the ``ComputeProvider`` configured for one named pool."""

    if pool.provider is None:
        raise ValueError(f"pool {pool.name!r} has no provider configured")
    if pool.provider.kind == UCLOUD_GPU_CONTAINER_PROVIDER_KIND:
        settings = UCloudGpuContainerSettings.from_provider(pool.provider)
        return UCloudGpuContainerProvider(
            settings,
            deployment_id=deployment_id,
            pool_name=pool.name,
        )
    from ..providers.loader import load_external_provider

    factory = load_external_provider(pool.provider.kind)
    return factory(pool.provider, deployment_id=deployment_id, pool_name=pool.name)


def _pair_instances_with_heartbeats(
    instances: Sequence[ProviderInstance],
    heartbeats: Mapping[str, NodeHeartbeat],
    *,
    now: datetime,
    heartbeat_ttl_seconds: int,
) -> list[SandboxNode]:
    by_job_id = {hb.job_id: hb for hb in heartbeats.values() if hb.job_id}
    by_node_id = {hb.node_id: hb for hb in heartbeats.values() if hb.node_id}
    nodes: list[SandboxNode] = []
    for inst in instances:
        hb = by_job_id.get(inst.id) or by_node_id.get(inst.name)
        nodes.append(
            SandboxNode(
                job=inst,
                heartbeat=hb,
                active_sandboxes=hb.active_sandboxes if hb is not None else 0,
                heartbeat_fresh=bool(
                    hb is not None and hb.is_fresh(now, heartbeat_ttl_seconds)
                ),
            )
        )
    return nodes


def _build_pool_create_intents(
    pool: WorkerPoolConfig,
    count: int,
    *,
    deployment_id: str,
    tunnel_proxy_base_url: str = "http://127.0.0.1:18091",
) -> list[InstanceCreateIntent]:
    intents: list[InstanceCreateIntent] = []
    base = tunnel_proxy_base_url.rstrip("/")
    for _ in range(max(0, count)):
        seed = uuid4().hex[:8]
        node_id = f"{pool.name}-{seed}"
        labels = {
            NODE_LABEL: "true",
            POOL_LABEL: pool.name,
        }
        if deployment_id:
            labels["ucloud-sandboxes/deployment"] = deployment_id
        intents.append(
            InstanceCreateIntent(
                role="sandbox",
                name=node_id,
                seed=seed,
                node_id=node_id,
                node_url=f"{base}/tunnel/{node_id}",
                labels=labels,
                product_id=pool.product_id or None,
                disk_gb=pool.disk_gb,
                pool=pool.name,
            )
        )
    return intents


def _pool_tunnel_proxy_base_url(pool: WorkerPoolConfig) -> str:
    if pool.provider is not None:
        raw = str(pool.provider.settings.get("tunnel_proxy_base_url") or "").strip()
        if raw:
            return raw
    return "http://127.0.0.1:18091"


def reconcile_named_pools(
    pools: Mapping[str, WorkerPoolConfig],
    *,
    providers: Mapping[str, ComputeProvider],
    heartbeats: Mapping[str, NodeHeartbeat],
    sandbox_demand: SandboxDemand,
    queued_gpu_jobs: Sequence[Mapping[str, Any]] = (),
    base_policy: ScalePolicy,
    deployment_id: str = "",
    drain_node: Callable[[str], Any] | None = None,
    execute: bool = True,
    provider_fence: Callable[[], None] | None = None,
    now: datetime | None = None,
) -> list[PoolReconcileOutcome]:
    """Reconcile all enabled named pools (both ``sandbox_node`` and ``gpu_job_worker``)."""

    ts = now or utc_now()
    enabled_pools = {name: pool for name, pool in pools.items() if pool.enabled}
    if not enabled_pools:
        return []

    _unmatched, sandbox_demands = partition_pool_demands(sandbox_demand, enabled_pools)
    job_demands = gpu_job_queue_demand(queued_gpu_jobs, enabled_pools, now=ts)

    outcomes: list[PoolReconcileOutcome] = []
    for name in sorted(enabled_pools):
        pool = enabled_pools[name]
        provider = providers.get(name)
        if provider is None:
            continue
        demand = (
            job_demands.get(name, SandboxDemand())
            if pool.mode == "gpu_job_worker"
            else sandbox_demands.get(name, SandboxDemand())
        )
        try:
            instances = provider.list_instances()
            nodes = _pair_instances_with_heartbeats(
                instances,
                heartbeats,
                now=ts,
                heartbeat_ttl_seconds=base_policy.heartbeat_ttl_seconds,
            )
            plan = evaluate_named_pool_scale(
                pool,
                nodes,
                demand,
                base_policy=base_policy,
                now=ts,
            )
            drained: list[str] = []
            stopped: list[str] = []
            created: list[str] = []

            if execute:
                if drain_node is not None and plan.drain_job_ids:
                    if provider_fence is not None:
                        provider_fence()
                    for job_id in plan.drain_job_ids:
                        drain_node(job_id)
                        drained.append(job_id)

                if plan.stop_job_ids:
                    if provider_fence is not None:
                        provider_fence()
                    stop_res: ProviderMutationResult = provider.terminate(
                        plan.stop_job_ids
                    )
                    if stop_res.status == "accepted":
                        stopped.extend(stop_res.instance_ids)

                if plan.scale_up_count > 0:
                    if provider_fence is not None:
                        provider_fence()
                    intents = _build_pool_create_intents(
                        pool,
                        plan.scale_up_count,
                        deployment_id=deployment_id,
                        tunnel_proxy_base_url=_pool_tunnel_proxy_base_url(pool),
                    )
                    req = provider.render_create_request(intents)
                    create_res: ProviderMutationResult = provider.create(req)
                    if create_res.status == "accepted":
                        created.extend(create_res.instance_ids)

            active_job_ids = tuple(
                sorted(node.job_id for node in nodes if not node.job.is_final)
            )
            active_node_ids = tuple(
                sorted(
                    node.heartbeat.node_id
                    for node in nodes
                    if node.heartbeat is not None and node.heartbeat_fresh
                )
            )
            outcomes.append(
                PoolReconcileOutcome(
                    pool_name=name,
                    plan=plan,
                    created_ids=tuple(created),
                    stopped_ids=tuple(stopped),
                    drained_ids=tuple(drained),
                    active_job_ids=active_job_ids,
                    active_node_ids=active_node_ids,
                )
            )
        except Exception as exc:
            outcomes.append(
                PoolReconcileOutcome(
                    pool_name=name,
                    plan=PoolScalePlan(
                        pool_name=name,
                        scale_up_count=0,
                        stop_job_ids=(),
                        drain_job_ids=(),
                        retire_job_ids=(),
                    ),
                    error=str(exc),
                )
            )
    return outcomes
