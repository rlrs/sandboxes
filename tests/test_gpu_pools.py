"""Unit and decision tests for GPU specs, placement, and multi-provider pools."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import random
import unittest

from sandboxes.capabilities import (
    CONTAINER_POD_CAPABILITY,
    GPU_CAPABILITY,
    GPU_ONLY_CAPABILITY,
    MANAGED_PRIMARY_CAPABILITY,
    MANAGED_PRIMARY_UNPARKABLE_CAPABILITY,
    SINGLE_USE_NODE_CAPABILITY,
    gpu_model_capability,
)
from sandboxes.config import DeploymentConfig
from sandboxes.deployment import (
    GPU_COUNT_LABEL,
    GPU_MODEL_LABEL,
    GPU_VRAM_MB_LABEL,
    MAX_SANDBOXES_LABEL,
    POOL_LABEL,
)
from sandboxes.gateway.placement import sandbox_required_capabilities
from sandboxes.models import (
    GpuCapacity,
    GpuSpec,
    InstancePhase,
    NodeHeartbeat,
    ProviderInstance,
    ResourceQuantity,
    SandboxDemand,
    SandboxInventoryEntry,
    SandboxNode,
    SandboxPlacementRequest,
    ScalePolicy,
)
from sandboxes.placement_choice import (
    FleetView,
    InflightOverlay,
    PlacementRequest,
    PowerOfKChooser,
    SandboxIncarnation,
    fit_count,
    node_fits,
)
from sandboxes.pools import (
    WorkerPoolConfig,
    evaluate_named_pool_scale,
    expiring_node_job_ids,
    gpu_job_queue_demand,
    partition_pool_demands,
    single_use_retire_job_ids,
)
from sandboxes.providers.base import InstanceCreateIntent, ProviderConfiguration
from sandboxes.routing import SandboxRoute
from sandboxes.sandbox import SandboxSpec, sandbox_spec_fingerprint

TEST_TIER = "unit"
NOW = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)


def _gpu_heartbeat(
    node_id: str,
    *,
    job_id: str = "job-gpu-1",
    model: str = "b200-mig-1g",
    gpu_count: int = 1,
    vram_mb: int = 20992,
    vcpu: float = 6.0,
    memory_mb: int = 36000,
    disk_mb: int = 128 * 1024,
    max_sandboxes: int = 1,
    single_use: bool = True,
    activity_epoch: int = 0,
    active_sandboxes: int = 0,
    inventory: tuple[SandboxInventoryEntry, ...] = (),
) -> NodeHeartbeat:
    caps = [
        "sandbox",
        GPU_CAPABILITY,
        GPU_ONLY_CAPABILITY,
        gpu_model_capability(model),
        CONTAINER_POD_CAPABILITY,
        MANAGED_PRIMARY_CAPABILITY,
        MANAGED_PRIMARY_UNPARKABLE_CAPABILITY,
    ]
    if single_use:
        caps.append(SINGLE_USE_NODE_CAPABILITY)
    return NodeHeartbeat(
        node_id=node_id,
        job_id=job_id,
        updated_at=NOW,
        received_at=NOW,
        active_sandboxes=active_sandboxes,
        node_url=f"http://127.0.0.1:18091/tunnel/{node_id}",
        capabilities=tuple(caps),
        total_resources=ResourceQuantity(vcpu=vcpu, memory_mb=memory_mb, disk_mb=disk_mb),
        resources_known=True,
        labels={
            POOL_LABEL: "ucloud-b200-mig",
            GPU_MODEL_LABEL: model,
            GPU_COUNT_LABEL: str(gpu_count),
            GPU_VRAM_MB_LABEL: str(vram_mb),
            MAX_SANDBOXES_LABEL: str(max_sandboxes),
        },
        activity_epoch=activity_epoch,
        inventory=inventory,
        inventory_complete=True,
    )


def _cpu_heartbeat(node_id: str = "cpu-1", job_id: str = "job-cpu-1") -> NodeHeartbeat:
    return NodeHeartbeat(
        node_id=node_id,
        job_id=job_id,
        updated_at=NOW,
        received_at=NOW,
        active_sandboxes=0,
        node_url="http://10.0.0.10:8090",
        capabilities=("sandbox", "disk-quota"),
        total_resources=ResourceQuantity(vcpu=16.0, memory_mb=32768, disk_mb=200 * 1024),
        resources_known=True,
    )


class GpuSpecAndCapabilitiesTests(unittest.TestCase):
    def test_gpu_spec_roundtrip_and_fingerprint_stability(self) -> None:
        base_spec = SandboxSpec.from_dict(
            {"id": "sbx-cpu", "image": "python:3.12-slim", "cpus": 2, "memory_mb": 2048}
        )
        base_spec.validate()
        self.assertNotIn("gpu", base_spec.to_dict())

        gpu_spec = SandboxSpec.from_dict(
            {
                "id": "sbx-gpu",
                "image": "pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime",
                "cpus": 4,
                "memory_mb": 16384,
                "managed_process": True,
                "gpu": {"model": "B200-MIG-1G", "count": 1, "min_vram_mb": 16000},
            }
        )
        gpu_spec.validate()
        self.assertEqual(gpu_spec.gpu, GpuSpec(model="b200-mig-1g", count=1, min_vram_mb=16000))
        self.assertEqual(
            gpu_spec.to_dict()["gpu"],
            {"model": "b200-mig-1g", "count": 1, "min_vram_mb": 16000},
        )
        self.assertNotEqual(sandbox_spec_fingerprint(base_spec), sandbox_spec_fingerprint(gpu_spec))

    def test_gpu_sandbox_rejects_parkable(self) -> None:
        spec = SandboxSpec.from_dict(
            {
                "id": "sbx-gpu-park",
                "image": "python:3.12-slim",
                "memory_mb": 4096,
                "disk_mb": 8192,
                "parkable": True,
                "gpu": {"model": "b200-mig-1g", "count": 1},
            }
        )
        with self.assertRaises(ValueError):
            spec.validate()

    def test_required_capabilities_for_gpu_and_unparkable_managed_process(self) -> None:
        spec = SandboxSpec.from_dict(
            {
                "id": "sbx-gpu-job",
                "image": "python:3.12-slim",
                "managed_process": True,
                "gpu": {"model": "b200-mig-1g", "count": 1},
            }
        )
        caps = sandbox_required_capabilities(spec.to_dict())
        self.assertIn(GPU_CAPABILITY, caps)
        self.assertIn(gpu_model_capability("b200-mig-1g"), caps)
        self.assertIn(MANAGED_PRIMARY_CAPABILITY, caps)
        self.assertIn(MANAGED_PRIMARY_UNPARKABLE_CAPABILITY, caps)


class GpuPlacementTests(unittest.TestCase):
    def test_cpu_sandbox_never_lands_on_gpu_only_node(self) -> None:
        gpu_node = _gpu_heartbeat("gpu-1")
        view = FleetView.ready([gpu_node], now=NOW, ttl_seconds=60)
        chooser = PowerOfKChooser(
            InflightOverlay(clock=lambda: 0.0),
            rng=random.Random(1),
            k=3,
            target_creates_per_node=2,
            api_processes=1,
        )
        cpu_spec = SandboxSpec.from_dict({"id": "cpu-1", "image": "python:3.12", "cpus": 1, "memory_mb": 1024})
        req = PlacementRequest(
            resources=cpu_spec.requested_resources(),
            capabilities=sandbox_required_capabilities(cpu_spec.to_dict()),
            spec=cpu_spec.to_dict(),
        )
        self.assertEqual(chooser.choose(view, req), ())

    def test_gpu_sandbox_matches_model_vram_and_slot_limit(self) -> None:
        mig_node = _gpu_heartbeat("gpu-mig", job_id="j-mig", model="b200-mig-1g", gpu_count=1, vram_mb=20992)
        full_node = _gpu_heartbeat(
            "gpu-full",
            job_id="j-full",
            model="b200",
            gpu_count=2,
            vram_mb=192000,
            vcpu=16.0,
            memory_mb=65536,
            max_sandboxes=2,
        )
        cpu_node = _cpu_heartbeat()
        view = FleetView.ready([cpu_node, mig_node, full_node], now=NOW, ttl_seconds=60)
        overlay = InflightOverlay(clock=lambda: 0.0)
        chooser = PowerOfKChooser(
            overlay,
            rng=random.Random(1),
            k=3,
            target_creates_per_node=2,
            api_processes=1,
        )

        mig_spec = SandboxSpec.from_dict(
            {
                "id": "sbx-mig",
                "image": "pytorch:latest",
                "cpus": 4,
                "memory_mb": 16384,
                "gpu": {"model": "b200-mig-1g", "count": 1},
            }
        )
        mig_req = PlacementRequest(
            resources=mig_spec.requested_resources(),
            capabilities=sandbox_required_capabilities(mig_spec.to_dict()),
            spec=mig_spec.to_dict(),
        )
        chosen = chooser.choose(view, mig_req)
        self.assertEqual([n.node_id for n in chosen], ["gpu-mig"])
        self.assertEqual(fit_count(mig_node, mig_req, [], 4), 1)

        # After an in-flight reservation fills the 1-sandbox MIG pod, a second create does not fit.
        overlay.reserve(mig_node, SandboxIncarnation("sbx-mig", 1, "a" * 64, "op-1"), mig_req)
        self.assertEqual(chooser.choose(view, mig_req), ())

        # Requesting min_vram_mb=80000 with no fixed model picks the 192 GB B200 node.
        big_spec = SandboxSpec.from_dict(
            {
                "id": "sbx-big",
                "image": "pytorch:latest",
                "cpus": 4,
                "memory_mb": 16384,
                "gpu": {"count": 1, "min_vram_mb": 80000},
            }
        )
        big_req = PlacementRequest(
            resources=big_spec.requested_resources(),
            capabilities=sandbox_required_capabilities(big_spec.to_dict()),
            spec=big_spec.to_dict(),
        )
        chosen_big = chooser.choose(view, big_req)
        self.assertEqual([n.node_id for n in chosen_big], ["gpu-full"])
        self.assertEqual(fit_count(full_node, big_req, [], 4), 2)

    def test_multi_gpu_route_accounting_prevents_overbooking(self) -> None:
        node = _gpu_heartbeat(
            "gpu-2x",
            job_id="j-2x",
            model="b200",
            gpu_count=2,
            vram_mb=192000,
            vcpu=32.0,
            memory_mb=128000,
            max_sandboxes=4,
        )
        existing = SandboxRoute(
            sandbox_id="sbx-1",
            node_id="gpu-2x",
            job_id="j-2x",
            node_url=node.node_url or "",
            resources=ResourceQuantity(vcpu=8.0, memory_mb=32000, disk_mb=1024),
            spec={"id": "sbx-1", "image": "img", "gpu": {"model": "b200", "count": 2}},
            state="running",
            created_at=NOW.isoformat(),
            updated_at=NOW.isoformat(),
            generation=1,
            create_operation_id="op-1",
            spec_hash="0" * 64,
        )
        self.assertFalse(
            node_fits(
                node,
                ResourceQuantity(vcpu=4.0, memory_mb=8000, disk_mb=1024),
                [existing],
                gpu=GpuSpec(model="b200", count=1),
            )
        )


class MultiProviderPoolConfigAndAutoscalerTests(unittest.TestCase):
    def sample_pools(self) -> dict[str, WorkerPoolConfig]:
        return {
            "ucloud-b200-mig": WorkerPoolConfig(
                name="ucloud-b200-mig",
                mode="sandbox_node",
                provider=ProviderConfiguration(kind="ucloud", scope_id="proj-gpu"),
                product_id="gpu-nvidia-b200-1-mig.1g",
                disk_gb=128,
                default_vcpu=6.0,
                default_memory_mb=36000,
                gpu=GpuCapacity(model="b200-mig-1g", count=1, vram_mb=20992),
                min_nodes=0,
                max_nodes=8,
                max_sandboxes_per_node=1,
                terminate_after_sandbox=True,
                scale_down_idle_seconds=60,
                pre_expiry_drain_seconds=300,
            ),
            "ucloud-b200-full": WorkerPoolConfig(
                name="ucloud-b200-full",
                mode="sandbox_node",
                provider=ProviderConfiguration(kind="ucloud", scope_id="proj-gpu"),
                product_id="gpu-nvidia-b200-1-gpu",
                disk_gb=512,
                default_vcpu=48.0,
                default_memory_mb=256000,
                gpu=GpuCapacity(model="b200", count=1, vram_mb=192000),
                min_nodes=0,
                max_nodes=4,
            ),
            "ucloud-b200-serverless": WorkerPoolConfig(
                name="ucloud-b200-serverless",
                mode="gpu_job_worker",
                provider=ProviderConfiguration(kind="ucloud", scope_id="proj-gpu"),
                product_id="gpu-nvidia-b200-1-mig.1g",
                gpu=GpuCapacity(model="b200-mig-1g", count=1, vram_mb=20992),
                min_nodes=0,
                max_nodes=4,
                terminate_after_sandbox=False,
            ),
        }

    def test_deployment_config_pools_roundtrip(self) -> None:
        base = DeploymentConfig.default("hetzner-proj").to_dict()
        base["pools"] = {
            "ucloud-b200-mig": {
                "enabled": True,
                "mode": "sandbox_node",
                "provider": {"kind": "ucloud", "scope_id": "proj-dfm"},
                "product_id": "gpu-nvidia-b200-1-mig.1g",
                "disk_gb": 128,
                "default_vcpu": 6.0,
                "default_memory_mb": 36000,
                "gpu": {"model": "b200-mig-1g", "count": 1, "vram_mb": 20992},
                "min_nodes": 0,
                "max_nodes": 8,
                "max_sandboxes_per_node": 1,
                "terminate_after_sandbox": True,
                "scale_down_idle_seconds": 60,
                "pre_expiry_drain_seconds": 300,
            }
        }
        parsed = DeploymentConfig.from_dict(base)
        self.assertIn("ucloud-b200-mig", parsed.pools)
        pool = parsed.pools["ucloud-b200-mig"]
        self.assertEqual(pool.provider.kind if pool.provider else None, "ucloud")
        self.assertIn(GPU_ONLY_CAPABILITY, pool.effective_capabilities)
        self.assertIn(SINGLE_USE_NODE_CAPABILITY, pool.effective_capabilities)
        # Round-trip back through from_dict cleanly
        reparsed = DeploymentConfig.from_dict(parsed.to_dict())
        self.assertEqual(reparsed.pools, parsed.pools)

    def test_gpu_demand_never_leaks_into_cpu_pools(self) -> None:
        pools = self.sample_pools()
        demand = SandboxDemand(
            pending_resources=ResourceQuantity(vcpu=14.0, memory_mb=32000, disk_mb=30000),
            pending_count=3,
            suppressed_pending_count=2,
            prepared_placement_requests=(
                SandboxPlacementRequest(resources=ResourceQuantity(vcpu=1), count=4, resource_class="dedicated"),
                SandboxPlacementRequest(resources=ResourceQuantity(vcpu=2), gpu=GpuSpec(model="unmatched")),
            ),
            oldest_pending_seconds=15,
            oldest_capacity_pending_seconds=15,
            placement_requests=(
                SandboxPlacementRequest(resources=ResourceQuantity(vcpu=2.0, memory_mb=4096, disk_mb=4096)),
                SandboxPlacementRequest(
                    resources=ResourceQuantity(vcpu=8.0, memory_mb=16384, disk_mb=16384),
                    resource_class="dedicated",
                ),
                SandboxPlacementRequest(
                    resources=ResourceQuantity(vcpu=4.0, memory_mb=11520, disk_mb=10000),
                    gpu=GpuSpec(model="b200-mig-1g", count=1), sandbox_id="pending-gpu",
                ),
            ),
        )
        split = partition_pool_demands(demand, pools)
        self.assertEqual(split.shared.pending_count, 1)
        self.assertEqual(split.dedicated.pending_count, 1)
        self.assertEqual(split.shared.suppressed_pending_count, 2)
        self.assertEqual(split.dedicated.suppressed_pending_count, 0)
        self.assertEqual(split.dedicated.prepared_resources.vcpu, 4)
        self.assertEqual(split.shared.prepared_resources, ResourceQuantity())
        by_pool = split.named
        self.assertEqual(by_pool["ucloud-b200-mig"].pending_count, 1)
        self.assertEqual(by_pool["ucloud-b200-mig"].placement_requests[0].sandbox_id, "pending-gpu")
        self.assertFalse(any(pool.prepared_placement_requests for pool in by_pool.values()))
        self.assertEqual(by_pool["ucloud-b200-full"].pending_count, 0)
        self.assertEqual(by_pool["ucloud-b200-serverless"].pending_count, 0)

    def test_pre_expiry_drain_and_single_use_retirement(self) -> None:
        pool = self.sample_pools()["ucloud-b200-mig"]
        expiring_job = ProviderInstance(
            id="job-expiring",
            name="gpu-exp",
            application_name="terminal-ubuntu",
            application_version="Sep2026",
            product_id="gpu-nvidia-b200-1-mig.1g",
            product_category="gpu-nvidia-b200",
            state="RUNNING",
            phase=InstancePhase.RUNNING,
            expires_at=NOW + timedelta(seconds=120),
        )
        used_job = ProviderInstance(
            id="job-used",
            name="gpu-used",
            application_name="terminal-ubuntu",
            application_version="Sep2026",
            product_id="gpu-nvidia-b200-1-mig.1g",
            product_category="gpu-nvidia-b200",
            state="RUNNING",
            phase=InstancePhase.RUNNING,
            expires_at=NOW + timedelta(hours=2),
        )
        nodes = [
            SandboxNode(
                job=expiring_job,
                heartbeat=_gpu_heartbeat("n-exp", job_id="job-expiring", active_sandboxes=1, activity_epoch=1),
                heartbeat_fresh=True,
                active_sandboxes=1,
            ),
            SandboxNode(
                job=used_job,
                heartbeat=_gpu_heartbeat("n-used", job_id="job-used", active_sandboxes=0, activity_epoch=1),
                heartbeat_fresh=True,
                active_sandboxes=0,
            ),
        ]
        self.assertEqual(expiring_node_job_ids(nodes, now=NOW, pre_expiry_drain_seconds=300), ("job-expiring",))
        self.assertEqual(single_use_retire_job_ids(nodes), ("job-used",))

        plan = evaluate_named_pool_scale(
            pool,
            nodes,
            SandboxDemand(
                pending_resources=ResourceQuantity(vcpu=4.0, memory_mb=8192, disk_mb=8192),
                pending_count=1,
                placement_requests=(
                    SandboxPlacementRequest(
                        resources=ResourceQuantity(vcpu=4.0, memory_mb=8192, disk_mb=8192),
                        gpu=GpuSpec(model="b200-mig-1g", count=1),
                    ),
                ),
            ),
            base_policy=ScalePolicy(),
            now=NOW,
        )
        self.assertEqual(plan.drain_job_ids, ("job-expiring",))
        self.assertEqual(plan.retire_job_ids, ("job-used",))
        self.assertIn("job-used", plan.stop_job_ids)
        self.assertEqual(plan.scale_up_count, 1)

    def test_gpu_job_queue_demand_routes_to_serverless_pool(self) -> None:
        pools = self.sample_pools()
        demands = gpu_job_queue_demand(
            [
                {"gpu_model": "b200-mig-1g", "gpu_count": 1, "created_at": (NOW - timedelta(seconds=42)).isoformat()},
                {"gpu_model": "b200-mig-1g", "gpu_count": 1, "created_at": (NOW - timedelta(seconds=10)).isoformat()},
            ],
            pools,
            now=NOW,
        )
        self.assertEqual(demands["ucloud-b200-serverless"].pending_count, 2)
        self.assertEqual(demands["ucloud-b200-serverless"].oldest_pending_seconds, 42)
        self.assertNotIn("ucloud-b200-mig", demands)

    def test_gpu_job_queue_demand_honors_explicit_pool_name(self) -> None:
        small = WorkerPoolConfig(
            name="pool-a",
            mode="gpu_job_worker",
            gpu=GpuCapacity(model="nvidia-b200", count=1, vram_mb=192000),
        )
        large = WorkerPoolConfig(
            name="pool-b",
            mode="gpu_job_worker",
            gpu=GpuCapacity(model="nvidia-b200", count=4, vram_mb=192000),
        )
        demands = gpu_job_queue_demand(
            [
                {
                    "pool_name": "pool-b",
                    "gpu_model": "nvidia-b200",
                    "gpu_count": 1,
                    "created_at": (NOW - timedelta(seconds=5)).isoformat(),
                }
            ],
            {"pool-a": small, "pool-b": large},
            now=NOW,
        )
        self.assertEqual(demands["pool-a"].pending_count, 0)
        self.assertEqual(demands["pool-b"].pending_count, 1)

    def test_single_sandbox_gpu_pool_advertises_dedicated_capability(self) -> None:
        pool = WorkerPoolConfig(
            name="ucloud-b200-mig",
            mode="sandbox_node",
            gpu=GpuCapacity(model="nvidia-b200-mig-1g", count=1, vram_mb=20992),
            max_sandboxes_per_node=1,
        )
        self.assertIn("dedicated-resources-v1", pool.effective_capabilities)
        req_caps = sandbox_required_capabilities(
            {
                "id": "sbx-ded-gpu",
                "image": "terminal-ubuntu",
                "resource_class": "dedicated",
                "gpu": {"model": "nvidia-b200-mig-1g", "count": 1},
            }
        )
        for cap in req_caps:
            self.assertIn(cap, pool.effective_capabilities)

    def test_instance_create_intent_carries_pool(self) -> None:
        intent = InstanceCreateIntent(
            seed="seed-1",
            role="sandbox",
            name="gpu-1",
            node_id="gpu-1",
            node_url="http://127.0.0.1:18091/tunnel/gpu-1",
            product_id="gpu-nvidia-b200-1-mig.1g",
            disk_gb=128,
            pool="ucloud-b200-mig",
        )
        self.assertEqual(intent.to_dict()["pool"], "ucloud-b200-mig")


if __name__ == "__main__":
    unittest.main()
