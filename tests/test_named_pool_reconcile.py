"""Unit tests for gateway /v1/gpu-jobs routes, auth scoping, and named-pool reconcile."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from http import HTTPStatus
import unittest
from typing import Any

from sandboxes.autoscaler.named_pools import provider_for_pool, reconcile_named_pools
from sandboxes.capabilities import (
    GPU_CAPABILITY,
    GPU_ONLY_CAPABILITY,
    SINGLE_USE_NODE_CAPABILITY,
    gpu_model_capability,
)
from sandboxes.deployment import (
    GPU_COUNT_LABEL,
    GPU_MODEL_LABEL,
    GPU_VRAM_MB_LABEL,
    POOL_LABEL,
)
from sandboxes.gateway.asgi import GatewayExchange, _finish_exchange, _register_gpu_job_routes
from sandboxes.gateway.auth import is_sdk_api_request
from sandboxes.gpu_jobs import GpuJobService, PrefixArtifactUrlSigner
from tests.support import postgres_gpu_job_store, requires_postgres
from sandboxes.models import (
    GpuCapacity,
    GpuSpec,
    InstancePhase,
    NodeHeartbeat,
    ProviderInstance,
    ResourceQuantity,
    SandboxDemand,
    SandboxPlacementRequest,
    ScalePolicy,
)
from sandboxes.pools import WorkerPoolConfig
from sandboxes.providers.base import InstanceCreateIntent, ProviderMutationResult
from sandboxes.providers.ucloud.gpu_containers import (
    UCloudGpuContainerProvider,
    UCloudGpuContainerSettings,
)

TEST_TIER = "unit"
NOW = datetime(2026, 12, 12, 14, 0, 0, tzinfo=timezone.utc)


class _FakePoolProvider:
    kind = "ucloud_gpu_container"

    def __init__(self, instances: list[ProviderInstance] | None = None) -> None:
        self.instances = list(instances or [])
        self.created_requests: list[dict[str, Any]] = []
        self.terminated: list[tuple[str, ...]] = []
        self._next_id = 100

    def list_instances(self) -> list[ProviderInstance]:
        return list(self.instances)

    def render_create_request(self, intents: list[InstanceCreateIntent]) -> dict[str, Any]:
        return {
            "items": [
                {"name": i.name, "pool": i.pool, "node_url": i.node_url}
                for i in intents
            ]
        }

    def create(self, request: dict[str, Any]) -> ProviderMutationResult:
        self.created_requests.append(request)
        ids = []
        for _ in request["items"]:
            self._next_id += 1
            ids.append(f"gpu-job-{self._next_id}")
        return ProviderMutationResult(status="accepted", instance_ids=tuple(ids))

    def terminate(self, instance_ids: tuple[str, ...]) -> ProviderMutationResult:
        self.terminated.append(instance_ids)
        return ProviderMutationResult(status="accepted", instance_ids=instance_ids)


class GpuJobsGatewayRoutesAndAuthTests(unittest.TestCase):
    def test_sdk_vs_op_route_authorization(self) -> None:
        # Public SDK routes
        self.assertTrue(is_sdk_api_request("POST", "/v1/gpu-jobs"))
        self.assertTrue(is_sdk_api_request("GET", "/v1/gpu-jobs/gpujob-1"))
        self.assertTrue(is_sdk_api_request("GET", "/v1/gpu-jobs/gpujob-1/events"))
        self.assertTrue(is_sdk_api_request("POST", "/v1/gpu-jobs/gpujob-1/cancel"))

        # Worker/operator routes must NOT be exposed to the public SDK token
        self.assertFalse(is_sdk_api_request("POST", "/v1/gpu-jobs:claim"))
        self.assertFalse(is_sdk_api_request("POST", "/v1/gpu-jobs/gpujob-1/heartbeat"))
        self.assertFalse(is_sdk_api_request("POST", "/v1/gpu-jobs/gpujob-1/events"))
        self.assertFalse(is_sdk_api_request("POST", "/v1/gpu-jobs/gpujob-1/commit"))
        self.assertFalse(is_sdk_api_request("GET", "/v1/gpu-jobs/queue"))

    @requires_postgres
    def test_route_dispatcher_full_lifecycle(self) -> None:
        import io
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        svc = GpuJobService(
            postgres_gpu_job_store(self, deployment_id="dep-1"),
            signer=PrefixArtifactUrlSigner("https://artifacts.example.test"),
            clock=lambda: NOW,
        )
        app = FastAPI()

        async def _run(request, action, **_kwargs):
            body = await request.body()
            ex = GatewayExchange(
                method=request.method,
                path=str(request.url.path) + (f"?{request.url.query}" if request.url.query else ""),
                headers=request.headers,
                rfile=io.BytesIO(body),
            )
            ex.gpu_jobs_service = svc  # type: ignore[attr-defined]
            action(ex)
            return await _finish_exchange(ex, server=None, trace_id=None)  # type: ignore[arg-type]

        _register_gpu_job_routes(app, _run)
        client = TestClient(app)

        # Non-matching route returns 404.
        self.assertEqual(client.get("/v1/sandboxes").status_code, HTTPStatus.NOT_FOUND)

        # Empty claim returns 204 No Content.
        resp = client.post("/v1/gpu-jobs:claim", json={"worker_id": "w-1"})
        self.assertEqual(resp.status_code, HTTPStatus.NO_CONTENT)
        self.assertEqual(resp.content, b"")

        # Submit -> claim -> append event -> read events -> commit -> get.
        resp = client.post(
            "/v1/gpu-jobs",
            json={
                "command": ["python", "run.py"],
                "gpu": {"model": "nvidia-b200-mig-1g", "count": 1},
                "pool": "ucloud-mig",
                "has_input_archive": True,
            },
        )
        self.assertEqual(resp.status_code, HTTPStatus.CREATED)
        job_id = resp.json()["job_id"]

        resp = client.get("/v1/gpu-jobs/queue")
        self.assertEqual(resp.status_code, HTTPStatus.OK)
        self.assertEqual(len(resp.json()["queued_jobs"]), 1)

        resp = client.post(
            "/v1/gpu-jobs:claim",
            json={
                "worker_id": "w-1",
                "pool": "ucloud-mig",
                "gpu_model": "nvidia-b200-mig-1g",
                "gpu_count": 1,
                "gpu_vram_mb": 20992,
            },
        )
        self.assertEqual(resp.status_code, HTTPStatus.OK)
        lease = resp.json()["job"]["lease_token"]

        resp = client.post(
            f"/v1/gpu-jobs/{job_id}/events",
            json={"worker_id": "w-1", "lease_token": lease, "stream": "stdout", "data": "ok\n"},
        )
        self.assertEqual(resp.status_code, HTTPStatus.OK)

        resp = client.get(f"/v1/gpu-jobs/{job_id}/events?after=0")
        self.assertEqual(resp.status_code, HTTPStatus.OK)
        self.assertEqual([e["data"] for e in resp.json()["events"]], ["ok\n"])

        # Wrong lease returns 409 conflict.
        resp = client.post(
            f"/v1/gpu-jobs/{job_id}/commit",
            json={"worker_id": "w-1", "lease_token": "stale", "status": "succeeded", "exit_code": 0},
        )
        self.assertEqual(resp.status_code, HTTPStatus.CONFLICT)
        self.assertEqual(resp.json()["error_code"], "gpu_job_lease_mismatch")

        resp = client.post(
            f"/v1/gpu-jobs/{job_id}/commit",
            json={
                "worker_id": "w-1",
                "lease_token": lease,
                "status": "succeeded",
                "exit_code": 0,
                "output_uploaded": True,
            },
        )
        self.assertEqual(resp.status_code, HTTPStatus.OK)
        done = resp.json()
        self.assertEqual(done["state"], "succeeded")
        self.assertIn("output.tar.gz?op=get", done["output_download_url"])


class NamedPoolReconcilerTests(unittest.TestCase):
    def test_provider_factory_constructs_ucloud_gpu_container_provider(self) -> None:
        settings = UCloudGpuContainerSettings(
            project_id="proj-gpu-1",
            product_id="gpu-nvidia-b200-1-mig.1g",
        )
        pool = WorkerPoolConfig(
            name="ucloud-mig",
            mode="sandbox_node",
            provider=settings.to_provider(),
            gpu=GpuCapacity(model="nvidia-b200-mig-1g", count=1, vram_mb=20992),
        )
        provider = provider_for_pool(pool, deployment_id="dep-1")
        self.assertIsInstance(provider, UCloudGpuContainerProvider)

    def test_reconcile_scales_up_drains_expiring_and_retires_single_use(self) -> None:
        mig_pool = WorkerPoolConfig(
            name="ucloud-mig",
            mode="sandbox_node",
            gpu=GpuCapacity(model="nvidia-b200-mig-1g", count=1, vram_mb=20992),
            min_nodes=0,
            max_nodes=4,
            terminate_after_sandbox=True,
            pre_expiry_drain_seconds=300,
        )
        serverless_pool = WorkerPoolConfig(
            name="ucloud-serverless",
            mode="gpu_job_worker",
            gpu=GpuCapacity(model="nvidia-b200-mig-1g", count=1, vram_mb=20992),
            min_nodes=0,
            max_nodes=4,
            terminate_after_sandbox=False,
        )

        expiring_inst = ProviderInstance(
            id="job-expiring",
            name="ucloud-mig-exp",
            application_name="terminal-ubuntu",
            application_version="Sep2026",
            product_id="gpu-nvidia-b200-1-mig.1g",
            product_category="gpu-nvidia-b200",
            state="RUNNING",
            phase=InstancePhase.RUNNING,
            expires_at=NOW + timedelta(seconds=120),
        )
        spent_inst = ProviderInstance(
            id="job-spent",
            name="ucloud-mig-spent",
            application_name="terminal-ubuntu",
            application_version="Sep2026",
            product_id="gpu-nvidia-b200-1-mig.1g",
            product_category="gpu-nvidia-b200",
            state="RUNNING",
            phase=InstancePhase.RUNNING,
            expires_at=NOW + timedelta(hours=1),
        )
        heartbeats = {
            "ucloud-mig-spent": NodeHeartbeat(
                node_id="ucloud-mig-spent",
                job_id="job-spent",
                updated_at=NOW,
                received_at=NOW,
                active_sandboxes=0,
                node_url="http://127.0.0.1:18091/tunnel/ucloud-mig-spent",
                activity_epoch=2,
                capabilities=(
                    "sandbox",
                    GPU_CAPABILITY,
                    GPU_ONLY_CAPABILITY,
                    gpu_model_capability("nvidia-b200-mig-1g"),
                    SINGLE_USE_NODE_CAPABILITY,
                ),
                labels={
                    POOL_LABEL: "ucloud-mig",
                    GPU_MODEL_LABEL: "nvidia-b200-mig-1g",
                    GPU_COUNT_LABEL: "1",
                    GPU_VRAM_MB_LABEL: "20992",
                },
                total_resources=ResourceQuantity(vcpu=6.0, memory_mb=36864, disk_mb=262144),
                used_resources=ResourceQuantity(),
            )
        }

        mig_provider = _FakePoolProvider([expiring_inst, spent_inst])
        serverless_provider = _FakePoolProvider([])
        drained_jobs: list[str] = []

        demand = SandboxDemand(
            pending_count=1,
            pending_resources=ResourceQuantity(vcpu=4.0, memory_mb=16384, disk_mb=20480),
            oldest_pending_seconds=10,
            oldest_capacity_pending_seconds=10,
            placement_requests=(
                SandboxPlacementRequest(
                    resources=ResourceQuantity(vcpu=4.0, memory_mb=16384, disk_mb=20480),
                    gpu=GpuSpec(model="nvidia-b200-mig-1g", count=1),
                ),
            ),
        )
        queued_jobs = [
            {
                "job_id": "gj-1",
                "pool": "ucloud-serverless",
                "gpu": GpuSpec(model="nvidia-b200-mig-1g", count=1),
                "created_at": (NOW - timedelta(seconds=20)).isoformat(),
            },
            {
                "job_id": "gj-2",
                "pool": "ucloud-serverless",
                "gpu": GpuSpec(model="nvidia-b200-mig-1g", count=1),
                "created_at": (NOW - timedelta(seconds=10)).isoformat(),
            },
        ]

        outcomes = reconcile_named_pools(
            {"ucloud-mig": mig_pool, "ucloud-serverless": serverless_pool},
            providers={
                "ucloud-mig": mig_provider,
                "ucloud-serverless": serverless_provider,
            },
            heartbeats=heartbeats,
            sandbox_demand=demand,
            queued_gpu_jobs=queued_jobs,
            base_policy=ScalePolicy(),
            deployment_id="dep-1",
            drain_node=drained_jobs.append,
            now=NOW,
        )
        by_pool = {item.pool_name: item for item in outcomes}
        self.assertEqual(by_pool["ucloud-mig"].error, "")
        self.assertEqual(by_pool["ucloud-serverless"].error, "")

        # ucloud-mig drains expiring job, terminates spent single-use job, and creates 1 fresh pod.
        self.assertEqual(by_pool["ucloud-mig"].drained_ids, ("job-expiring",))
        self.assertEqual(by_pool["ucloud-mig"].stopped_ids, ("job-spent",))
        self.assertEqual(len(by_pool["ucloud-mig"].created_ids), 1)
        self.assertEqual(drained_jobs, ["job-expiring"])

        # ucloud-serverless scales 0 -> 2 for 2 queued serverless GPU jobs.
        self.assertEqual(len(by_pool["ucloud-serverless"].created_ids), 2)
        self.assertEqual(by_pool["ucloud-mig"].active_job_ids, ("job-expiring", "job-spent"))
        self.assertEqual(by_pool["ucloud-mig"].active_node_ids, ("ucloud-mig-spent",))
        summary = by_pool["ucloud-mig"].to_dict()
        self.assertEqual(summary["poolName"], "ucloud-mig")
        self.assertEqual(summary["activeJobIds"], ["job-expiring", "job-spent"])

    def test_reconcile_named_pools_dry_run_and_custom_tunnel_base(self) -> None:
        from sandboxes.providers.base import ProviderConfiguration

        mig_pool = WorkerPoolConfig(
            name="ucloud-mig",
            mode="sandbox_node",
            provider=ProviderConfiguration(
                kind="ucloud_gpu_container",
                scope_id="proj-1",
                settings={"tunnel_proxy_base_url": "http://127.0.0.1:19999"},
            ),
            product_id="gpu-nvidia-b200-1-mig.1g",
            gpu=GpuCapacity(model="nvidia-b200-mig-1g", count=1, vram_mb=20992),
            min_nodes=0,
            max_nodes=2,
            max_sandboxes_per_node=1,
            terminate_after_sandbox=True,
        )
        demand = SandboxDemand(
            pending_count=1,
            pending_resources=ResourceQuantity(vcpu=4.0, memory_mb=16384, disk_mb=20480),
            oldest_pending_seconds=10,
            oldest_capacity_pending_seconds=10,
            placement_requests=(
                SandboxPlacementRequest(
                    resources=ResourceQuantity(vcpu=4.0, memory_mb=16384, disk_mb=20480),
                    gpu=GpuSpec(model="nvidia-b200-mig-1g", count=1),
                ),
            ),
        )

        # Dry run computes scale_up_count without mutating provider.
        dry_provider = _FakePoolProvider([])
        dry_outcomes = reconcile_named_pools(
            {"ucloud-mig": mig_pool},
            providers={"ucloud-mig": dry_provider},
            heartbeats={},
            sandbox_demand=demand,
            base_policy=ScalePolicy(),
            deployment_id="dep-1",
            execute=False,
            now=NOW,
        )
        self.assertEqual(dry_outcomes[0].plan.scale_up_count, 1)
        self.assertEqual(dry_outcomes[0].created_ids, ())
        self.assertEqual(dry_provider.created_requests, [])

        # Execute mode uses pool.provider.settings["tunnel_proxy_base_url"].
        live_provider = _FakePoolProvider([])
        live_outcomes = reconcile_named_pools(
            {"ucloud-mig": mig_pool},
            providers={"ucloud-mig": live_provider},
            heartbeats={},
            sandbox_demand=demand,
            base_policy=ScalePolicy(),
            deployment_id="dep-1",
            execute=True,
            now=NOW,
        )
        self.assertEqual(len(live_outcomes[0].created_ids), 1)
        item = live_provider.created_requests[0]["items"][0]
        self.assertTrue(item["node_url"].startswith("http://127.0.0.1:19999/tunnel/ucloud-mig-"))


if __name__ == "__main__":
    unittest.main()
