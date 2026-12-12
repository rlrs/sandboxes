"""Unit tests for the modular SDU UCloud GPU container provider."""

from __future__ import annotations

from dataclasses import replace
import unittest
from typing import Any

from sandboxes.config import DeploymentConfig
from sandboxes.deployment import GPU_COUNT_LABEL, GPU_MODEL_LABEL, GPU_VRAM_MB_LABEL, POOL_LABEL
from sandboxes.models import GpuCapacity
from sandboxes.pools import WorkerPoolConfig
from sandboxes.providers import validate_provider_configuration
from sandboxes.providers.base import InstanceCreateIntent, ProviderConfiguration
from sandboxes.providers.ucloud.gpu_containers import (
    UCLOUD_GPU_CONTAINER_PROVIDER_KIND,
    UCloudGpuContainerProvider,
    UCloudGpuContainerSettings,
    gpu_sku_for_product,
    render_gpu_container_submission_item,
    render_ucloud_pod_bootstrap_script,
)

TEST_TIER = "unit"


class _FakeUCloudClient:
    def __init__(self, jobs: list[dict[str, Any]] | None = None) -> None:
        self.jobs = list(jobs or [])
        self.submitted: list[dict[str, Any]] = []
        self.terminated: list[tuple[str, ...]] = []

    def browse_all_jobs(self, project_id: str, *, include_application: bool = False) -> list[dict[str, Any]]:
        return list(self.jobs)

    def submit_jobs(self, project_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        self.submitted.append(payload)
        return {"responses": [{"id": "gpu-job-101"}]}

    def terminate_jobs(self, project_id: str, job_ids: tuple[str, ...]) -> dict[str, Any]:
        self.terminated.append(job_ids)
        # Matches real SDU UCloud terminate response: one empty dict per stopped job.
        return {"responses": [{} for _ in job_ids]}


class UCloudGpuContainerProviderTests(unittest.TestCase):
    def test_settings_round_trip_and_deployment_config_validation(self) -> None:
        settings = UCloudGpuContainerSettings(
            project_id="proj-gpu-1",
            product_id="gpu-nvidia-b200-1-mig.1g",
            time_allocation_hours=2,
            worker_mode="sandbox",
            gateway_url="https://gateway.example.test",
            batch_script_drive_id="drive-1",
            batch_script_path="/bootstrap/podworker.sh",
            terminate_after_sandbox=True,
        )
        provider_cfg = settings.to_provider()
        validate_provider_configuration(provider_cfg)
        parsed = UCloudGpuContainerSettings.from_provider(provider_cfg)
        self.assertEqual(parsed.product_id, "gpu-nvidia-b200-1-mig.1g")
        self.assertEqual(parsed.product_category, "gpu-nvidia-b200")
        self.assertTrue(parsed.uses_batch_script)
        self.assertFalse(parsed.effective_ssh_enabled)

        # Unknown settings key rejected.
        with self.assertRaises(ValueError):
            validate_provider_configuration(
                ProviderConfiguration(
                    kind=UCLOUD_GPU_CONTAINER_PROVIDER_KIND,
                    scope_id="proj-gpu-1",
                    settings={"unknown_option": 1},
                )
            )

        # Partial batch script config rejected.
        with self.assertRaises(ValueError):
            validate_provider_configuration(
                ProviderConfiguration(
                    kind=UCLOUD_GPU_CONTAINER_PROVIDER_KIND,
                    scope_id="proj-gpu-1",
                    settings={"batch_script_drive_id": "drive-1"},
                )
            )

        # Works cleanly inside DeploymentConfig.pools alongside the primary provider.
        cfg = replace(
            DeploymentConfig.default("proj-cpu"),
            pools={
                "ucloud-b200-mig": WorkerPoolConfig(
                    name="ucloud-b200-mig",
                    mode="sandbox_node",
                    provider=provider_cfg,
                    gpu=GpuCapacity(model="nvidia-b200-mig-1g", count=1, vram_mb=20992),
                )
            },
        )
        round_tripped = DeploymentConfig.from_dict(cfg.to_dict())
        self.assertEqual(
            round_tripped.pools["ucloud-b200-mig"].provider.kind,
            UCLOUD_GPU_CONTAINER_PROVIDER_KIND,
        )

    def test_submission_payload_uses_batch_script_and_no_private_network_or_secrets(self) -> None:
        settings = UCloudGpuContainerSettings(
            project_id="proj-gpu-1",
            product_id="gpu-nvidia-b200-1-mig.1g",
            time_allocation_hours=1,
            time_allocation_minutes=30,
            gateway_url="https://gateway.example.test",
            batch_script_drive_id="drive-1",
            batch_script_path="/bootstrap/podworker.sh",
            token_file_path="/etc/ucloud-podworker/tokens.env",
        )
        intent = InstanceCreateIntent(
            role="sandbox",
            name="gpu-mig-01",
            seed="seed-1",
            node_id="ucloud-gpu-01",
            node_url="http://127.0.0.1:18091/tunnel/ucloud-gpu-01",
            pool="ucloud-b200-mig",
            labels={"ucloud-sandboxes/deployment": "dep-1"},
        )
        item = render_gpu_container_submission_item(settings, intent)
        self.assertEqual(item["application"], {"name": "terminal-ubuntu", "version": "Sep2026"})
        self.assertEqual(item["resources"], [])
        self.assertFalse(item["sshEnabled"])
        self.assertEqual(item["timeAllocation"], {"hours": 1, "minutes": 30, "seconds": 0})
        self.assertEqual(item["labels"][POOL_LABEL], "ucloud-b200-mig")
        self.assertEqual(item["labels"][GPU_MODEL_LABEL], "nvidia-b200-mig-1g")
        self.assertEqual(item["labels"][GPU_COUNT_LABEL], "1")
        self.assertEqual(item["labels"][GPU_VRAM_MB_LABEL], "20992")
        self.assertEqual(
            item["parameters"]["batchScript"],
            {"mount": {"drive": "drive-1", "path": "/bootstrap/podworker.sh"}},
        )
        extra_args = item["parameters"]["extraArgs"]["values"]
        self.assertIn("--mode=sandbox", extra_args)
        self.assertIn("--executor=ucloud-pod", extra_args)
        self.assertIn("--node-id=ucloud-gpu-01", extra_args)
        self.assertIn("--pool=ucloud-b200-mig", extra_args)
        self.assertIn("--token-env-file=/etc/ucloud-podworker/tokens.env", extra_args)
        # Never embed tokens directly in extraArgs.
        self.assertFalse(any("token=" in arg.lower() and "file" not in arg.lower() for arg in extra_args))

    def test_ssh_fallback_when_no_batch_script_configured(self) -> None:
        settings = UCloudGpuContainerSettings(
            project_id="proj-gpu-1",
            product_id="gpu-nvidia-b200-2-gpu",
        )
        intent = InstanceCreateIntent(
            role="sandbox",
            name="gpu-2x",
            seed="seed-2",
            node_id="ucloud-gpu-2x",
            node_url="http://127.0.0.1:18091/tunnel/ucloud-gpu-2x",
        )
        item = render_gpu_container_submission_item(settings, intent)
        self.assertTrue(item["sshEnabled"])
        self.assertEqual(item["parameters"], {})
        self.assertEqual(item["labels"][GPU_COUNT_LABEL], "2")
        self.assertEqual(item["labels"][GPU_VRAM_MB_LABEL], "192000")

    def test_provider_list_create_and_terminate_filters_to_pool(self) -> None:
        fake = _FakeUCloudClient(
            jobs=[
                {
                    "id": "job-mine",
                    "specification": {
                        "name": "gpu-1",
                        "product": {"id": "gpu-nvidia-b200-1-mig.1g", "category": "gpu-nvidia-b200"},
                        "labels": {
                            "ucloud-sandboxes/gpu-container": "true",
                            "ucloud-sandboxes/deployment": "dep-1",
                            POOL_LABEL: "ucloud-b200-mig",
                        },
                    },
                    "status": {"state": "RUNNING", "expiresAt": 1797000000000},
                },
                {
                    "id": "job-other-pool",
                    "specification": {
                        "name": "gpu-other",
                        "labels": {
                            "ucloud-sandboxes/gpu-container": "true",
                            "ucloud-sandboxes/deployment": "dep-1",
                            POOL_LABEL: "other-pool",
                        },
                    },
                    "status": {"state": "RUNNING"},
                },
                {
                    "id": "job-regular-vm",
                    "specification": {
                        "name": "cpu-vm",
                        "labels": {"ucloud-sandboxes/deployment": "dep-1"},
                    },
                    "status": {"state": "RUNNING"},
                },
            ]
        )
        settings = UCloudGpuContainerSettings(project_id="proj-gpu-1")
        provider = UCloudGpuContainerProvider(
            settings,
            client=fake,
            deployment_id="dep-1",
            pool_name="ucloud-b200-mig",
        )
        instances = provider.list_instances()
        self.assertEqual([inst.id for inst in instances], ["job-mine"])
        self.assertIsNotNone(instances[0].expires_at)

        req = provider.render_create_request(
            [
                InstanceCreateIntent(
                    role="sandbox",
                    name="gpu-2",
                    seed="seed-3",
                    node_id="gpu-2",
                    node_url="http://127.0.0.1:18091/tunnel/gpu-2",
                    pool="ucloud-b200-mig",
                )
            ]
        )
        created = provider.create(req)
        self.assertEqual(created.status, "accepted")
        self.assertEqual(created.instance_ids, ("gpu-job-101",))

        stopped = provider.terminate(("gpu-job-101",))
        self.assertEqual(stopped.status, "accepted")
        self.assertEqual(fake.terminated, [("gpu-job-101",)])

    def test_bootstrap_script_and_sku_catalog(self) -> None:
        script = render_ucloud_pod_bootstrap_script()
        self.assertIn('exec "$BIN"', script)
        self.assertIn("UCLOUD_GATEWAY_TOKEN", script)
        sku = gpu_sku_for_product("gpu-nvidia-b200-8-gpu")
        self.assertIsNotNone(sku)
        assert sku is not None
        self.assertEqual(sku.gpu_count, 8)
        self.assertEqual(sku.gpu_vram_mb, 192000)


if __name__ == "__main__":
    unittest.main()
