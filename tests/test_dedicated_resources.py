"""Unit tests for dedicated sandbox specs, placement, config, vm_init, and scaling."""

from __future__ import annotations

from dataclasses import replace
import json
import random
import unittest

from sandboxes.autoscaler.reconcile import dedicated_scale_policy
from sandboxes.pools import partition_pool_demands
from sandboxes.capabilities import (
    DEDICATED_ONLY_CAPABILITY,
    DEDICATED_RESOURCES_CAPABILITY,
    STORAGE_NATIVE_CAPABILITY,
    STORAGE_NATIVE_MIGRATION_CAPABILITY,
)
from sandboxes.config import DedicatedSandboxConfig, DeploymentConfig
from sandboxes.deployment import DEDICATED_LABEL, NODE_LABEL, package_version
from sandboxes.gateway.migrations import select_migration_destination
from sandboxes.gateway.placement import sandbox_required_capabilities
from sandboxes.models import (
    NodeHeartbeat,
    NodeRuntimeMetrics,
    ResourceQuantity,
    SandboxDemand,
    SandboxPlacementRequest,
    ScaleAction,
    ScaleDecision,
    ScalePolicy,
    utc_now,
)
from sandboxes.placement_accounting import PlacementReservation
from sandboxes.placement_choice import (
    DEDICATED_MAX_SANDBOXES_LABEL,
    FleetView,
    InflightOverlay,
    PlacementRequest,
    PowerOfKChooser,
    fit_count,
    node_fits,
)
from sandboxes.providers.hetzner.adapter import HetznerCreateProfile, HetznerProvider
from sandboxes.reconcile import build_create_intents
from sandboxes.resource_admission import node_accepts_dedicated_request
from sandboxes.routing import SandboxRoute
from sandboxes.sandbox import SandboxSpec, sandbox_spec_fingerprint
from sandboxes.standalone_noded_config import build_standalone_noded_config
from sandboxes.vm_init import VmInitOptions, render_vm_init_script

TEST_TIER = "unit"

NOW = utc_now()
IMAGE = "registry.example:5000/env:task@sha256:" + "c" * 64


def make_heartbeat(
    node_id: str,
    *,
    vcpu: float = 14.0,
    memory_mb: int = 60_000,
    disk_mb: int = 200_000,
    used: ResourceQuantity = ResourceQuantity(),
    active_sandboxes: int = 0,
    capabilities: tuple[str, ...] = (
        "sandbox",
        "disk-quota",
        STORAGE_NATIVE_CAPABILITY,
        STORAGE_NATIVE_MIGRATION_CAPABILITY,
    ),
    labels: dict[str, str] | None = None,
) -> NodeHeartbeat:
    return NodeHeartbeat(
        node_id=node_id,
        job_id=f"job-{node_id}",
        updated_at=NOW,
        received_at=NOW,
        active_sandboxes=active_sandboxes,
        node_url=f"http://{node_id}:8090",
        agent_version=package_version(),
        capabilities=capabilities,
        total_resources=ResourceQuantity(vcpu, memory_mb, disk_mb),
        resources_known=True,
        used_resources=used,
        labels=dict(labels or {}),
        runtime_metrics=NodeRuntimeMetrics(
            collected_at=NOW,
            cpu_percent=5.0,
            cpu_steal_percent=0.0,
            memory_percent=10.0,
            memory_total_mb=memory_mb,
            memory_available_mb=memory_mb - used.memory_mb,
            storage_hard_capacity_mb=disk_mb,
        ),
        node_epoch=f"epoch-{node_id}",
    )


class DedicatedSpecTests(unittest.TestCase):
    def test_shared_spec_omits_resource_class_and_keeps_fingerprint(self) -> None:
        base = SandboxSpec.from_dict(
            {"id": "sb-1", "image": IMAGE, "cpus": 2, "memory_mb": 2048, "disk_mb": 4096}
        )
        explicit = SandboxSpec.from_dict(
            {
                "id": "sb-1",
                "image": IMAGE,
                "cpus": 2,
                "memory_mb": 2048,
                "disk_mb": 4096,
                "resource_class": "shared",
            }
        )
        self.assertEqual(base.resource_class, "shared")
        self.assertNotIn("resource_class", base.to_dict())
        self.assertEqual(base.to_dict(), explicit.to_dict())
        self.assertEqual(
            sandbox_spec_fingerprint(base),
            sandbox_spec_fingerprint(explicit),
        )

    def test_dedicated_spec_validation_and_capabilities(self) -> None:
        spec = SandboxSpec.from_dict(
            {
                "id": "ded-1",
                "image": IMAGE,
                "cpus": 2,
                "memory_mb": 4096,
                "disk_mb": 8192,
                "resource_class": "dedicated",
            }
        )
        spec.validate()
        self.assertEqual(spec.to_dict()["resource_class"], "dedicated")
        caps = sandbox_required_capabilities(spec.to_dict())
        self.assertIn(DEDICATED_RESOURCES_CAPABILITY, caps)

        # Fractional CPUs rejected
        with self.assertRaises(ValueError):
            SandboxSpec.from_dict(
                {
                    "id": "ded-bad-cpu",
                    "image": IMAGE,
                    "cpus": 1.5,
                    "memory_mb": 4096,
                    "disk_mb": 8192,
                    "resource_class": "dedicated",
                }
            ).validate()

        # Missing memory_mb rejected
        with self.assertRaises(ValueError):
            SandboxSpec.from_dict(
                {
                    "id": "ded-no-mem",
                    "image": IMAGE,
                    "cpus": 2,
                    "disk_mb": 8192,
                    "resource_class": "dedicated",
                }
            ).validate()

        # Dedicated managed_process (non-parkable) is accepted and requires
        # dedicated + managed-primary + managed-primary-unparkable capabilities.
        ded_managed = SandboxSpec.from_dict(
            {
                "id": "ded-managed",
                "image": IMAGE,
                "cpus": 2,
                "memory_mb": 4096,
                "disk_mb": 8192,
                "parkable": False,
                "managed_process": True,
                "resource_class": "dedicated",
            }
        )
        ded_managed.validate()
        from sandboxes.capabilities import (
            MANAGED_PRIMARY_CAPABILITY,
            MANAGED_PRIMARY_UNPARKABLE_CAPABILITY,
        )

        caps = sandbox_required_capabilities(ded_managed.to_dict())
        self.assertIn(DEDICATED_RESOURCES_CAPABILITY, caps)
        self.assertIn(MANAGED_PRIMARY_CAPABILITY, caps)
        self.assertIn(MANAGED_PRIMARY_UNPARKABLE_CAPABILITY, caps)

        # Parkable dedicated rejected
        with self.assertRaises(ValueError):
            SandboxSpec.from_dict(
                {
                    "id": "ded-park",
                    "image": IMAGE,
                    "cpus": 2,
                    "memory_mb": 4096,
                    "disk_mb": 8192,
                    "parkable": True,
                    "resource_class": "dedicated",
                }
            ).validate()

        # Unknown resource_class rejected
        with self.assertRaises(ValueError):
            SandboxSpec.from_dict(
                {
                    "id": "ded-unknown",
                    "image": IMAGE,
                    "cpus": 2,
                    "memory_mb": 4096,
                    "resource_class": "exclusive",
                }
            ).validate()


class RuntimeMetricsStealTests(unittest.TestCase):
    def test_cpu_steal_percent_round_trip_and_rolling_default(self) -> None:
        metrics = NodeRuntimeMetrics(collected_at=NOW, cpu_steal_percent=1.25)
        raw = metrics.to_dict()
        self.assertEqual(raw["cpu_steal_percent"], 1.25)
        parsed = NodeRuntimeMetrics.from_dict(raw)
        self.assertEqual(parsed.cpu_steal_percent, 1.25)

        legacy = dict(raw)
        legacy.pop("cpu_steal_percent")
        parsed_legacy = NodeRuntimeMetrics.from_dict(legacy)
        self.assertIsNone(parsed_legacy.cpu_steal_percent)


class DedicatedPlacementTests(unittest.TestCase):
    def test_shared_and_dedicated_isolation_and_hard_fit(self) -> None:
        shared_node = make_heartbeat("shared-1", vcpu=16.0, memory_mb=32_768)
        dedicated_node = make_heartbeat(
            "ded-1",
            vcpu=6.0,
            memory_mb=12_288,
            capabilities=(
                "sandbox",
                "disk-quota",
                STORAGE_NATIVE_CAPABILITY,
                STORAGE_NATIVE_MIGRATION_CAPABILITY,
                DEDICATED_RESOURCES_CAPABILITY,
                DEDICATED_ONLY_CAPABILITY,
            ),
        )
        view = FleetView.ready([shared_node, dedicated_node], now=NOW, ttl_seconds=120)
        chooser = PowerOfKChooser(
            InflightOverlay(),
            rng=random.Random(1),
            target_creates_per_node=8,
            api_processes=1,
        )

        shared_req = PlacementRequest(
            ResourceQuantity(2.0, 2048, 4096),
            spec={"resource_class": "shared"},
        )
        self.assertEqual(
            [node.node_id for node in chooser.choose(view, shared_req)],
            ["shared-1"],
        )

        dedicated_req = PlacementRequest(
            ResourceQuantity(4.0, 8192, 4096),
            capabilities=(DEDICATED_RESOURCES_CAPABILITY,),
            spec={"resource_class": "dedicated"},
        )
        self.assertEqual(
            [node.node_id for node in chooser.choose(view, dedicated_req)],
            ["ded-1"],
        )

        # Hard CPU fit refuses overcommit on dedicated node (needs 8 vCPU > 6 total)
        too_big = PlacementRequest(
            ResourceQuantity(8.0, 4096, 4096),
            capabilities=(DEDICATED_RESOURCES_CAPABILITY,),
            spec={"resource_class": "dedicated"},
        )
        self.assertEqual(chooser.choose(view, too_big), ())
        self.assertFalse(
            node_accepts_dedicated_request(
                dedicated_node,
                ResourceQuantity(8.0, 4096, 4096),
                ResourceQuantity(6.0, 12_288, 200_000),
            )
        )

    def test_whole_vm_max_sandboxes_cap_enforced_in_placement(self) -> None:
        whole_vm = make_heartbeat(
            "ded-whole",
            vcpu=14.0,
            memory_mb=60_000,
            capabilities=("sandbox", "disk-quota", DEDICATED_RESOURCES_CAPABILITY, DEDICATED_ONLY_CAPABILITY),
            labels={DEDICATED_MAX_SANDBOXES_LABEL: "1"},
        )
        req = ResourceQuantity(2.0, 4096, 4096)
        self.assertTrue(node_fits(whole_vm, req, (), dedicated=True))
        self.assertEqual(
            fit_count(
                whole_vm,
                PlacementRequest(
                    req,
                    capabilities=(DEDICATED_RESOURCES_CAPABILITY,),
                    spec={"resource_class": "dedicated"},
                ),
                (),
                4,
            ),
            1,
        )
        existing = (
            PlacementReservation(
                reservation_id="res-1",
                node_id=whole_vm.node_id,
                job_id=whole_vm.job_id,
                node_url=whole_vm.node_url or "",
                resources=req,
                image=IMAGE,
                state="running",
            ),
        )
        self.assertFalse(node_fits(whole_vm, req, existing, dedicated=True))

    def test_migration_excludes_dedicated_only_workers(self) -> None:
        source = make_heartbeat("shared-src")
        dedicated_only = make_heartbeat(
            "ded-only",
            capabilities=(
                "sandbox",
                "disk-quota",
                STORAGE_NATIVE_CAPABILITY,
                STORAGE_NATIVE_MIGRATION_CAPABILITY,
                DEDICATED_RESOURCES_CAPABILITY,
                DEDICATED_ONLY_CAPABILITY,
            ),
        )
        route = SandboxRoute(
            sandbox_id="sb-mig",
            node_id=source.node_id,
            job_id=source.job_id,
            node_url=source.node_url or "",
            resources=ResourceQuantity(1.0, 1024, 2048),
            spec={"id": "sb-mig", "image": IMAGE, "cpus": 1, "memory_mb": 1024, "disk_mb": 2048},
            state="parked",
            generation=1,
            create_operation_id="op-mig",
            spec_hash="a" * 64,
        )
        destination = select_migration_destination(
            route,
            ready_heartbeats=[source, dedicated_only],
            routes=(),
            source_heartbeat=source,
        )
        self.assertIsNone(destination)


class DedicatedConfigAndScalingTests(unittest.TestCase):
    def test_deployment_config_round_trips_dedicated_sandbox(self) -> None:
        default_cfg = DeploymentConfig.default("proj-1")
        self.assertNotIn("dedicated_sandbox", default_cfg.to_dict())

        dedicated = DedicatedSandboxConfig(
            enabled=True,
            product_id="ccx43",
            disk_gb=320,
            default_vcpu=14.0,
            default_memory_mb=60_000,
            min_nodes=1,
            max_nodes=3,
            host_reserved_cores=1,
            host_reserved_memory_mb=2048,
            max_sandboxes_per_node=1,
            scale_down_idle_seconds=180,
        )
        cfg = replace(default_cfg, dedicated_sandbox=dedicated)
        encoded = cfg.to_dict()
        self.assertIn("dedicated_sandbox", encoded)
        decoded = DeploymentConfig.from_dict(encoded)
        self.assertEqual(decoded.dedicated_sandbox, dedicated)

        with self.assertRaises(ValueError):
            DedicatedSandboxConfig.from_dict({"enabled": True, "min_nodes": 5, "max_nodes": 2})

    def test_standalone_noded_config_and_vm_init_dedicated_wiring(self) -> None:
        cfg = build_standalone_noded_config(
            job_id="job-1",
            node_id="node-1",
            node_url="http://node-1:8090",
            deployment_id="dep-1",
            agent_version="0.10.12",
            init_version="3",
            state_root="/var/lib/ucloud/direct",
            image_cache_root="/var/lib/ucloud/cache",
            volume_mount_root="/var/lib/ucloud/mounts",
            storage_backend_socket="/run/ucloud/backend.sock",
            storage_backend_global_config="/etc/ucloud/storage.json",
            storage_journal_path="/var/lib/ucloud/journal.sqlite",
            storage_runtime_root="/var/lib/ucloud/runtime",
            storage_hard_capacity_bytes=100 * 1024**3,
            runsc="/usr/local/libexec/ucloud-gvisor/runsc",
            init_binary="/usr/bin/docker-init",
            managed_init_binary="/usr/local/libexec/ucloud-sandbox-init",
            network="none",
            total_vcpu=14.0,
            total_memory_mb=60_000,
            total_disk_mb=200_000,
            memory_backing_hard_capacity_bytes=0,
            dedicated_enabled=True,
            dedicated_only=True,
            dedicated_host_reserved_cores=1,
            dedicated_host_reserved_memory_mb=2048,
            dedicated_max_sandboxes_per_node=1,
        )
        self.assertIn(DEDICATED_RESOURCES_CAPABILITY, cfg["heartbeat"]["capabilities"])
        self.assertIn(DEDICATED_ONLY_CAPABILITY, cfg["heartbeat"]["capabilities"])
        self.assertEqual(cfg["heartbeat"]["labels"][DEDICATED_MAX_SANDBOXES_LABEL], "1")
        self.assertEqual(
            cfg["create"]["dedicated"],
            {
                "enabled": True,
                "dedicated_only": True,
                "host_reserved_cores": 1,
                "host_reserved_memory_mb": 2048,
                "max_sandboxes_per_node": 1,
            },
        )

        script = render_vm_init_script(
            VmInitOptions(
                job_id="job-ded",
                heartbeat_url="http://gw:8090/v1/nodes/heartbeat",
                heartbeat_bearer_token_file="/etc/ucloud/hb-token",
                heartbeat_bearer_token="hb-secret",
                node_control_bearer_token_file="/etc/ucloud/ctrl-token",
                node_control_bearer_token="ctrl-secret",
                deployment_id="dep-1",
                package_spec="/var/cache/pkg.tar.gz",
                package_sha256="a" * 64,
                total_resources=ResourceQuantity(14.0, 60_000, 320 * 1024),
                docker_quota_image_gb=64,
                swap_gb=0,
                direct_runsc_commit="0" * 40,
                storage_native_registry_url="http://reg:5000",
                dedicated_enabled=True,
                dedicated_only=True,
                dedicated_host_reserved_cores=1,
                dedicated_host_reserved_memory_mb=2048,
                dedicated_max_sandboxes_per_node=1,
            )
        )
        cfg_block = script.split("<<'NODED_CONFIG'\n", 1)[1].split("\nNODED_CONFIG", 1)[0]
        emitted = json.loads(cfg_block)
        self.assertTrue(emitted["create"]["dedicated"]["enabled"])
        self.assertTrue(emitted["create"]["dedicated"]["dedicated_only"])
        self.assertEqual(emitted["create"]["dedicated"]["max_sandboxes_per_node"], 1)
        self.assertIn("/usr/local/libexec/ucloud-noded host-reserved-cpus 1", script)
        self.assertIn("AllowedCPUs=${UCLOUD_HOST_RESERVED_CPUS}", script)

    def test_demand_partition_and_dedicated_create_intent_product_override(self) -> None:
        shared_req = SandboxPlacementRequest(
            resources=ResourceQuantity(1.0, 1024, 2048),
            resource_class="shared",
        )
        ded_req = SandboxPlacementRequest(
            resources=ResourceQuantity(4.0, 8192, 8192),
            resource_class="dedicated",
        )
        combined = SandboxDemand(
            pending_resources=shared_req.resources + ded_req.resources,
            pending_count=2,
            oldest_pending_seconds=12,
            oldest_capacity_pending_seconds=12,
            placement_requests=(shared_req, ded_req),
        )
        pools = partition_pool_demands(combined, {})
        shared_demand, dedicated_demand = pools.shared, pools.dedicated
        self.assertEqual(shared_demand.pending_count, 1)
        self.assertEqual(shared_demand.pending_resources, shared_req.resources)
        self.assertEqual(dedicated_demand.pending_count, 1)
        self.assertEqual(dedicated_demand.pending_resources, ded_req.resources)

        cfg = replace(
            DeploymentConfig.default("proj-1"),
            dedicated_sandbox=DedicatedSandboxConfig(
                enabled=True,
                product_id="ccx43",
                disk_gb=320,
                min_nodes=1,
                max_nodes=2,
            ),
        )
        ded_policy = dedicated_scale_policy(cfg, ScalePolicy())
        self.assertIsNotNone(ded_policy)
        assert ded_policy is not None
        self.assertEqual(ded_policy.min_nodes, 1)
        self.assertEqual(ded_policy.max_nodes, 2)
        self.assertEqual(ded_policy.target_cpu_utilization, 1.0)

        decision = ScaleDecision(
            actions=(ScaleAction(kind="create", count=1, reason="dedicated demand"),),
            reasons=("dedicated demand",),
            total_nodes=0,
            ready_nodes=0,
            provisioning_nodes=0,
            unreachable_nodes=0,
            desired_resources=ded_req.resources,
            projected_free_resources=ResourceQuantity(),
            resource_deficit=ded_req.resources,
        )
        intents = build_create_intents(
            cfg, decision, role="sandbox", seed_prefix="test", dedicated=True
        )
        self.assertEqual(len(intents), 1)
        self.assertEqual(intents[0].role, "sandbox")
        self.assertEqual(intents[0].labels[NODE_LABEL], "true")
        self.assertEqual(intents[0].labels[DEDICATED_LABEL], "true")
        self.assertEqual(intents[0].product_id, "ccx43")

        profile = HetznerCreateProfile(
            server_type="cx42",
            image="ubuntu-24.04",
            location="hel1",
            network_id=1,
        )
        provider = HetznerProvider(
            project_name="test",
            api_token_env="HCLOUD_TOKEN",
            api_base_url="https://api.hetzner.cloud/v1",
            ssh_user="root",
            sandbox_profile=profile,
            builder_profile=profile,
        )
        rendered = provider.render_create_request(intents)
        self.assertEqual(rendered["servers"][0]["server_type"], "ccx43")

    def test_dedicated_worker_clamps_environment_cache_to_dedicated_headroom(self) -> None:
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from unittest.mock import patch

        from sandboxes import cli
        from sandboxes.environment_config import EnvironmentDeploymentConfig
        from sandboxes.environment_keys import provision
        from sandboxes.models import InstancePhase, ProviderInstance
        from sandboxes.vm_init import render_vm_init_script

        with TemporaryDirectory() as tmpdir:
            trust = provision(Path(tmpdir) / "key")["public_trust_file"]
            cfg = replace(
                DeploymentConfig.default("proj-1"),
                dedicated_sandbox=DedicatedSandboxConfig(
                    enabled=True,
                    product_id="ccx43",
                    disk_gb=300,
                    docker_quota_image_gb=32,
                    storage_native_cache_gb=32,
                    direct_disk_headroom_mb=16_384,
                ),
                immutable_environments=EnvironmentDeploymentConfig.from_dict(
                    {
                        "trusted_keys_file": trust,
                        "cache_bytes": 128 * 1024**3,
                    }
                ),
            )
            job = ProviderInstance(
                id="job-ded-1",
                name="dedicated-worker-1",
                application_name="ucloud-sandboxes",
                application_version="1",
                product_id="ccx43",
                product_category="cpu",
                state="running",
                phase=InstancePhase.RUNNING,
                hostname="dedicated-worker-1",
                cpu=16,
                memory_gb=64,
                disk_gb=300,
                labels={NODE_LABEL: "true", DEDICATED_LABEL: "true"},
            )
            with patch.object(cli, "read_bearer_token_source", return_value="tok"):
                options = cli.vm_init_options_for_job(
                    cfg,
                    job,
                    "sandbox",
                    package_spec="/tmp/package.tar.gz",
                    package_sha256="a" * 64,
                )
            self.assertEqual(options.environment_cache_bytes, 8 * 1024**3)
            self.assertEqual(options.swap_gb, 0)
            self.assertTrue(options.dedicated_enabled)
            self.assertTrue(options.dedicated_only)
            script = render_vm_init_script(options)
            self.assertIn(f"--cache-bytes {8 * 1024**3}", script)
            self.assertIn("AllowedCPUs=", script)


if __name__ == "__main__":
    unittest.main()
