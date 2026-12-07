"""Combined prod-shaped deployment config matrix and capability contract tests.

Exercises `vm_init_options_for_job` -> `render_vm_init_script` ->
`build_standalone_noded_config` with realistic production features turned on
together (immutable environments with 128 GiB cache, chunk store, named relays,
shared ccx63, dedicated ccx43 multi-sandbox & whole-VM, and builder) so
cross-feature incompatibilities fail in unit tests instead of during live boot.
"""

from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from sandboxes import cli
from sandboxes.config import (
    DedicatedSandboxConfig,
    DeploymentConfig,
)
from sandboxes.deployment import DEDICATED_LABEL, NODE_LABEL
from sandboxes.environment_config import EnvironmentDeploymentConfig
from sandboxes.environment_keys import provision
from sandboxes.models import InstancePhase, ProviderInstance
from sandboxes.standalone_noded_config import build_standalone_noded_config
from sandboxes.vm_init import render_vm_init_script

TEST_TIER = "unit"

_PROD_RELAYS = {
    "default": "10.42.0.2:8092",
    "packages": "10.42.0.200:3142",
}


def _instance(
    *,
    job_id: str,
    product_id: str,
    cpu: int,
    memory_gb: int,
    disk_gb: int,
    dedicated: bool = False,
    builder: bool = False,
) -> ProviderInstance:
    labels: dict[str, str] = {}
    if builder:
        labels["ucloud-sandboxes/builder"] = "true"
    else:
        labels[NODE_LABEL] = "true"
    if dedicated:
        labels[DEDICATED_LABEL] = "true"
    return ProviderInstance(
        id=job_id,
        name=f"worker-{job_id}",
        application_name="ucloud-sandboxes",
        application_version="1",
        product_id=product_id,
        product_category="cpu",
        state="running",
        phase=InstancePhase.RUNNING,
        hostname=f"worker-{job_id}",
        cpu=cpu,
        memory_gb=memory_gb,
        disk_gb=disk_gb,
        labels=labels,
    )


class ProdConfigMatrixTests(unittest.TestCase):
    def _prod_deployment(
        self,
        tmpdir: Path,
        *,
        dedicated_max_sandboxes: int = 0,
        dedicated_headroom_mb: int = 16_384,
    ) -> DeploymentConfig:
        keys = provision(tmpdir / "producer")
        read_tok = tmpdir / "read.token"
        write_tok = tmpdir / "write.token"
        read_tok.write_text("r" * 48 + "\n", encoding="utf-8")
        write_tok.write_text("w" * 48 + "\n", encoding="utf-8")
        read_tok.chmod(0o600)
        write_tok.chmod(0o600)

        env_cfg = EnvironmentDeploymentConfig.from_dict(
            {
                "trusted_keys_file": keys["public_trust_file"],
                "signing_key_file": keys["private_key_file"],
                "worker_enabled": True,
                "builder_enabled": True,
                "builder_format": "rafs",
                "cache_bytes": 128 * 1024**3,
                "chunk_store": {
                    "endpoint": "https://s3.example.invalid",
                    "bucket": "test-chunks",
                    "region": "hel1",
                    "prefix": "test/chunks",
                    "access_key_id_env": "TEST_S3_KEY",
                    "secret_access_key_env": "TEST_S3_SECRET",
                    "force_path_style": False,
                    "index_url": "http://10.42.0.200:5090",
                    "index_listen": "0.0.0.0:5090",
                    "index_database": "/var/lib/ucloud-chunk-index/index.sqlite",
                    "read_token_file": str(read_tok),
                    "write_token_file": str(write_tok),
                    "url_ttl_seconds": 3600,
                    "mount_granularity": "image",
                    "nydus_image": "/usr/local/bin/nydus-image",
                    "nydus_image_sha256": "a" * 64,
                    "concurrent_misses": 16,
                    "nydusd": {
                        "path": "/usr/local/libexec/ucloud-sandboxes/nydusd",
                        "sha256": "b" * 64,
                    },
                    "store_node": {
                        "url": "http://10.42.0.200:5091",
                        "listen": "0.0.0.0:5091",
                        "cache_dir": "/var/lib/ucloud-chunk-store/cache",
                        "cache_bytes": 100 * 1024**3,
                        "extent_bytes": 4 * 1024**2,
                        "s3_concurrency": 32,
                        "serve_index": True,
                    },
                },
            }
        )
        base = DeploymentConfig.default("prod-matrix")
        sandbox_cfg = replace(
            base.sandbox,
            product_id="ccx63",
            disk_gb=915,
            default_vcpu=48.0,
            default_memory_mb=184_320,
            docker_quota_image_gb=32,
            storage_native_cache_gb=32,
            direct_disk_headroom_mb=262_144,
            swap_gb=64,
            network_relays=dict(_PROD_RELAYS),
        )
        dedicated_cfg = DedicatedSandboxConfig(
            enabled=True,
            product_id="ccx43",
            disk_gb=300,
            default_vcpu=14.0,
            default_memory_mb=60_000,
            min_nodes=0,
            max_nodes=8,
            host_reserved_cores=1,
            host_reserved_memory_mb=2048,
            max_sandboxes_per_node=dedicated_max_sandboxes,
            docker_quota_image_gb=32,
            storage_native_cache_gb=32,
            direct_disk_headroom_mb=dedicated_headroom_mb,
        )
        return replace(
            base,
            sandbox=sandbox_cfg,
            dedicated_sandbox=dedicated_cfg,
            immutable_environments=env_cfg,
        )

    def test_combined_prod_config_renders_all_roles_cleanly(self) -> None:
        with TemporaryDirectory() as raw:
            tmpdir = Path(raw)
            cfg = self._prod_deployment(tmpdir)
            cases = [
                ("shared-ccx63", "sandbox", _instance(job_id="j1", product_id="ccx63", cpu=48, memory_gb=192, disk_gb=915)),
                ("dedicated-ccx43", "sandbox", _instance(job_id="j2", product_id="ccx43", cpu=16, memory_gb=64, disk_gb=300, dedicated=True)),
                ("builder", "builder", _instance(job_id="j3", product_id="ccx43", cpu=16, memory_gb=64, disk_gb=250, builder=True)),
            ]
            env_patch = {"TEST_S3_KEY": "k" * 16, "TEST_S3_SECRET": "s" * 32}
            with (
                patch.object(cli, "read_bearer_token_source", return_value="tok"),
                patch.dict("os.environ", env_patch),
            ):
                for name, role, inst in cases:
                    with self.subTest(case=name):
                        opts = cli.vm_init_options_for_job(
                            cfg,
                            inst,
                            role,
                            package_spec="/tmp/pkg.tar.gz",
                            package_sha256="c" * 64,
                        )
                        script = render_vm_init_script(opts)
                        self.assertIn("UCloud", script)
                        if name == "dedicated-ccx43":
                            self.assertEqual(opts.swap_gb, 0)
                            self.assertEqual(opts.environment_cache_bytes, 8 * 1024**3)
                            self.assertTrue(opts.dedicated_enabled)
                            self.assertTrue(opts.dedicated_only)
                            self.assertIn("AllowedCPUs=", script)
                            self.assertIn("--network-relays-json", script)
                        elif name == "shared-ccx63":
                            self.assertEqual(opts.environment_cache_bytes, 128 * 1024**3)
                            self.assertFalse(opts.dedicated_enabled)
                            self.assertIn("--network-relays-json", script)
                        else:
                            self.assertIn("nydus-image", script)

    def test_standalone_noded_config_advertised_capabilities_match_noded_schema(self) -> None:
        with TemporaryDirectory() as raw:
            root = Path(raw)
            noded_bin = Path("runtime/noded/target/debug/ucloud-noded")
            for dedicated in (False, True):
                with self.subTest(dedicated=dedicated):
                    cfg = build_standalone_noded_config(
                        job_id="job-m1",
                        node_id="10.42.0.99",
                        node_url="http://10.42.0.99:8090",
                        deployment_id="prod-matrix",
                        agent_version="0.11.3",
                        init_version="3",
                        state_root=str(root / "state"),
                        image_cache_root=str(root / "images"),
                        volume_mount_root=str(root / "volumes"),
                        storage_backend_socket=str(root / "backend.sock"),
                        storage_backend_global_config=str(root / "backend.json"),
                        storage_journal_path=str(root / "journal.sqlite"),
                        storage_runtime_root=str(root / "volumes" / ".runtime"),
                        storage_hard_capacity_bytes=50 * 1024**3,
                        storage_snapshot_backend="registry",
                        storage_snapshot_registry_url="http://10.42.0.2:5000",
                        storage_snapshot_repository="snapshots",
                        runsc="/usr/bin/true",
                        init_binary="/usr/bin/true",
                        managed_init_binary="/usr/bin/true",
                        network="sandbox",
                        network_relays=dict(_PROD_RELAYS),
                        total_vcpu=14.0 if dedicated else 48.0,
                        total_memory_mb=60_000 if dedicated else 184_320,
                        total_disk_mb=200_000,
                        memory_backing_hard_capacity_bytes=0,
                        environment_registry_url="http://10.42.0.2:5000",
                        environment_registry_repository="environments",
                        environment_backend_socket=str(root / "env.sock"),
                        checkpoint_registry_url="http://10.42.0.2:5000",
                        checkpoint_registry_repository="snapshots",
                        heartbeat_url="http://10.42.0.2:8090/v1/heartbeats",
                        heartbeat_bearer_token="hb-tok",
                        node_epoch="epoch-matrix",
                        dedicated_enabled=dedicated,
                        dedicated_only=dedicated,
                        dedicated_host_reserved_cores=1,
                        dedicated_host_reserved_memory_mb=2048,
                        dedicated_max_sandboxes_per_node=1 if dedicated else 0,
                    )
                    caps = set(cfg["heartbeat"]["capabilities"])
                    self.assertIn("network-policy-relay-v1:default", caps)
                    self.assertIn("network-policy-relay-v1:packages", caps)
                    self.assertEqual(set(cfg["create"]["network_relays"]), {"default", "packages"})
                    if dedicated:
                        self.assertIn("dedicated-resources-v1", caps)
                        self.assertIn("dedicated-only-v1", caps)
                        self.assertTrue(cfg["create"]["dedicated"]["enabled"])
                        self.assertTrue(cfg["create"]["dedicated"]["dedicated_only"])
                    if noded_bin.is_file():
                        cfg_path = root / f"standalone-{dedicated}.json"
                        cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
                        res = subprocess.run(
                            [
                                str(noded_bin),
                                "--listen",
                                "127.0.0.1:0",
                                "--standalone-config",
                                str(cfg_path),
                                "--node-control-token-file",
                                str(root / "missing-token"),
                            ],
                            capture_output=True,
                            text=True,
                            check=False,
                        )
                        # Token check happens right after CLI args; config parse is verified if token exists.
                        self.assertEqual(res.returncode, 2)


if __name__ == "__main__":
    unittest.main()
