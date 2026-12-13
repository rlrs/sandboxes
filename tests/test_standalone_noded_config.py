from __future__ import annotations

from dataclasses import asdict
import json
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from sandboxes.config import SandboxPoolConfig
from sandboxes.models import ResourceQuantity
from sandboxes.standalone_noded_config import (
    DEFAULT_STANDALONE_NODED_CONFIG_PATH,
    build_standalone_noded_config,
)
from sandboxes.vm_init import VmInitOptions, render_vm_init_script

TEST_TIER = "unit"


class StandaloneNodedConfigTest(unittest.TestCase):
    def test_sandbox_pool_config_flag_is_retired_true_only(self) -> None:
        base = asdict(SandboxPoolConfig())
        base["direct_network_allow_tcp"] = list(base["direct_network_allow_tcp"])
        default_cfg = SandboxPoolConfig.from_dict(base)
        enabled = SandboxPoolConfig.from_dict({**base, "direct_node_standalone_rust": True})
        self.assertEqual(default_cfg, enabled)
        for bad in (False, "yes"):
            with self.assertRaises(ValueError):
                SandboxPoolConfig.from_dict({**base, "direct_node_standalone_rust": bad})

    def test_vm_init_renders_standalone_rust_noded_without_python_node_service(self) -> None:
        options = VmInitOptions(
            job_id="job-rust-1",
            node_id="node-rust-1",
            heartbeat_url="http://10.0.0.1:8080/v1/heartbeats",
            heartbeat_bearer_token_file="/etc/ucloud-sandboxes/hb.token",
            heartbeat_bearer_token="hb-secret",
            node_control_bearer_token_file="/etc/ucloud-sandboxes/ctrl.token",
            node_control_bearer_token="ctrl-secret",
            deployment_id="dep-1",
            package_spec="/tmp/node-package.tar.gz",
            package_sha256="a" * 64,
            role="sandbox",
            total_resources=ResourceQuantity(vcpu=16.0, memory_mb=32768, disk_mb=600_000),
            direct_runsc_commit="b" * 40,
            storage_native_registry_url="http://10.0.0.2:5000",
            direct_ram_memory_backing=True,
            direct_node_standalone_rust=True,
        )
        script = render_vm_init_script(options)
        self.assertIn(f"--standalone-config {DEFAULT_STANDALONE_NODED_CONFIG_PATH}", script)
        self.assertIn("<<'NODED_CONFIG'", script)
        self.assertNotIn("sandboxes.standalone_noded_config", script)
        self.assertNotIn("sandboxes.memory_filesystem", script)
        self.assertIn("systemctl disable --now ucloud-sandbox-node.service", script)
        self.assertIn("systemctl disable --now ucloud-storage-native.service", script)
        self.assertNotIn("serve-direct-node-agent", script)
        self.assertNotIn("--upstream-unix", script)
        self.assertNotIn("systemctl enable ucloud-sandbox-node.service", script)
        self.assertNotIn("systemctl enable ucloud-storage-native.service", script)
        self.assertNotIn("sandboxes.storage_native_service", script)

    def test_standalone_config_schema_matches_rust_noded_config_loader(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = build_standalone_noded_config(
                job_id="job-1",
                node_id="node-1",
                node_url="http://127.0.0.1:8090",
                deployment_id="dep-1",
                agent_version="0.9.0",
                init_version="init-1",
                state_root=str(root / "state"),
                image_cache_root=str(root / "images"),
                volume_mount_root=str(root / "volumes"),
                storage_backend_socket=str(root / "backend.sock"),
                storage_backend_global_config=str(root / "backend.json"),
                storage_journal_path=str(root / "journal.sqlite"),
                storage_runtime_root=str(root / "volumes" / ".runtime"),
                storage_hard_capacity_bytes=50 * 1024**3,
                storage_snapshot_backend="registry",
                storage_snapshot_registry_url="http://127.0.0.1:5000",
                storage_snapshot_repository="snapshots",
                runsc="/usr/bin/true",
                init_binary="/usr/bin/true",
                managed_init_binary="/usr/bin/true",
                network="none",
                total_vcpu=8.0,
                total_memory_mb=16384,
                total_disk_mb=50000,
                memory_backing_hard_capacity_bytes=0,
                environment_registry_url="http://127.0.0.1:5000",
                environment_registry_repository="envs",
                environment_backend_socket=str(root / "env.sock"),
                checkpoint_registry_url="http://127.0.0.1:5000",
                checkpoint_registry_repository="snapshots",
                heartbeat_url="http://127.0.0.1:8080/v1/heartbeats",
                heartbeat_bearer_token="hb-secret",
                node_epoch="epoch-1",
                network_relays={
                    "default": "10.42.0.2:8092",
                    "dns": "relay.example.internal:8443",
                },
            )
            self.assertEqual(cfg["heartbeat"]["node_id"], "node-1")
            self.assertTrue(cfg["create"]["admission"]["rust_admission_enabled"])
            self.assertIn("sandbox", cfg["heartbeat"]["capabilities"])
            self.assertIn("direct-runsc-v1", cfg["heartbeat"]["capabilities"])
            self.assertIn("network-policy-relay-v1:default", cfg["heartbeat"]["capabilities"])
            self.assertIn("network-policy-relay-v1:dns", cfg["heartbeat"]["capabilities"])
            self.assertTrue(cfg["create"]["relays_configured"])
            self.assertEqual(cfg["create"]["network_relays"]["default"]["host"], "10.42.0.2")
            self.assertEqual(cfg["create"]["network_relays"]["default"]["port"], 8092)
            self.assertEqual(cfg["create"]["network_relays"]["default"]["virtual_ip"], "10.42.0.2")
            self.assertEqual(
                cfg["create"]["relay_hosts"],
                {"relay.example.internal": cfg["create"]["network_relays"]["dns"]["virtual_ip"]},
            )

            # Verify JSON round-trip and exact binary schema parse if ucloud-noded is built.
            cfg_path = root / "noded-standalone.json"
            cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
            noded_bin = Path("runtime/noded/target/debug/ucloud-noded")
            if noded_bin.is_file():
                token_path = root / "token"
                token_path.write_text("secret-token\n", encoding="utf-8")
                # Passing an invalid --listen after --standalone-config exercises CLI parsing,
                # and passing a missing token checks standalone validation without starting a server.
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
                self.assertEqual(res.returncode, 2)
                self.assertIn("cannot read", res.stderr)


if __name__ == "__main__":
    unittest.main()
