"""Configuration and node accounting for split memory backing and its RAM and reflink options."""
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from tests import test_vm_init as vm_fixtures
from sandboxes import standalone_noded_config
from sandboxes.config import DeploymentConfig
from sandboxes.vm_init import render_vm_init_script

TEST_TIER = "contract"


class SplitMemoryWiringTests(unittest.TestCase):
    def test_reflink_restore_flag_is_retired_false_only(self):
        raw = DeploymentConfig.default(scope_id="test").to_dict()
        self.assertNotIn("direct_reflink_memory_restore", raw["sandbox"])
        # Legacy deployment files that still set false load cleanly.
        raw["sandbox"]["direct_reflink_memory_restore"] = False
        DeploymentConfig.from_dict(raw)
        for value in (True, 1, "true", None):
            raw["sandbox"]["direct_reflink_memory_restore"] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                DeploymentConfig.from_dict(raw)
        default = render_vm_init_script(vm_fixtures.VmInitTests._options())
        self.assertNotIn(" --reflink-memory-restore", default)

    def test_ram_backing_survives_bootstrap_restart(self):
        raw = DeploymentConfig.default(scope_id="test").to_dict()
        raw["sandbox"].pop("direct_ram_memory_backing")
        self.assertTrue(DeploymentConfig.from_dict(raw).sandbox.direct_ram_memory_backing)
        raw["sandbox"]["direct_ram_memory_backing"] = False
        self.assertFalse(DeploymentConfig.from_dict(raw).sandbox.direct_ram_memory_backing)
        raw["sandbox"]["direct_ram_memory_backing"] = True
        self.assertTrue(DeploymentConfig.from_dict(raw).sandbox.direct_ram_memory_backing)
        script = render_vm_init_script(vm_fixtures.VmInitTests._options(direct_ram_memory_backing=True))
        self.assertIn('"application_memory_root": "/run/ucloud-sandboxes/application-memory"', script)
        self.assertIn("--ram-capacity-bytes", script)
        self.assertIn("UCLOUD_DIRECT_RAM_MEMORY_BACKING=1", script)
        syntax = subprocess.run(["bash", "-n"], input=script, text=True, capture_output=True)
        self.assertEqual(syntax.returncode, 0, syntax.stderr)

    def test_bootstrap_uses_shared_budget_registry_and_prepared_filesystem(self):
        options = vm_fixtures.VmInitTests._options
        split = render_vm_init_script(options())
        builder = render_vm_init_script(options(role="builder"))
        cfg = json.loads(split.split("<<'NODED_CONFIG'\n", 1)[1].split("\nNODED_CONFIG", 1)[0])
        self.assertGreater(cfg["create"]["memory_backing_hard_capacity_bytes"], 0)
        self.assertEqual(cfg["checkpoint_registry_url"], options().storage_native_registry_url)
        self.assertEqual(cfg["checkpoint_registry_repository"], options().storage_native_repository)
        self.assertIn("/usr/local/libexec/ucloud-noded prepare-memory-fs", split)
        self.assertIn("ExecStartPre=/usr/local/libexec/ucloud-noded prepare-memory-fs", split)
        self.assertEqual(
            cfg["create"]["storage"]["runtime_root"],
            "/var/lib/ucloud-sandboxes/storage-native/mounts/.runtime",
        )
        # Formatting is restricted to a newly-created owned image by the
        # dedicated provisioner, never inline shell device commands.
        self.assertEqual(split.count("mkfs"), builder.count("mkfs"))
        syntax = subprocess.run(["bash", "-n"], input=split, text=True, capture_output=True)
        self.assertEqual(syntax.returncode, 0, syntax.stderr)
        with self.assertRaises(ValueError):
            render_vm_init_script(options(role="builder", direct_ram_memory_backing=True))

    def test_cli_forwards_only_explicit_split_settings(self):
        with TemporaryDirectory() as raw:
            in_path = Path(raw) / "noded-input.json"
            out = Path(raw) / "noded-standalone.json"
            in_path.write_text(json.dumps({
                "deployment_id": "test",
                "job_id": "job",
                "node_id": "node-1",
                "node_url": "http://10.0.0.1:8090",
                "agent_version": "",
                "init_version": "",
                "state_root": "/tmp/state",
                "image_cache_root": "/tmp/images",
                "volume_mount_root": "/tmp/mounts",
                "storage_backend_socket": "/tmp/backend.sock",
                "storage_backend_global_config": "/tmp/backend.json",
                "storage_journal_path": "/tmp/journal.sqlite",
                "storage_runtime_root": "/tmp/mounts/.runtime",
                "storage_hard_capacity_bytes": "123456",
                "storage_compact_after_layers": "12",
                "storage_snapshot_backend": "registry",
                "storage_snapshot_repository": "snapshots/volumes",
                "storage_snapshot_max_concurrent_publications": "6",
                "heartbeat_interval_seconds": "12.5",
                "runsc": "/tmp/runsc",
                "runsc_commit": "a" * 40,
                "init_binary": "/tmp/init",
                "managed_init_binary": "/tmp/managed-init",
                "network": "none",
                "total_vcpu": "4",
                "total_memory_mb": "8192",
                "total_disk_mb": "32768",
                "memory_backing_hard_capacity_bytes": "123456",
                "application_memory_root": "/run/test-memory",
                "checkpoint_registry_url": "http://registry:5000",
                "checkpoint_registry_repository": "snapshots/memory-checkpoints",
            }), encoding="utf-8")
            rc = standalone_noded_config.main(["--output", str(out), "--input-json", str(in_path)])
            self.assertEqual(rc, 0)
            cfg = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(cfg["create"]["application_memory_root"], "/run/test-memory")
        storage = cfg["create"]["storage"]
        self.assertEqual(storage["hard_capacity_bytes"], 123456)
        self.assertEqual(storage["snapshot_compaction_max_layers"], 12)
        self.assertEqual(storage["snapshot"]["registry_repository"], "snapshots/volumes")
        self.assertEqual(storage["snapshot"]["max_concurrent_publications"], 6)
        self.assertEqual(cfg["heartbeat"]["push_interval_secs"], 12.5)
        self.assertEqual(cfg["create"]["memory_backing_hard_capacity_bytes"], 123456)
        self.assertTrue(cfg["create"]["split_memory_backing"])
        self.assertEqual(cfg["checkpoint_registry_url"], "http://registry:5000")
        self.assertEqual(cfg["checkpoint_registry_repository"], "snapshots/memory-checkpoints")
