"""Configuration and node accounting for split memory backing and its RAM and reflink options."""
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from tests import test_vm_init as vm_fixtures
from tests.support import make_dirs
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
        self.assertIn(' --application-memory-root "${UCLOUD_APPLICATION_MEMORY_ROOT}"', script)
        self.assertIn("--ram-capacity-bytes", script)
        self.assertIn("UCLOUD_DIRECT_RAM_MEMORY_BACKING=1", script)
        syntax = subprocess.run(["bash", "-n"], input=script, text=True, capture_output=True)
        self.assertEqual(syntax.returncode, 0, syntax.stderr)

    def test_bootstrap_uses_shared_budget_registry_and_prepared_filesystem(self):
        options = vm_fixtures.VmInitTests._options
        split = render_vm_init_script(options())
        builder = render_vm_init_script(options(role="builder"))
        self.assertIn(' --memory-backing-hard-capacity-bytes "${UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES}"', split)
        self.assertIn(' --checkpoint-registry-url "${UCLOUD_STORAGE_NATIVE_REGISTRY_URL}"', split)
        self.assertIn("${UCLOUD_STORAGE_NATIVE_REPOSITORY}", split)
        self.assertIn("-m sandboxes.memory_filesystem", split)
        self.assertIn("ExecStartPre=/usr/bin/env PYTHONPATH=", split)
        self.assertIn('--storage-runtime-root "${UCLOUD_STORAGE_NATIVE_MOUNT_ROOT}/.runtime"', split)
        # Formatting is restricted to a newly-created owned image by the
        # dedicated provisioner, never inline shell device commands.
        self.assertEqual(split.count("mkfs"), builder.count("mkfs"))
        syntax = subprocess.run(["bash", "-n"], input=split, text=True, capture_output=True)
        self.assertEqual(syntax.returncode, 0, syntax.stderr)
        with self.assertRaises(ValueError):
            render_vm_init_script(options(role="builder", direct_ram_memory_backing=True))

    def test_cli_forwards_only_explicit_split_settings(self):
        with TemporaryDirectory() as raw:
            out = Path(raw) / "noded-standalone.json"
            rc = standalone_noded_config.main([
                "--output", str(out),
                "--deployment-id", "test",
                "--job-id", "job",
                "--node-id", "node-1",
                "--node-url", "http://10.0.0.1:8090",
                "--state-root", "/tmp/state",
                "--image-cache-root", "/tmp/images",
                "--volume-mount-root", "/tmp/mounts",
                "--storage-backend-socket", "/tmp/backend.sock",
                "--storage-backend-global-config", "/tmp/backend.json",
                "--storage-journal-path", "/tmp/journal.sqlite",
                "--storage-runtime-root", "/tmp/mounts/.runtime",
                "--storage-hard-capacity-bytes", "123456",
                "--runsc", "/tmp/runsc",
                "--runsc-commit", "a" * 40,
                "--init-binary", "/tmp/init",
                "--managed-init-binary", "/tmp/managed-init",
                "--total-vcpu", "4",
                "--total-memory-mb", "8192",
                "--total-disk-mb", "32768",
                "--memory-backing-hard-capacity-bytes", "123456",
                "--application-memory-root", "/run/test-memory",
                "--checkpoint-registry-url", "http://registry:5000",
                "--checkpoint-registry-repository", "snapshots/memory-checkpoints",
            ])
            self.assertEqual(rc, 0)
            cfg = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(cfg["create"]["application_memory_root"], "/run/test-memory")
        self.assertEqual(cfg["create"]["memory_backing_hard_capacity_bytes"], 123456)
        self.assertTrue(cfg["create"]["split_memory_backing"])
        self.assertEqual(cfg["checkpoint_registry_url"], "http://registry:5000")
        self.assertEqual(cfg["checkpoint_registry_repository"], "snapshots/memory-checkpoints")

    def test_imported_split_workspace_discards_only_inactive_overlay_scratch(self):
        from tests.test_image_rootfs import Overlay2Runner, image_store
        from sandboxes.image_rootfs import OverlayRootfsManager
        from sandboxes.checkpoint_components import MemoryBackingRef
        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            runner = Overlay2Runner(root / "docker")
            workspace = root / "quota" / "workspace-sandbox.sandbox-1"
            make_dirs(workspace / "upper")
            (workspace / "work").mkdir()
            (workspace / "work" / "stale").write_text("source scratch")
            (workspace / "upper" / "data").write_text("keep")
            store = image_store(root, runner)
            manager = OverlayRootfsManager(store, writable_root=root / "quota",
                bundle_root=root / "bundles", runner=runner, require_precreated_writable=True)
            memory = MemoryBackingRef("sandbox.sandbox-1", 1024 ** 3)
            with manager.resolve("example/image:latest") as image:
                lease = manager.prepare(sandbox_id="sandbox", sandbox_generation=1, image=image,
                    config_template={"root": {}, "annotations": {
                        "dev.gvisor.internal.application-memory-directory": memory.allocation_id}},
                    imported_parked=True, workspace_directory=workspace.name, memory=memory)
            self.assertFalse((workspace / "work" / "stale").exists())
            live = workspace / "work" / "live"
            live.write_text("active scratch")
            manager.resume_sandbox(lease.sandbox)
            self.assertTrue(live.exists(), "idempotent resume must not remove live overlay work")
            manager.park_sandbox(lease.sandbox)
            manager.resume_sandbox(lease.sandbox)
            self.assertFalse(live.exists(), "a remount must discard captured stale work")
            self.assertEqual((workspace / "upper" / "data").read_text(), "keep")
            manager.release(lease)
