import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from sandboxes.gvisor_distribution import (
    GVISOR_COMMIT,
    GVISOR_SIDECARS,
    distribution_files,
    installed_sidecar_fingerprints,
)


class GvisorDistributionTests(unittest.TestCase):
    def fixture(self, root):
        files = {}
        for name in ["runsc", *(f"gvisor-bin/{n}" for n in GVISOR_SIDECARS)]:
            path = root / name
            path.parent.mkdir(exist_ok=True)
            data = name.encode()
            path.write_bytes(data)
            path.chmod(0o755)
            files[name] = {
                "size": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        manifest = {"schema": 2, "gvisor_commit": GVISOR_COMMIT, "files": files}
        (root / "build-manifest.json").write_text(json.dumps(manifest))
        return root / "runsc"

    def test_complete_distribution_and_tampering(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runsc = self.fixture(root)
            self.assertEqual(
                len(distribution_files(runsc, GVISOR_COMMIT)), len(GVISOR_SIDECARS)
            )
            (root / "gvisor-bin/gvisor_sentry").write_bytes(b"wrong")
            with self.assertRaisesRegex(ValueError, "mismatch"):
                distribution_files(runsc, GVISOR_COMMIT)

    def test_rejects_missing_extra_symlink_and_nonexecutable_companions(self):
        for kind in ("missing", "extra", "symlink", "nonexecutable"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                runsc = self.fixture(root)
                sentry = root / "gvisor-bin/gvisor_sentry"
                if kind == "missing":
                    sentry.unlink()
                elif kind == "extra":
                    (sentry.parent / "unexpected").write_bytes(b"x")
                elif kind == "symlink":
                    content = sentry.read_bytes()
                    sentry.unlink()
                    (root / "elsewhere").write_bytes(content)
                    sentry.symlink_to(root / "elsewhere")
                else:
                    sentry.chmod(0o644)
                with self.assertRaises(ValueError):
                    distribution_files(runsc, GVISOR_COMMIT)

    def test_only_the_pinned_commit_with_its_manifest_is_accepted(self):
        with tempfile.TemporaryDirectory() as directory:
            runsc = Path(directory) / "runsc"
            runsc.write_bytes(b"runsc")
            with self.assertRaisesRegex(ValueError, "build manifest"):
                distribution_files(runsc, GVISOR_COMMIT)
            runsc = self.fixture(Path(directory))
            for check in (distribution_files, installed_sidecar_fingerprints):
                with self.subTest(check=check.__name__), self.assertRaisesRegex(ValueError, "pinned"):
                    check(runsc, "9" * 40)

    def test_companion_change_changes_installed_checkpoint_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runsc = self.fixture(root)
            before = installed_sidecar_fingerprints(runsc, GVISOR_COMMIT)
            original_runsc = runsc.read_bytes()
            (root / "gvisor-bin/gvisor_sentry").write_bytes(b"different sentry")
            after = installed_sidecar_fingerprints(runsc, GVISOR_COMMIT)
            self.assertEqual(runsc.read_bytes(), original_runsc)
            self.assertNotEqual(before, after)

    def test_node_fences_same_runsc_with_changed_companion(self):
        from sandboxes.standalone_noded_config import boot_config_sha256

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runsc = self.fixture(root)

            def boot_config():
                return boot_config_sha256(runsc, GVISOR_COMMIT, network="none",
                                          ram_backing=False)

            before = boot_config()
            (root / "gvisor-bin/gvisor_sentry").write_bytes(b"changed kernel")
            self.assertNotEqual(boot_config(), before)
