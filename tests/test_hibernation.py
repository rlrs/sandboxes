from dataclasses import replace
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from sandboxes.hibernation import (
    HibernationDiskReservation,
    HibernationFileRole,
    HibernationManifest,
    HibernationRuntimeFingerprint,
    HibernationValidationError,
    LocalHibernationArtifactFile,
    hibernation_disk_reservation_mb,
)


DIGEST_A = "a" * 64
DIGEST_B = "b" * 64
DIGEST_C = "c" * 64
CONTAINER_ID = "d" * 64
RUNSC_COMMIT = "e" * 40


class HibernationTests(unittest.TestCase):
    def test_disk_guarantee_retains_allocator_growth_and_private_capture_overlap(self):
        # The pinned allocator needs a growth chunk even exactly at its chunk
        # boundary. Typical sparse usage must not under-reserve that case.
        below = HibernationDiskReservation.for_sandbox(memory_mb=1023, writable_disk_mb=4096)
        boundary = HibernationDiskReservation.for_sandbox(memory_mb=1024, writable_disk_mb=4096)
        self.assertEqual(below.memory_backing_mb, 1024)
        self.assertEqual(boundary.memory_backing_mb, 2048)
        self.assertEqual(boundary.private_checkpoint_mb, 1024)
        self.assertEqual(boundary.total_mb, 7232)
        self.assertEqual(hibernation_disk_reservation_mb(memory_mb=1024, writable_disk_mb=4096),
                         boundary.total_mb)
        with self.assertRaises(ValueError):
            HibernationDiskReservation(4096, 2048, -1, 64)

    def _runtime(self) -> HibernationRuntimeFingerprint:
        return HibernationRuntimeFingerprint(
            runsc_sha256=DIGEST_A,
            runsc_commit=RUNSC_COMMIT,
            platform="systrap",
            architecture="x86_64",
            page_size=4096,
            cpu_features_sha256=DIGEST_B,
            boot_config_sha256=DIGEST_C,
            rootfs_sha256=DIGEST_A,
        )

    def _manifest(
        self, root: Path, *, operation_id: str = "park:1"
    ) -> HibernationManifest:
        paths = {
            HibernationFileRole.MAIN_MEMORY: root / "application_memory.img",
            HibernationFileRole.KERNEL_STATE: root / "checkpoint.img",
            HibernationFileRole.ALLOCATOR_METADATA: root / "pages_meta.img",
        }
        paths[HibernationFileRole.MAIN_MEMORY].write_bytes(b"memory")
        paths[HibernationFileRole.KERNEL_STATE].write_bytes(b"kernel")
        paths[HibernationFileRole.ALLOCATOR_METADATA].write_bytes(b"metadata")
        return HibernationManifest(
            sandbox_id="sandbox-1",
            sandbox_generation=7,
            hibernation_generation=1,
            operation_id=operation_id,
            spec_sha256=DIGEST_B,
            container_id=CONTAINER_ID,
            created_ns=1,
            runtime=self._runtime(),
            files=tuple(
                LocalHibernationArtifactFile.from_path(path, role=role)
                for role, path in paths.items()
            ),
            managed_process_sha256=DIGEST_C,
        )

    def test_manifest_round_trip_and_metadata_tampering(self) -> None:
        with TemporaryDirectory() as raw_dir:
            root = Path(raw_dir)
            manifest = self._manifest(root)
            restored = HibernationManifest.from_dict(manifest.to_dict())
            self.assertEqual(restored, manifest)

            tampered = manifest.to_dict()
            tampered["sandbox_generation"] = 8
            with self.assertRaisesRegex(ValueError, "digest does not match"):
                HibernationManifest.from_dict(tampered)

    def test_manifest_validates_runtime_and_sandbox_identity(self) -> None:
        with TemporaryDirectory() as raw_dir:
            manifest = self._manifest(Path(raw_dir))
            manifest.validate_identity(
                sandbox_id="sandbox-1",
                sandbox_generation=7,
                spec_sha256=DIGEST_B,
                runtime_sha256=manifest.runtime.digest,
            )
            with self.assertRaises(HibernationValidationError):
                manifest.validate_identity(
                    sandbox_id="sandbox-1",
                    sandbox_generation=7,
                    spec_sha256=DIGEST_B,
                    runtime_sha256=DIGEST_C,
                )

    def test_node_compatibility_excludes_only_sandbox_rootfs(self) -> None:
        runtime = self._runtime()
        self.assertEqual(
            replace(runtime, rootfs_sha256=DIGEST_C).node_compatibility_sha256,
            runtime.node_compatibility_sha256,
        )
        for field, value in (
            ("runsc_sha256", DIGEST_C),
            ("runsc_commit", "f" * 40),
            ("boot_config_sha256", DIGEST_A),
        ):
            with self.subTest(field=field):
                self.assertNotEqual(
                    replace(runtime, **{field: value}).node_compatibility_sha256,
                    runtime.node_compatibility_sha256,
                )

    def test_manifest_validates_exact_file_identity_without_hashing_contents(
        self,
    ) -> None:
        with TemporaryDirectory() as raw_dir:
            root = Path(raw_dir)
            manifest = self._manifest(root)
            manifest.validate_files(root)

            memory = root / "application_memory.img"
            replacement = root / "replacement"
            replacement.write_bytes(memory.read_bytes())
            os.replace(replacement, memory)
            with self.assertRaisesRegex(HibernationValidationError, "identity changed"):
                manifest.validate_files(root)

    def test_storage_native_manifest_allows_device_reassignment_only(self) -> None:
        with TemporaryDirectory() as raw_dir:
            root = Path(raw_dir)
            manifest = self._manifest(root)
            remounted = replace(
                manifest,
                files=tuple(
                    replace(item, device=item.device + 1) for item in manifest.files
                ),
            )

            with self.assertRaisesRegex(
                HibernationValidationError,
                "identity changed",
            ):
                remounted.validate_files(root)
            remounted.validate_files(root, require_stable_device=False)

            changed_inode = root / "replacement"
            memory = root / "application_memory.img"
            changed_inode.write_bytes(memory.read_bytes())
            os.replace(changed_inode, memory)
            with self.assertRaisesRegex(
                HibernationValidationError,
                "identity changed",
            ):
                remounted.validate_files(root, require_stable_device=False)

    def test_manifest_rejects_symlinked_artifact(self) -> None:
        with TemporaryDirectory() as raw_dir:
            root = Path(raw_dir)
            manifest = self._manifest(root)
            memory = root / "application_memory.img"
            target = root / "target"
            os.replace(memory, target)
            memory.symlink_to(target.name)
            with self.assertRaisesRegex(HibernationValidationError, "safely open"):
                manifest.validate_files(root)

    def test_manifest_schema_is_strict(self) -> None:
        with TemporaryDirectory() as raw_dir:
            manifest = self._manifest(Path(raw_dir))
            raw = manifest.to_dict()
            raw["unexpected"] = True
            with self.assertRaisesRegex(ValueError, "invalid schema"):
                HibernationManifest.from_dict(raw)
            raw = manifest.to_dict()
            raw.pop("managed_process_sha256")
            with self.assertRaisesRegex(ValueError, "invalid schema"):
                HibernationManifest.from_dict(raw)
            raw = manifest.to_dict()
            raw["version"] = 1
            with self.assertRaisesRegex(ValueError, "unsupported"):
                HibernationManifest.from_dict(raw)
            raw = manifest.to_dict()
            local = raw["files"][0]
            local.update(local.pop("artifact"))
            with self.assertRaisesRegex(ValueError, "invalid schema"):
                HibernationManifest.from_dict(raw)


if __name__ == "__main__":
    unittest.main()
