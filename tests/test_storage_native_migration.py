import time
import unittest

from sandboxes.storage_native_migration import (
    MIGRATION_CONNECTION_POLICY_NONE,
    StorageNativeMigration,
    StorageNativeSandboxManifest,
)
from sandboxes.hibernation import (
    HibernationArtifactFile,
    HibernationFileRole,
    HibernationRuntimeFingerprint,
)
from sandboxes.sandbox import SandboxSecuritySpec, SandboxSpec
from sandboxes.storage_native_registry import (
    PublishedStorageLayer,
    StorageSnapshotPublication,
)


TEST_TIER = "contract"


class StorageNativeMigrationTests(unittest.TestCase):
    @staticmethod
    def runtime() -> HibernationRuntimeFingerprint:
        return HibernationRuntimeFingerprint(
            runsc_sha256="a" * 64,
            runsc_commit="b" * 40,
            platform="systrap",
            architecture="x86_64",
            page_size=4096,
            cpu_features_sha256="c" * 64,
            boot_config_sha256="d" * 64,
            rootfs_sha256="e" * 64,
        )

    @staticmethod
    def spec() -> SandboxSpec:
        return SandboxSpec(
            id="sandbox",
            image="registry/image@sha256:" + "f" * 64,
            memory_mb=1024,
            disk_mb=2048,
            network="none",
            security=SandboxSecuritySpec(init=False),
        )

    @staticmethod
    def portable_files() -> tuple[HibernationArtifactFile, ...]:
        return tuple(
            HibernationArtifactFile(name, role, 1, 1)
            for name, role in (
                ("application_memory.img", HibernationFileRole.MAIN_MEMORY),
                ("checkpoint.img", HibernationFileRole.KERNEL_STATE),
                ("pages_meta.img", HibernationFileRole.ALLOCATOR_METADATA),
            )
        )

    def test_storage_snapshot_metadata_round_trips_and_rejects_legacy_schema(self) -> None:
        portable = StorageNativeSandboxManifest(
            spec=self.spec(),
            sandbox_generation=7,
            create_operation_id="create:7",
            hibernation_generation=3,
            park_operation_id="park:test",
            captured_ns=time.time_ns(),
            runtime=self.runtime(),
            source_manifest_sha256="1" * 64,
            source_guest_ip=None,
            connection_policy=MIGRATION_CONNECTION_POLICY_NONE,
            files=self.portable_files(),
            managed_process_sha256="a" * 64,
        )
        legacy = portable.to_dict()
        legacy["schema"] = "storage-native-runtime-v1"
        with self.assertRaisesRegex(ValueError, "unsupported"):
            StorageNativeSandboxManifest.from_dict(legacy)
        migration = StorageNativeMigration(
            manifest=portable,
            publication=StorageSnapshotPublication(
                manifest_digest="sha256:" + "1" * 64,
                tag="snapshot",
                repository="snapshots",
                repo_blob_url="https://registry/v2/snapshots/blobs",
                virtual_size=4096,
                layers=(
                    PublishedStorageLayer(
                        digest="sha256:" + "2" * 64,
                        size=4096,
                    ),
                ),
            ),
        )
        self.assertEqual(
            StorageNativeMigration.from_dict(migration.to_dict()),
            migration,
        )

    def test_networked_manifest_requires_disconnect_policy_and_source_ip(
        self,
    ) -> None:
        spec = SandboxSpec(
            id="sandbox",
            image="registry/image@sha256:" + "f" * 64,
            memory_mb=1024,
            disk_mb=2048,
            network="bridge",
            security=SandboxSecuritySpec(init=False),
        )
        with self.assertRaisesRegex(ValueError, "source guest IP"):
            StorageNativeSandboxManifest(
                spec=spec,
                sandbox_generation=7,
                create_operation_id="create:7",
                hibernation_generation=3,
                park_operation_id="park:test",
                captured_ns=time.time_ns(),
                runtime=self.runtime(),
                source_manifest_sha256="a" * 64,
                source_guest_ip=None,
                connection_policy="disconnect",
                files=self.portable_files(),
            )

    def test_runtime_manifest_requires_positive_sandbox_generation(self) -> None:
        runtime = self.runtime()
        with self.assertRaisesRegex(ValueError, "sandbox generation.*positive"):
            StorageNativeSandboxManifest(
                spec=self.spec(),
                sandbox_generation=0,
                create_operation_id="create:zero",
                hibernation_generation=1,
                park_operation_id="park:zero",
                captured_ns=1,
                runtime=runtime,
                source_manifest_sha256="a" * 64,
                source_guest_ip=None,
                connection_policy="none",
                files=self.portable_files(),
            )


if __name__ == "__main__":
    unittest.main()
