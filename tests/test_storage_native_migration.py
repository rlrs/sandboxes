from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import time
import unittest

from sandboxes.storage_native_migration import (
    StorageNativeMigration,
    StorageNativeSandboxManifest,
)
from sandboxes.hibernation import (
    HibernationArtifactFile,
    HibernationFileRole,
    HibernationManifest,
    HibernationRuntimeFingerprint,
    LocalHibernationArtifactFile,
)
from sandboxes.sandbox import SandboxSecuritySpec, SandboxSpec, sandbox_spec_fingerprint
from sandboxes.storage_native_registry import (
    PublishedStorageLayer,
    StorageSnapshotPublication,
)
from tests.support import make_dirs


@dataclass(frozen=True)
class _FakeRegistration:
    spec: SandboxSpec
    sandbox_generation: int
    operation_id: str
    runtime_compatibility_sha256: str
    phase: str
    revision: int
    created_ns: int
    updated_ns: int
    quota_project_id: int | None = None
    quota_total_mb: int | None = None
    quota_path: str = ""
    image_id: str = ""
    rootfs_sha256: str = ""
    container_id: str = ""
    bundle: str = ""
    memory_directory: str = ""

    @property
    def sandbox_id(self) -> str:
        return self.spec.id

    @property
    def spec_sha256(self) -> str:
        return sandbox_spec_fingerprint(self.spec)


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

    def make_source(
        self,
        root: Path,
    ) -> tuple[_FakeRegistration, HibernationManifest, Path]:
        spec = self.spec()
        runtime = self.runtime()
        container_id = hashlib.sha256(b"sandbox:7").hexdigest()
        incarnation = root / "sandbox.sandbox-7"
        generation = incarnation / "hibernate-3"
        make_dirs(generation)

        memory = generation / "application_memory.img"
        with memory.open("wb") as handle:
            handle.write(b"begin")
            handle.seek(16 * 1024 * 1024 - 3)
            handle.write(b"end")
        checkpoint = generation / "checkpoint.img"
        checkpoint.write_bytes(b"kernel-state")
        allocator = generation / "pages_meta.img"
        allocator.write_bytes(b"allocator-state")
        files = (
            LocalHibernationArtifactFile.from_path(
                memory,
                role=HibernationFileRole.MAIN_MEMORY,
            ),
            LocalHibernationArtifactFile.from_path(
                checkpoint,
                role=HibernationFileRole.KERNEL_STATE,
            ),
            LocalHibernationArtifactFile.from_path(
                allocator,
                role=HibernationFileRole.ALLOCATOR_METADATA,
            ),
        )
        manifest = HibernationManifest(
            sandbox_id=spec.id,
            sandbox_generation=7,
            hibernation_generation=3,
            operation_id="park:test",
            spec_sha256=sandbox_spec_fingerprint(spec),
            container_id=container_id,
            created_ns=time.time_ns(),
            runtime=runtime,
            files=files,
            managed_process_sha256="a" * 64,
        )
        registration = _FakeRegistration(
            spec=spec,
            sandbox_generation=7,
            operation_id="create:7",
            runtime_compatibility_sha256=runtime.node_compatibility_sha256,
            phase="owned",
            revision=4,
            created_ns=time.time_ns(),
            updated_ns=time.time_ns(),
            quota_project_id=200_007,
            quota_total_mb=4096,
            quota_path=str(incarnation),
            image_id="sha256:" + "2" * 64,
            rootfs_sha256=runtime.rootfs_sha256,
            container_id=container_id,
            bundle=str(root / "bundles" / "sandbox.sandbox-7"),
            memory_directory="sandbox.sandbox-7",
        )
        return registration, manifest, incarnation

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
        with TemporaryDirectory() as raw:
            root = Path(raw).resolve()
            source_root = root / "source"
            make_dirs(source_root)
            registration, source_manifest, _source = self.make_source(source_root)
            portable = StorageNativeSandboxManifest.from_local(
                registration,
                source_manifest,
                source_guest_ip=None,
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
