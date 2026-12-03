from __future__ import annotations

from dataclasses import dataclass
import hashlib
import ipaddress
import json
from typing import Any

from .checkpoint_components import MemoryBackingRef, WorkspaceCaptureRef
from .checkpoint_registry import CheckpointReference, MemoryArtifactPublication, OCI_INDEX, MAX_HEADER
from .relay_network import NETWORK_CIDR
from .hibernation import (
    HIBERNATION_COMPLETE_NAME,
    HIBERNATION_MANIFEST_NAME,
    HibernationArtifactFile,
    HibernationManifest,
    HibernationRuntimeFingerprint,
    _validate_artifact_inventory,
    _validate_digest,
    _validate_digest_or_empty,
    _validate_positive_int,
    _validate_safe_id,
)
from .sandbox import SandboxSpec, sandbox_spec_fingerprint
from .storage_native_registry import StorageSnapshotPublication


STORAGE_NATIVE_RUNTIME_SCHEMA = "storage-native-runtime-v2"
STORAGE_NATIVE_MIGRATION_SCHEMA = "storage-native-v1"
SPLIT_RUNTIME_SCHEMA = "storage-native-runtime-v3"
SPLIT_MIGRATION_SCHEMA = "storage-native-v3"
SUPPORTED_STORAGE_NATIVE_MIGRATION_SCHEMAS = frozenset({STORAGE_NATIVE_MIGRATION_SCHEMA, SPLIT_MIGRATION_SCHEMA})
MIGRATION_CONNECTION_POLICY_DISCONNECT = "disconnect"
MIGRATION_CONNECTION_POLICY_NONE = "none"


class StorageNativeMigrationError(RuntimeError):
    pass


def _canonical_json(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=True,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("ascii")


@dataclass(frozen=True)
class StorageNativeSandboxManifest:
    spec: SandboxSpec
    sandbox_generation: int
    create_operation_id: str
    hibernation_generation: int
    park_operation_id: str
    captured_ns: int
    runtime: HibernationRuntimeFingerprint
    source_manifest_sha256: str
    source_guest_ip: str | None
    connection_policy: str
    files: tuple[HibernationArtifactFile, ...]
    managed_process_sha256: str = ""
    schema: str = STORAGE_NATIVE_RUNTIME_SCHEMA
    workspace: WorkspaceCaptureRef | None = None
    memory: MemoryBackingRef | None = None

    def __post_init__(self) -> None:
        if self.schema not in {STORAGE_NATIVE_RUNTIME_SCHEMA, SPLIT_RUNTIME_SCHEMA}:
            raise ValueError("unsupported storage-native runtime schema")
        if self.schema == SPLIT_RUNTIME_SCHEMA:
            if not isinstance(self.workspace, WorkspaceCaptureRef) or not isinstance(self.memory, MemoryBackingRef):
                raise ValueError("split checkpoint requires both component identities")
        elif self.workspace is not None or self.memory is not None:
            raise ValueError("legacy checkpoint cannot carry split components")
        self.spec.validate()
        _validate_positive_int("sandbox generation", self.sandbox_generation)
        _validate_positive_int("hibernation generation", self.hibernation_generation)
        _validate_safe_id("create operation", self.create_operation_id)
        _validate_safe_id("park operation", self.park_operation_id)
        _validate_positive_int("capture timestamp", self.captured_ns)
        _validate_digest("source manifest digest", self.source_manifest_sha256)
        _validate_digest_or_empty("managed-process digest", self.managed_process_sha256)
        expected_connection_policy = (
            MIGRATION_CONNECTION_POLICY_NONE
            if self.spec.network == "none"
            else MIGRATION_CONNECTION_POLICY_DISCONNECT
        )
        if self.connection_policy != expected_connection_policy:
            raise ValueError(
                "direct migration connection policy does not match sandbox networking"
            )
        if self.source_guest_ip is not None and not isinstance(
            self.source_guest_ip, str
        ):
            raise ValueError("source guest IP is invalid")
        if self.spec.network == "none":
            if self.source_guest_ip is not None:
                raise ValueError(
                    "network=none migration cannot carry a source guest IP"
                )
        else:
            if self.source_guest_ip is None:
                raise ValueError("networked migration requires its source guest IP")
            try:
                source_guest_ip = ipaddress.ip_address(self.source_guest_ip)
            except ValueError as exc:
                raise ValueError("source guest IP is invalid") from exc
            if not isinstance(source_guest_ip, ipaddress.IPv4Address):
                raise ValueError("source guest IP must be IPv4")
            if source_guest_ip not in NETWORK_CIDR:
                raise ValueError("source guest IP is outside the direct network")
        if any(not isinstance(item, HibernationArtifactFile) for item in self.files):
            raise ValueError("direct migration artifact metadata is invalid")
        _validate_artifact_inventory("direct migration", self.files)

    @property
    def sandbox_id(self) -> str:
        return self.spec.id

    @property
    def spec_sha256(self) -> str:
        return sandbox_spec_fingerprint(self.spec)

    def to_dict(self) -> dict[str, Any]:
        result = {
            "captured_ns": self.captured_ns,
            "create_operation_id": self.create_operation_id,
            "files": [item.to_dict() for item in self.files],
            "hibernation_generation": self.hibernation_generation,
            "managed_process_sha256": self.managed_process_sha256,
            "park_operation_id": self.park_operation_id,
            "connection_policy": self.connection_policy,
            "runtime": self.runtime.to_dict(),
            "sandbox_generation": self.sandbox_generation,
            "schema": self.schema,
            "source_manifest_sha256": self.source_manifest_sha256,
            "source_guest_ip": self.source_guest_ip,
            "spec": self.spec.to_dict(),
            "spec_sha256": self.spec_sha256,
        }
        if self.schema == SPLIT_RUNTIME_SCHEMA:
            result.update(workspace=self.workspace.to_dict(), memory=self.memory.to_dict())
        return result

    @classmethod
    def from_dict(cls, raw: object) -> "StorageNativeSandboxManifest":
        required_keys = {
            "captured_ns",
            "create_operation_id",
            "files",
            "hibernation_generation",
            "managed_process_sha256",
            "park_operation_id",
            "connection_policy",
            "runtime",
            "sandbox_generation",
            "schema",
            "source_manifest_sha256",
            "source_guest_ip",
            "spec",
            "spec_sha256",
        }
        if isinstance(raw, dict) and raw.get("schema") == SPLIT_RUNTIME_SCHEMA:
            required_keys |= {"workspace", "memory"}
        if not isinstance(raw, dict) or set(raw) != required_keys:
            raise ValueError("direct migration manifest has an invalid schema")
        files = raw["files"]
        if not isinstance(files, list):
            raise ValueError("direct migration files must be a list")
        manifest = cls(
            spec=SandboxSpec.from_dict(raw["spec"]),
            sandbox_generation=raw["sandbox_generation"],
            create_operation_id=raw["create_operation_id"],
            hibernation_generation=raw["hibernation_generation"],
            park_operation_id=raw["park_operation_id"],
            connection_policy=raw["connection_policy"],
            captured_ns=raw["captured_ns"],
            runtime=HibernationRuntimeFingerprint.from_dict(raw["runtime"]),
            source_manifest_sha256=raw["source_manifest_sha256"],
            source_guest_ip=raw["source_guest_ip"],
            files=tuple(HibernationArtifactFile.from_dict(item) for item in files),
            managed_process_sha256=raw["managed_process_sha256"],
            schema=raw["schema"],
            workspace=(WorkspaceCaptureRef.from_dict(raw["workspace"]) if raw["schema"] == SPLIT_RUNTIME_SCHEMA else None),
            memory=(MemoryBackingRef.from_dict(raw["memory"]) if raw["schema"] == SPLIT_RUNTIME_SCHEMA else None),
        )
        if raw["spec_sha256"] != manifest.spec_sha256:
            raise ValueError("direct migration spec digest does not match")
        return manifest

    @classmethod
    def from_local(
        cls,
        registration: Any,
        manifest: HibernationManifest,
        *,
        source_guest_ip: str | None,
    ) -> "StorageNativeSandboxManifest":
        manifest.validate_identity(
            sandbox_id=registration.sandbox_id,
            sandbox_generation=registration.sandbox_generation,
            spec_sha256=registration.spec_sha256,
            runtime_sha256=manifest.runtime.digest,
        )
        expected_container_id = hashlib.sha256(
            (f"{registration.sandbox_id}:" f"{registration.sandbox_generation}").encode(
                "utf-8"
            )
        ).hexdigest()
        if (
            registration.phase != "owned"
            or registration.runtime_compatibility_sha256
            != manifest.runtime.node_compatibility_sha256
            or registration.rootfs_sha256 != manifest.runtime.rootfs_sha256
            or registration.container_id != manifest.container_id
            or registration.container_id != expected_container_id
        ):
            raise StorageNativeMigrationError(
                "source registration has another runtime compatibility"
            )
        return cls(
            spec=registration.spec,
            sandbox_generation=registration.sandbox_generation,
            create_operation_id=registration.operation_id,
            hibernation_generation=manifest.hibernation_generation,
            park_operation_id=manifest.operation_id,
            captured_ns=manifest.created_ns,
            runtime=manifest.runtime,
            source_manifest_sha256=manifest.metadata_sha256,
            source_guest_ip=source_guest_ip,
            connection_policy=(
                MIGRATION_CONNECTION_POLICY_NONE
                if registration.spec.network == "none"
                else MIGRATION_CONNECTION_POLICY_DISCONNECT
            ),
            files=tuple(item.artifact for item in manifest.files),
            managed_process_sha256=manifest.managed_process_sha256,
            schema=SPLIT_RUNTIME_SCHEMA if manifest.version == 3 else STORAGE_NATIVE_RUNTIME_SCHEMA,
            workspace=manifest.workspace,
            memory=manifest.memory,
        )


@dataclass(frozen=True)
class StorageNativeMigration:
    """Portable runtime metadata fenced to one durable block publication."""

    manifest: StorageNativeSandboxManifest
    publication: StorageSnapshotPublication
    schema: str = STORAGE_NATIVE_MIGRATION_SCHEMA
    memory_publication: MemoryArtifactPublication | None = None
    checkpoint_publication: CheckpointReference | None = None

    def __post_init__(self) -> None:
        if self.schema not in {STORAGE_NATIVE_MIGRATION_SCHEMA, SPLIT_MIGRATION_SCHEMA}:
            raise ValueError("unsupported storage-native migration schema")
        if self.schema == SPLIT_MIGRATION_SCHEMA:
            if (self.manifest.schema != SPLIT_RUNTIME_SCHEMA
                    or not isinstance(self.memory_publication, MemoryArtifactPublication)
                    or not isinstance(self.checkpoint_publication, CheckpointReference)):
                raise ValueError("split migration requires a complete two-component publication")
            if (self.publication.backend != "registry"
                    or self.checkpoint_publication.repository != self.publication.repository
                    or self.memory_publication.reference.repository != self.publication.repository
                    or self.memory_publication.source_manifest_sha256 != self.manifest.source_manifest_sha256
                    or self.checkpoint_publication.media_type != OCI_INDEX):
                raise ValueError("split migration components do not share one identity")
            expected_files = {file.name: file.logical_bytes for file in self.manifest.files}
            actual_files = {file.name: file.logical_bytes for file in self.memory_publication.files
                            if file.name not in {HIBERNATION_MANIFEST_NAME, HIBERNATION_COMPLETE_NAME}}
            if actual_files != expected_files or not {
                HIBERNATION_MANIFEST_NAME, HIBERNATION_COMPLETE_NAME
            } <= {file.name for file in self.memory_publication.files}:
                raise ValueError("split migration memory inventory is incomplete")
            if (sum(file.logical_bytes for file in self.memory_publication.files) > self.manifest.memory.quota_bytes
                    or any(file.logical_bytes > MAX_HEADER for file in self.memory_publication.files
                           if file.name in {HIBERNATION_MANIFEST_NAME, HIBERNATION_COMPLETE_NAME})):
                raise ValueError("split migration memory inventory exceeds its quota")
        elif (self.manifest.schema != STORAGE_NATIVE_RUNTIME_SCHEMA
              or self.memory_publication is not None or self.checkpoint_publication is not None):
            raise ValueError("legacy migration cannot omit or carry split components")
        if self.publication.virtual_size <= 0:
            raise ValueError("storage-native migration has no virtual size")

    @property
    def reference(self):
        return self.checkpoint_publication or self.publication

    @property
    def references(self):
        if self.schema == SPLIT_MIGRATION_SCHEMA:
            return (self.checkpoint_publication, self.publication, self.memory_publication.reference)
        return (self.publication,)

    @property
    def sha256(self) -> str:
        return hashlib.sha256(_canonical_json(self.to_dict())).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        result = {
            "manifest": self.manifest.to_dict(),
            "publication": self.publication.to_dict(),
            "schema": self.schema,
        }
        if self.schema == SPLIT_MIGRATION_SCHEMA:
            result.update(memory_publication=self.memory_publication.to_dict(),
                          checkpoint_publication=self.checkpoint_publication.to_dict())
        return result

    @classmethod
    def from_dict(cls, raw: object) -> "StorageNativeMigration":
        required = {"manifest", "publication", "schema"}
        split = isinstance(raw, dict) and raw.get("schema") == SPLIT_MIGRATION_SCHEMA
        if split:
            required |= {"memory_publication", "checkpoint_publication"}
        if not isinstance(raw, dict) or set(raw) != required:
            raise ValueError("storage-native migration has an invalid schema")
        return cls(
            manifest=StorageNativeSandboxManifest.from_dict(raw["manifest"]),
            publication=StorageSnapshotPublication.from_dict(raw["publication"]),
            schema=str(raw["schema"]),
            memory_publication=MemoryArtifactPublication.from_dict(raw["memory_publication"]) if split else None,
            checkpoint_publication=CheckpointReference.from_dict(raw["checkpoint_publication"]) if split else None,
        )
