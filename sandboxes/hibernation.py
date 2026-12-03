from __future__ import annotations

from .checkpoint_components import MemoryBackingRef, WorkspaceCaptureRef

from dataclasses import dataclass, fields
from enum import Enum
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Any, Sequence


MIB = 1024 * 1024
HIBERNATION_SCHEMA_VERSION = 1
HIBERNATION_MANIFEST_VERSION = 2
HIBERNATION_MANIFEST_NAME = "manifest.json"
HIBERNATION_COMPLETE_NAME = "COMPLETE"
HIBERNATION_ALLOCATOR_CHUNK_MB = 1024
HIBERNATION_FIXED_OVERHEAD_MB = 64
MAX_HIBERNATION_JSON_BYTES = 1024 * 1024

_SAFE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_SAFE_FILE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_COMMIT = re.compile(r"[0-9a-f]{40,64}\Z")
_RUNTIME_VALUE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}\Z")


class HibernationError(RuntimeError):
    pass


class HibernationConflictError(HibernationError):
    pass


class HibernationValidationError(HibernationError):
    pass


class HibernationFileRole(str, Enum):
    MAIN_MEMORY = "main-memory"
    KERNEL_STATE = "kernel-state"
    ALLOCATOR_METADATA = "allocator-metadata"
    PRIVATE_PAGES = "private-pages"


def _canonical_json(payload: object) -> bytes:
    return json.dumps(
        payload,
        ensure_ascii=True,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("ascii")


def _sha256_json(payload: object) -> str:
    return hashlib.sha256(_canonical_json(payload)).hexdigest()


def _require_exact_keys(
    label: str,
    raw: dict[str, Any],
    expected: set[str],
) -> None:
    actual = set(raw)
    if actual != expected:
        missing = sorted(expected - actual)
        extra = sorted(actual - expected)
        raise ValueError(
            f"{label} has invalid schema; missing={missing}, extra={extra}"
        )


def _validate_safe_id(label: str, value: object) -> str:
    if not isinstance(value, str) or not _SAFE_ID.fullmatch(value):
        raise ValueError(f"{label} must be a safe 1-128 character identifier")
    if value in {".", ".."}:
        raise ValueError(f"{label} cannot be '.' or '..'")
    return value


def _validate_digest(label: str, value: object) -> str:
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise ValueError(f"{label} must be a lowercase SHA-256 digest")
    return value


def _validate_digest_or_empty(label: str, value: object) -> str:
    if value == "":
        return ""
    return _validate_digest(label, value)


def _validate_runtime_value(label: str, value: object) -> str:
    if not isinstance(value, str) or not _RUNTIME_VALUE.fullmatch(value):
        raise ValueError(f"{label} contains unsupported characters")
    return value


def _validate_nonnegative_int(label: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{label} must be a non-negative integer")
    return value


def _validate_positive_int(label: str, value: object) -> int:
    value = _validate_nonnegative_int(label, value)
    if value == 0:
        raise ValueError(f"{label} must be positive")
    return value


@dataclass(frozen=True)
class HibernationRuntimeFingerprint:
    runsc_sha256: str
    runsc_commit: str
    platform: str
    architecture: str
    page_size: int
    cpu_features_sha256: str
    boot_config_sha256: str
    rootfs_sha256: str

    def __post_init__(self) -> None:
        _validate_digest("runsc_sha256", self.runsc_sha256)
        if not _COMMIT.fullmatch(self.runsc_commit):
            raise ValueError("runsc_commit must be 40-64 lowercase hex characters")
        for label, value in (
            ("platform", self.platform),
            ("architecture", self.architecture),
        ):
            _validate_runtime_value(label, value)
        _validate_positive_int("page_size", self.page_size)
        if self.page_size & (self.page_size - 1):
            raise ValueError("page_size must be a power of two")
        _validate_digest("cpu_features_sha256", self.cpu_features_sha256)
        _validate_digest("boot_config_sha256", self.boot_config_sha256)
        _validate_digest("rootfs_sha256", self.rootfs_sha256)

    @property
    def digest(self) -> str:
        return _sha256_json(self.to_dict())

    @property
    def node_compatibility_sha256(self) -> str:
        return _sha256_json(
            {
                "boot_config_sha256": self.boot_config_sha256,
                "runsc_commit": self.runsc_commit,
                "runsc_sha256": self.runsc_sha256,
            }
        )

    def to_dict(self) -> dict[str, Any]:
        return {item.name: getattr(self, item.name) for item in fields(self)}

    @classmethod
    def from_dict(cls, raw: object) -> "HibernationRuntimeFingerprint":
        if not isinstance(raw, dict):
            raise ValueError("runtime fingerprint must be a JSON object")
        _require_exact_keys(
            "runtime fingerprint", raw, {item.name for item in fields(cls)},
        )
        return cls(
            runsc_sha256=_validate_digest("runsc_sha256", raw["runsc_sha256"]),
            runsc_commit=str(raw["runsc_commit"]),
            platform=_validate_runtime_value("platform", raw["platform"]),
            architecture=_validate_runtime_value("architecture", raw["architecture"]),
            page_size=_validate_positive_int("page_size", raw["page_size"]),
            cpu_features_sha256=_validate_digest(
                "cpu_features_sha256", raw["cpu_features_sha256"]
            ),
            boot_config_sha256=_validate_digest(
                "boot_config_sha256", raw["boot_config_sha256"]
            ),
            rootfs_sha256=_validate_digest("rootfs_sha256", raw["rootfs_sha256"]),
        )


@dataclass(frozen=True)
class HibernationArtifactFile:
    name: str
    role: HibernationFileRole
    logical_bytes: int
    allocated_bytes: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.name, str)
            or not _SAFE_FILE_NAME.fullmatch(self.name)
            or self.name in {".", ".."}
            or "/" in self.name
        ):
            raise ValueError("artifact file name must be a safe basename")
        if not isinstance(self.role, HibernationFileRole):
            raise ValueError("artifact file role is invalid")
        _validate_nonnegative_int("artifact logical_bytes", self.logical_bytes)
        _validate_nonnegative_int("artifact allocated_bytes", self.allocated_bytes)

    def to_dict(self) -> dict[str, Any]:
        raw = {item.name: getattr(self, item.name) for item in fields(self)}
        return {**raw, "role": self.role.value}

    @classmethod
    def from_dict(cls, raw: object) -> "HibernationArtifactFile":
        if not isinstance(raw, dict):
            raise ValueError("artifact file must be a JSON object")
        _require_exact_keys("artifact file", raw, {item.name for item in fields(cls)})
        try:
            return cls(
                name=raw["name"],
                role=HibernationFileRole(raw["role"]),
                logical_bytes=raw["logical_bytes"],
                allocated_bytes=raw["allocated_bytes"],
            )
        except (TypeError, ValueError) as exc:
            raise ValueError("artifact file is invalid") from exc


@dataclass(frozen=True)
class LocalHibernationArtifactFile:
    artifact: HibernationArtifactFile
    device: int
    inode: int

    def __post_init__(self) -> None:
        if not isinstance(self.artifact, HibernationArtifactFile):
            raise ValueError("local artifact metadata is invalid")
        _validate_nonnegative_int("artifact device", self.device)
        _validate_positive_int("artifact inode", self.inode)

    @classmethod
    def from_path(
        cls,
        path: Path,
        *,
        role: HibernationFileRole,
    ) -> "LocalHibernationArtifactFile":
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
            raise ValueError(f"artifact file must be a regular file: {path.name}")
        return cls(
            artifact=HibernationArtifactFile(
                name=path.name,
                role=role,
                logical_bytes=info.st_size,
                allocated_bytes=info.st_blocks * 512,
            ),
            device=info.st_dev,
            inode=info.st_ino,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "artifact": self.artifact.to_dict(),
            "device": self.device,
            "inode": self.inode,
        }

    @classmethod
    def from_dict(cls, raw: object) -> "LocalHibernationArtifactFile":
        if not isinstance(raw, dict):
            raise ValueError("local artifact file must be a JSON object")
        _require_exact_keys("local artifact file", raw, {"artifact", "device", "inode"})
        return cls(
            artifact=HibernationArtifactFile.from_dict(raw["artifact"]),
            device=raw["device"],
            inode=raw["inode"],
        )


def _validate_artifact_inventory(
    label: str,
    files: Sequence[HibernationArtifactFile],
) -> None:
    if not files or len({item.name for item in files}) != len(files):
        raise ValueError(f"{label} artifact inventory is invalid")
    roles = [item.role for item in files]
    for required in (
        HibernationFileRole.MAIN_MEMORY,
        HibernationFileRole.KERNEL_STATE,
        HibernationFileRole.ALLOCATOR_METADATA,
    ):
        if roles.count(required) != 1:
            raise ValueError(f"{label} requires exactly one {required.value} file")


@dataclass(frozen=True)
class HibernationManifest:
    sandbox_id: str
    sandbox_generation: int
    hibernation_generation: int
    operation_id: str
    spec_sha256: str
    container_id: str
    created_ns: int
    runtime: HibernationRuntimeFingerprint
    files: tuple[LocalHibernationArtifactFile, ...]
    managed_process_sha256: str
    version: int = HIBERNATION_MANIFEST_VERSION
    workspace: WorkspaceCaptureRef | None = None
    memory: MemoryBackingRef | None = None

    def __post_init__(self) -> None:
        if self.version not in {2, 3}:
            raise ValueError("unsupported hibernation manifest version")
        if self.version == 2 and (self.workspace is not None or self.memory is not None):
            raise ValueError("legacy manifest cannot contain split components")
        if self.version == 3 and (
            not isinstance(self.workspace, WorkspaceCaptureRef)
            or not isinstance(self.memory, MemoryBackingRef)
        ):
            raise ValueError("split manifest requires both component identities")
        _validate_safe_id("sandbox_id", self.sandbox_id)
        _validate_positive_int("sandbox_generation", self.sandbox_generation)
        _validate_positive_int("hibernation_generation", self.hibernation_generation)
        _validate_safe_id("operation_id", self.operation_id)
        _validate_digest("spec_sha256", self.spec_sha256)
        if not re.fullmatch(r"[0-9a-f]{64}", self.container_id):
            raise ValueError("container_id must be a full lowercase Docker id")
        _validate_positive_int("created_ns", self.created_ns)
        if not isinstance(self.runtime, HibernationRuntimeFingerprint):
            raise ValueError("runtime fingerprint is invalid")
        _validate_digest_or_empty("managed_process_sha256", self.managed_process_sha256)
        if any(
            not isinstance(item, LocalHibernationArtifactFile) for item in self.files
        ):
            raise ValueError("hibernation manifest local artifact is invalid")
        _validate_artifact_inventory(
            "hibernation manifest", tuple(item.artifact for item in self.files)
        )

    def _unsigned_dict(self) -> dict[str, Any]:
        payload = {
            "container_id": self.container_id,
            "created_ns": self.created_ns,
            "files": [item.to_dict() for item in self.files],
            "hibernation_generation": self.hibernation_generation,
            "managed_process_sha256": self.managed_process_sha256,
            "operation_id": self.operation_id,
            "runtime": self.runtime.to_dict(),
            "sandbox_generation": self.sandbox_generation,
            "sandbox_id": self.sandbox_id,
            "spec_sha256": self.spec_sha256,
            "version": self.version,
        }
        if self.version == 3:
            payload["workspace"] = self.workspace.to_dict()
            payload["memory"] = self.memory.to_dict()
        return payload

    @property
    def metadata_sha256(self) -> str:
        return _sha256_json(self._unsigned_dict())

    def to_dict(self) -> dict[str, Any]:
        payload = self._unsigned_dict()
        payload["metadata_sha256"] = self.metadata_sha256
        return payload

    @classmethod
    def from_dict(cls, raw: object) -> "HibernationManifest":
        if not isinstance(raw, dict):
            raise ValueError("hibernation manifest must be a JSON object")
        required_keys = {item.name for item in fields(cls)} | {"metadata_sha256"}
        if raw.get("version") != 3:
            required_keys -= {"workspace", "memory"}
        if set(raw) != required_keys:
            raise ValueError("hibernation manifest has an invalid schema")
        files_raw = raw["files"]
        if not isinstance(files_raw, list):
            raise ValueError("hibernation manifest files must be a list")
        manifest = cls(
            workspace=WorkspaceCaptureRef.from_dict(raw["workspace"]) if raw["version"] == 3 else None,
            memory=MemoryBackingRef.from_dict(raw["memory"]) if raw["version"] == 3 else None,
            version=_validate_positive_int("manifest version", raw["version"]),
            sandbox_id=_validate_safe_id("sandbox_id", raw["sandbox_id"]),
            sandbox_generation=_validate_nonnegative_int(
                "sandbox_generation", raw["sandbox_generation"]
            ),
            hibernation_generation=_validate_positive_int(
                "hibernation_generation", raw["hibernation_generation"]
            ),
            operation_id=_validate_safe_id("operation_id", raw["operation_id"]),
            spec_sha256=_validate_digest("spec_sha256", raw["spec_sha256"]),
            container_id=str(raw["container_id"]),
            created_ns=_validate_positive_int("created_ns", raw["created_ns"]),
            runtime=HibernationRuntimeFingerprint.from_dict(raw["runtime"]),
            files=tuple(
                LocalHibernationArtifactFile.from_dict(item) for item in files_raw
            ),
            managed_process_sha256=_validate_digest_or_empty(
                "managed_process_sha256", raw["managed_process_sha256"]
            ),
        )
        supplied_digest = _validate_digest("metadata_sha256", raw["metadata_sha256"])
        if supplied_digest != manifest.metadata_sha256:
            raise ValueError("hibernation manifest metadata digest does not match")
        return manifest

    def validate_identity(
        self,
        *,
        sandbox_id: str,
        sandbox_generation: int,
        spec_sha256: str,
        runtime_sha256: str,
    ) -> None:
        expected = (
            _validate_safe_id("sandbox_id", sandbox_id),
            _validate_positive_int("sandbox_generation", sandbox_generation),
            _validate_digest("spec_sha256", spec_sha256),
            _validate_digest("runtime_sha256", runtime_sha256),
        )
        actual = (
            self.sandbox_id,
            self.sandbox_generation,
            self.spec_sha256,
            self.runtime.digest,
        )
        if actual != expected:
            raise HibernationValidationError(
                "hibernation artifact does not match the requested sandbox "
                "or runtime"
            )

    def validate_files(
        self,
        root: Path,
        *,
        require_stable_device: bool = True,
    ) -> None:
        root_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        root_flags |= getattr(os, "O_NOFOLLOW", 0)
        try:
            root_fd = os.open(root, root_flags)
        except OSError as exc:
            raise HibernationValidationError(
                "cannot safely open hibernation artifact directory"
            ) from exc
        try:
            for item in self.files:
                artifact = item.artifact
                flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0)
                flags |= getattr(os, "O_NOFOLLOW", 0)
                try:
                    descriptor = os.open(artifact.name, flags, dir_fd=root_fd)
                except OSError as exc:
                    raise HibernationValidationError(
                        f"cannot safely open hibernation artifact file: {artifact.name}"
                    ) from exc
                try:
                    info = os.fstat(descriptor)
                    if (
                        not stat.S_ISREG(info.st_mode)
                        or (require_stable_device and info.st_dev != item.device)
                        or info.st_ino != item.inode
                        or info.st_size != artifact.logical_bytes
                    ):
                        raise HibernationValidationError(
                            "hibernation artifact file identity changed: "
                            f"{artifact.name}"
                        )
                finally:
                    os.close(descriptor)
        finally:
            os.close(root_fd)


def hibernation_memory_backing_reservation_mb(
    memory_mb: int,
    *,
    allocator_chunk_mb: int = HIBERNATION_ALLOCATOR_CHUNK_MB,
) -> int:
    memory_mb = _validate_positive_int("memory_mb", memory_mb)
    allocator_chunk_mb = _validate_positive_int(
        "allocator_chunk_mb", allocator_chunk_mb
    )
    return (memory_mb // allocator_chunk_mb + 1) * allocator_chunk_mb


def hibernation_disk_reservation_mb(
    *,
    memory_mb: int,
    writable_disk_mb: int,
    allocator_chunk_mb: int = HIBERNATION_ALLOCATOR_CHUNK_MB,
    private_pages_mb: int | None = None,
    fixed_overhead_mb: int = HIBERNATION_FIXED_OVERHEAD_MB,
) -> int:
    return HibernationDiskReservation.for_sandbox(
        memory_mb=memory_mb, writable_disk_mb=writable_disk_mb,
        allocator_chunk_mb=allocator_chunk_mb, private_pages_mb=private_pages_mb,
        fixed_overhead_mb=fixed_overhead_mb,
    ).total_mb


@dataclass(frozen=True)
class HibernationDiskReservation:
    """The hard, peak-overlap disk guarantee for one parkable incarnation.

    All components stay reserved while resident, capturing, parked or restoring.
    A warm wait avoids materializing a checkpoint, but does not release the right
    to create it. Sparse usage and observed working sets are not quota guarantees.
    Persistent file backing transfers to the paused candidate. RAM-active
    backing retains one durable image while restoring into cgroup-charged tmpfs;
    that overlap consumes admitted RAM, not another persistent disk image.
    Any future disk-to-disk copying layout must reserve its additional overlap.
    """

    workspace_mb: int
    memory_backing_mb: int
    private_checkpoint_mb: int
    overhead_mb: int

    def __post_init__(self):
        _validate_positive_int('workspace_mb', self.workspace_mb)
        _validate_positive_int('memory_backing_mb', self.memory_backing_mb)
        _validate_nonnegative_int('private_checkpoint_mb', self.private_checkpoint_mb)
        _validate_nonnegative_int('overhead_mb', self.overhead_mb)

    @property
    def total_mb(self) -> int:
        return (self.workspace_mb + self.memory_backing_mb
                + self.private_checkpoint_mb + self.overhead_mb)

    @classmethod
    def for_sandbox(
        cls, *, memory_mb: int, writable_disk_mb: int,
        allocator_chunk_mb: int = HIBERNATION_ALLOCATOR_CHUNK_MB,
        private_pages_mb: int | None = None,
        fixed_overhead_mb: int = HIBERNATION_FIXED_OVERHEAD_MB,
    ) -> HibernationDiskReservation:
        memory_mb = _validate_positive_int("memory_mb", memory_mb)
        writable_disk_mb = _validate_positive_int("writable_disk_mb", writable_disk_mb)
        # Until every private MemoryFile is externalized or a smaller universal
        # limit is proven, its ordinary page image may consume another full guest
        # memory bound. Admission must use this conservative value.
        if private_pages_mb is None:
            private_pages_mb = memory_mb
        private_pages_mb = _validate_nonnegative_int("private_pages_mb", private_pages_mb)
        fixed_overhead_mb = _validate_nonnegative_int(
            "fixed_overhead_mb", fixed_overhead_mb
        )
        return cls(
            workspace_mb=writable_disk_mb,
            memory_backing_mb=hibernation_memory_backing_reservation_mb(
                memory_mb,
                allocator_chunk_mb=allocator_chunk_mb,
            ),
            private_checkpoint_mb=private_pages_mb,
            overhead_mb=fixed_overhead_mb,
        )
