from __future__ import annotations

from dataclasses import fields
from enum import Enum
import hashlib
import json
import re
from typing import Annotated, Any, Sequence

from pydantic import Field, StrictStr, field_validator
from pydantic.dataclasses import dataclass

from .validation import NonNegInt, PosInt, STRICT_CONFIG, Sha256HexStr, validate_dict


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


@dataclass(frozen=True, config=STRICT_CONFIG)
class HibernationRuntimeFingerprint:
    runsc_sha256: Sha256HexStr
    runsc_commit: Annotated[StrictStr, Field(pattern=r"^[0-9a-f]{40,64}$")]
    platform: Annotated[StrictStr, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}$")]
    architecture: Annotated[StrictStr, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}$")]
    page_size: PosInt
    cpu_features_sha256: Sha256HexStr
    boot_config_sha256: Sha256HexStr
    rootfs_sha256: Sha256HexStr

    @field_validator("page_size")
    @classmethod
    def _validate_page_size(cls, value: int) -> int:
        if value & (value - 1):
            raise ValueError("page_size must be a power of two")
        return value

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
        return validate_dict(cls, raw, label="runtime fingerprint", require_all=True)


@dataclass(frozen=True, config=STRICT_CONFIG)
class HibernationArtifactFile:
    name: Annotated[StrictStr, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")]
    role: HibernationFileRole
    logical_bytes: NonNegInt
    allocated_bytes: NonNegInt

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if value in {".", ".."} or "/" in value:
            raise ValueError("artifact file name must be a safe basename")
        return value

    def to_dict(self) -> dict[str, Any]:
        raw = {item.name: getattr(self, item.name) for item in fields(self)}
        return {**raw, "role": self.role.value}

    @classmethod
    def from_dict(cls, raw: object) -> "HibernationArtifactFile":
        return validate_dict(cls, raw, label="artifact file", require_all=True)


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


@dataclass(frozen=True, config=STRICT_CONFIG)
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

    workspace_mb: PosInt
    memory_backing_mb: PosInt
    private_checkpoint_mb: NonNegInt
    overhead_mb: NonNegInt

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
