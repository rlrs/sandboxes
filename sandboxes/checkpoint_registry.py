"""Data contract for split-checkpoint memory artifacts and OCI roots.

Worker-side memory artifact publication and restoration live in Rust
(``runtime/noded/src/memory_backing.rs``).
"""

from __future__ import annotations

from dataclasses import dataclass
import re

OCI_IMAGE = "application/vnd.oci.image.manifest.v1+json"
OCI_INDEX = "application/vnd.oci.image.index.v1+json"
MAX_HEADER = 1024 * 1024
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")


@dataclass(frozen=True)
class CheckpointReference:
    repository: str
    tag: str
    manifest_digest: str
    media_type: str
    size: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.repository, str)
            or not self.repository
            or ".." in self.repository.split("/")
            or not isinstance(self.tag, str)
            or not _NAME.fullmatch(self.tag)
            or not isinstance(self.manifest_digest, str)
            or not _DIGEST.fullmatch(self.manifest_digest)
            or not isinstance(self.media_type, str)
            or self.media_type not in {OCI_IMAGE, OCI_INDEX}
            or type(self.size) is not int
            or self.size <= 0
        ):
            raise ValueError("invalid checkpoint reference")

    @property
    def backend(self) -> str:
        return "registry"

    def to_dict(self) -> dict[str, object]:
        return {
            name: getattr(self, name)
            for name in ("repository", "tag", "manifest_digest", "media_type", "size")
        }

    def descriptor(self, component: str) -> dict[str, object]:
        return {
            "mediaType": self.media_type,
            "digest": self.manifest_digest,
            "size": self.size,
            "annotations": {"org.ucloud.component": component},
        }

    @classmethod
    def from_dict(cls, raw: object) -> "CheckpointReference":
        if not isinstance(raw, dict) or set(raw) != {
            "repository",
            "tag",
            "manifest_digest",
            "media_type",
            "size",
        }:
            raise ValueError("invalid checkpoint reference schema")
        return cls(**raw)


@dataclass(frozen=True)
class MemoryArtifactBlob:
    name: str
    digest: str
    size: int
    logical_bytes: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.name, str)
            or not _NAME.fullmatch(self.name)
            or self.name in {".", ".."}
            or not isinstance(self.digest, str)
            or not _DIGEST.fullmatch(self.digest)
            or type(self.size) is not int
            or self.size <= 0
            or type(self.logical_bytes) is not int
            or self.logical_bytes < 0
        ):
            raise ValueError("invalid memory artifact blob")

    def to_dict(self) -> dict[str, object]:
        return {
            name: getattr(self, name)
            for name in ("name", "digest", "size", "logical_bytes")
        }

    @classmethod
    def from_dict(cls, raw: object) -> "MemoryArtifactBlob":
        if not isinstance(raw, dict) or set(raw) != {
            "name",
            "digest",
            "size",
            "logical_bytes",
        }:
            raise ValueError("invalid memory artifact schema")
        return cls(**raw)


@dataclass(frozen=True)
class MemoryArtifactPublication:
    reference: CheckpointReference
    source_manifest_sha256: str
    files: tuple[MemoryArtifactBlob, ...]

    def __post_init__(self) -> None:
        if (
            not isinstance(self.source_manifest_sha256, str)
            or not re.fullmatch(r"[0-9a-f]{64}", self.source_manifest_sha256)
            or not isinstance(self.reference, CheckpointReference)
            or not isinstance(self.files, tuple)
            or not self.files
            or any(not isinstance(file, MemoryArtifactBlob) for file in self.files)
            or len({file.name for file in self.files}) != len(self.files)
            or self.reference.media_type != OCI_IMAGE
        ):
            raise ValueError("invalid memory publication")

    def to_dict(self) -> dict[str, object]:
        return {
            "reference": self.reference.to_dict(),
            "source_manifest_sha256": self.source_manifest_sha256,
            "files": [file.to_dict() for file in self.files],
        }

    @classmethod
    def from_dict(cls, raw: object) -> "MemoryArtifactPublication":
        if not isinstance(raw, dict) or set(raw) != {
            "reference",
            "source_manifest_sha256",
            "files",
        }:
            raise ValueError("invalid memory publication schema")
        if not isinstance(raw["files"], list):
            raise ValueError("invalid memory publication file inventory")
        return cls(
            CheckpointReference.from_dict(raw["reference"]),
            raw["source_manifest_sha256"],
            tuple(MemoryArtifactBlob.from_dict(file) for file in raw["files"]),
        )
