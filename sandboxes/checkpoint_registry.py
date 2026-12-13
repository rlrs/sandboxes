"""Data contract for split-checkpoint memory artifacts and OCI roots.

Worker-side memory artifact publication and restoration live in Rust
(``runtime/noded/src/memory_backing.rs``).
"""

from __future__ import annotations

from dataclasses import fields
from typing import Annotated, Literal

from pydantic import Field, StrictStr, field_validator, model_validator
from pydantic.dataclasses import dataclass

from .validation import NonNegInt, PosInt, STRICT_CONFIG, Sha256HexStr, validate_dict

OCI_IMAGE = "application/vnd.oci.image.manifest.v1+json"
OCI_INDEX = "application/vnd.oci.image.index.v1+json"
MAX_HEADER = 1024 * 1024
_Sha256Digest = Annotated[StrictStr, Field(pattern=r"^sha256:[0-9a-f]{64}$")]
_SafeName = Annotated[StrictStr, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")]


@dataclass(frozen=True, config=STRICT_CONFIG)
class CheckpointReference:
    repository: StrictStr
    tag: _SafeName
    manifest_digest: _Sha256Digest
    media_type: Literal["application/vnd.oci.image.manifest.v1+json", "application/vnd.oci.image.index.v1+json"]
    size: PosInt

    @field_validator("repository")
    @classmethod
    def _validate_repository(cls, value: str) -> str:
        if not value or ".." in value.split("/"):
            raise ValueError("invalid checkpoint repository")
        return value

    @property
    def backend(self) -> str:
        return "registry"

    def to_dict(self) -> dict[str, object]:
        return {item.name: getattr(self, item.name) for item in fields(self)}

    def descriptor(self, component: str) -> dict[str, object]:
        return {
            "mediaType": self.media_type,
            "digest": self.manifest_digest,
            "size": self.size,
            "annotations": {"org.ucloud.component": component},
        }

    @classmethod
    def from_dict(cls, raw: object) -> "CheckpointReference":
        return validate_dict(cls, raw, label="checkpoint reference", require_all=True)


@dataclass(frozen=True, config=STRICT_CONFIG)
class MemoryArtifactBlob:
    name: _SafeName
    digest: _Sha256Digest
    size: PosInt
    logical_bytes: NonNegInt

    def to_dict(self) -> dict[str, object]:
        return {item.name: getattr(self, item.name) for item in fields(self)}

    @classmethod
    def from_dict(cls, raw: object) -> "MemoryArtifactBlob":
        return validate_dict(cls, raw, label="memory artifact", require_all=True)


@dataclass(frozen=True, config=STRICT_CONFIG)
class MemoryArtifactPublication:
    reference: CheckpointReference
    source_manifest_sha256: Sha256HexStr
    files: tuple[MemoryArtifactBlob, ...]

    @model_validator(mode="after")
    def _validate_publication(self) -> "MemoryArtifactPublication":
        if (
            not self.files
            or len({item.name for item in self.files}) != len(self.files)
            or self.reference.media_type != OCI_IMAGE
        ):
            raise ValueError("invalid memory publication")
        return self

    def to_dict(self) -> dict[str, object]:
        return {
            "reference": self.reference.to_dict(),
            "source_manifest_sha256": self.source_manifest_sha256,
            "files": [item.to_dict() for item in self.files],
        }

    @classmethod
    def from_dict(cls, raw: object) -> "MemoryArtifactPublication":
        if not isinstance(raw, dict) or not isinstance(raw.get("files"), list):
            raise ValueError("invalid memory publication file inventory")
        return validate_dict(cls, raw, label="memory publication", require_all=True)
