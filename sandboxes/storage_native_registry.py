"""Gateway-side storage-native snapshot publication descriptors.

Worker-side snapshot publishing (both S3 and OCI Registry) lives in
``runtime/noded/src/storage/publisher.rs``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


OCI_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
OCI_CONFIG_MEDIA_TYPE = "application/vnd.ucloud.sandbox.snapshot.v1+json"
OCI_OVERLAYBD_LAYER_MEDIA_TYPE = "application/vnd.ucloud.overlaybd.layer.v1+lsmt"
SNAPSHOT_SCHEMA = "ucloud-storage-native-snapshot-v1"
DEFAULT_COMPACT_AFTER_LAYERS = 8
DEFAULT_COMPACT_AFTER_BYTES = 4 * 1024 * 1024 * 1024
DEFAULT_MAX_CONCURRENT_PUBLICATIONS = 4


@dataclass(frozen=True)
class PublishedStorageLayer:
    digest: str
    size: int

    def to_dict(self) -> dict[str, Any]:
        return {"digest": self.digest, "size": self.size}

    @classmethod
    def from_dict(cls, raw: object) -> "PublishedStorageLayer":
        if not isinstance(raw, dict):
            raise ValueError("published layer must be an object")
        digest = str(raw.get("digest") or "")
        size = raw.get("size")
        if (
            not _is_digest(digest)
            or isinstance(size, bool)
            or not isinstance(size, int)
            or size <= 0
        ):
            raise ValueError("published layer descriptor is invalid")
        return cls(digest=digest, size=size)


@dataclass(frozen=True)
class StorageSnapshotPublication:
    manifest_digest: str
    tag: str
    repository: str
    repo_blob_url: str
    virtual_size: int
    layers: tuple[PublishedStorageLayer, ...]
    backend: str = "registry"

    def to_dict(self) -> dict[str, Any]:
        return {
            "manifest_digest": self.manifest_digest,
            "tag": self.tag,
            "repository": self.repository,
            "repo_blob_url": self.repo_blob_url,
            "virtual_size": self.virtual_size,
            "layers": [layer.to_dict() for layer in self.layers],
            "backend": self.backend,
        }

    @classmethod
    def from_dict(cls, raw: object) -> "StorageSnapshotPublication":
        if not isinstance(raw, dict):
            raise ValueError("snapshot publication must be an object")
        layers_raw = raw.get("layers")
        if not isinstance(layers_raw, list) or not layers_raw:
            raise ValueError("snapshot publication has no layers")
        manifest_digest = str(raw.get("manifest_digest") or "")
        tag = str(raw.get("tag") or "")
        repository = str(raw.get("repository") or "")
        repo_blob_url = str(raw.get("repo_blob_url") or "")
        backend = str(raw.get("backend") or "")
        if not backend:
            backend = "s3" if repo_blob_url.startswith("s3://") else "registry"
        virtual_size = raw.get("virtual_size")
        if not _is_digest(manifest_digest):
            raise ValueError("snapshot manifest digest is invalid")
        if not tag or len(tag) > 128:
            raise ValueError("snapshot tag is invalid")
        if not repository or ".." in repository.split("/"):
            raise ValueError("snapshot repository is invalid")
        if backend not in {"registry", "s3"}:
            raise ValueError("snapshot publication backend is invalid")
        expected_schemes = ("s3://",) if backend == "s3" else ("http://", "https://")
        if not repo_blob_url.startswith(expected_schemes):
            raise ValueError("snapshot blob URL is invalid")
        if (
            isinstance(virtual_size, bool)
            or not isinstance(virtual_size, int)
            or virtual_size <= 0
        ):
            raise ValueError("snapshot virtual size is invalid")
        return cls(
            manifest_digest=manifest_digest,
            tag=tag,
            repository=repository,
            repo_blob_url=repo_blob_url,
            virtual_size=virtual_size,
            layers=tuple(
                PublishedStorageLayer.from_dict(layer) for layer in layers_raw
            ),
            backend=backend,
        )


def _is_digest(value: str) -> bool:
    return (
        value.startswith("sha256:")
        and len(value) == 71
        and all(character in "0123456789abcdef" for character in value[7:])
    )
