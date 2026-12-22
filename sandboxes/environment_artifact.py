"""Signed immutable environment components on the existing OCI registry.

Only a trusted builder signs the chunk index. Workers authenticate that index
before exposing any filesystem bytes, then verify each immutable chunk in full.
These are build artifacts, never execution snapshots or mutable volume exports.
"""
from dataclasses import dataclass, field
import base64
import hashlib
import json
import logging
import re
import time
from typing import Mapping

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from .managed_registry import RegistryClient, RegistryRequestError

_LOG = logging.getLogger(__name__)
_UPLOAD_ATTEMPTS = 3

CHUNK_BYTES = 256 * 1024
# The diff_id of an empty tar. Some builders emit it for metadata-only
# instructions; it changes no file, so RAFS components skip it.
EMPTY_LAYER_DIFF_ID = "sha256:5f70bf18a086007016e948b04aed3b82103a36bea41755b6cddfaf10ace3c6ef"
_MAX_SOURCE_LAYERS = 128
COMPONENT_MEDIA_TYPE = "application/vnd.ucloud.environment.erofs.v1+json"
OCI_IMAGE = "application/vnd.oci.image.manifest.v1+json"
MAX_INDEX_BYTES = 16 * 1024 * 1024
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_REPOSITORY = re.compile(r"[a-z0-9]+(?:[._/-][a-z0-9]+)*\Z")
# Chunk-store images (C2.13, docs/images.md): a RAFS v6
# bootstrap and chunk map named by digest, their bytes in the object store.
RAFS_SCHEMA = "ucloud-environment-rafs-v1"
_RAFS_DOMAIN = b"ucloud.immutable-environment-rafs.v1\0"
RAFS_CONVERTER = "nydus-image v2.4.5"
# image: one merged bootstrap per image (OCI whiteouts applied by merge).
# layer: one bootstrap per layer with overlayfs whiteouts, stacked like today.
RAFS_LAYOUTS = ("image", "layer")
RAFS_MAX_BOOTSTRAP_BYTES = 128 * 1024 ** 2
RAFS_MAX_CHUNK_MAP_BYTES = 48 * 1024 ** 2


def canonical_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def content_digest(payload):
    return "sha256:" + hashlib.sha256(payload).hexdigest()


def require_digest(value):
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise ValueError("immutable environment requires a SHA256 digest")
    return value


def _authenticate(component, trusted_keys):
    key_bytes = trusted_keys.get(component.producer_key)
    if key_bytes is None or content_digest(key_bytes) != component.producer_key:
        raise ValueError("environment producer is not trusted")
    try:
        Ed25519PublicKey.from_public_bytes(key_bytes).verify(
            base64.b64decode(component.signature, validate=True),
            _RAFS_DOMAIN + canonical_bytes(component.unsigned()),
        )
    except (ValueError, InvalidSignature) as exc:
        raise ValueError("environment producer signature did not verify") from exc
    return component


def rafs_format(layout):
    if layout not in RAFS_LAYOUTS:
        raise ValueError("unknown RAFS layout")
    return {"rafs": 6, "converter": RAFS_CONVERTER, "chunk_bytes": CHUNK_BYTES, "digester": "sha256",
            "compressor": "zstd", "layout": layout}


def _require_object(value, max_size):
    if (not isinstance(value, dict) or set(value) != {"digest", "size"} or type(value["size"]) is not int
            or not 0 < value["size"] <= max_size):
        raise ValueError("invalid RAFS object descriptor")
    require_digest(value["digest"])


@dataclass(frozen=True)
class RafsEnvironmentComponent:
    """A RAFS v6 image in the chunk store; workers verify every chunk.

    Layout ``image`` binds one OCI config's layers; layout ``layer`` is one
    layer diff with overlayfs whiteouts, shared by every image that has it.
    """
    source_image: str | None
    source_layers: tuple[str, ...]
    bootstrap: dict = field(hash=False)
    chunk_map: dict = field(hash=False)
    device_size: int
    format: dict = field(hash=False)
    producer_key: str
    signature: str
    schema: str = RAFS_SCHEMA

    def __post_init__(self):
        layout = self.format.get("layout") if isinstance(self.format, dict) else None
        if self.schema != RAFS_SCHEMA or layout not in RAFS_LAYOUTS or self.format != rafs_format(layout):
            raise ValueError("unqualified immutable environment format/provenance")
        if (not isinstance(self.source_layers, tuple) or not 0 < len(self.source_layers) <= _MAX_SOURCE_LAYERS
                or EMPTY_LAYER_DIFF_ID in self.source_layers
                or (layout == "layer") != (self.source_image is None)
                or (layout == "layer" and len(self.source_layers) != 1)):
            raise ValueError("invalid RAFS environment source")
        for digest in (*self.source_layers, *((self.source_image,) if self.source_image else ()), self.producer_key):
            require_digest(digest)
        _require_object(self.bootstrap, RAFS_MAX_BOOTSTRAP_BYTES)
        _require_object(self.chunk_map, RAFS_MAX_CHUNK_MAP_BYTES)
        if type(self.device_size) is not int or not 0 < self.device_size < 2 ** 44 or self.device_size % 4096:
            raise ValueError("invalid RAFS device size")
        try:
            if len(base64.b64decode(self.signature, validate=True)) != 64:
                raise ValueError("invalid signature length")
        except (ValueError, TypeError) as exc:
            raise ValueError("invalid environment producer signature") from exc

    @property
    def image_digest(self):
        return self.chunk_map["digest"]

    def unsigned(self):
        return {"schema": self.schema, "source_image": self.source_image, "source_layers": list(self.source_layers),
                "bootstrap": self.bootstrap, "chunk_map": self.chunk_map, "device_size": self.device_size,
                "format": self.format, "producer_key": self.producer_key}

    def to_dict(self):
        return self.unsigned() | {"signature": self.signature}

    @classmethod
    def from_dict(cls, raw):
        if not isinstance(raw, dict) or set(raw) != {
            "schema", "source_image", "source_layers", "bootstrap", "chunk_map", "device_size", "format",
            "producer_key", "signature",
        } or not isinstance(raw["source_layers"], list):
            raise ValueError("invalid environment component schema")
        return cls(**(raw | {"source_layers": tuple(raw["source_layers"])}))

    def authenticate(self, trusted_keys: Mapping[str, bytes]):
        return _authenticate(self, trusted_keys)


def sign_rafs_component(*, source_image, source_layers, bootstrap, chunk_map, device_size, layout,
                        signing_key: Ed25519PrivateKey):
    """Sign a converted RAFS image; ``bootstrap``/``chunk_map`` are {digest, size}."""
    candidate = RafsEnvironmentComponent(source_image, tuple(source_layers), dict(bootstrap), dict(chunk_map),
                                         device_size, rafs_format(layout), _key_id(signing_key), _UNSIGNED)
    signature = signing_key.sign(_RAFS_DOMAIN + canonical_bytes(candidate.unsigned()))
    return RafsEnvironmentComponent.from_dict(candidate.to_dict() | {"signature": base64.b64encode(signature).decode()})


def rafs_base_components(components):
    """Split ``components`` into the base image's RAFS components and trailing toolkits."""
    if not components or any(not isinstance(component, RafsEnvironmentComponent) for component in components):
        raise ValueError("RAFS environment components differ from the OCI image layers")
    if components[0].format["layout"] == "image":
        return components[:1], components[1:]
    count = next((index for index, component in enumerate(components)
                  if component.format["layout"] != "layer"), len(components))
    return components[:count], components[count:]


def bind_rafs_layers(components, source_image, diff_ids):
    """RAFS components lead the root and rebuild exactly the image's layers.

    One ``image`` component of this OCI config, or one ``layer`` component per
    non-empty layer in order; only independently signed whole-image toolkits follow.
    """
    expected = [digest for digest in diff_ids or () if digest != EMPTY_LAYER_DIFF_ID]
    leading, rest = rafs_base_components(components)
    layout = leading[0].format["layout"]
    if (not expected
            or any(component.format["layout"] != "image" for component in rest)
            or [layer for component in leading for layer in component.source_layers] != expected
            or (layout == "image" and (len(leading) != 1 or leading[0].source_image != source_image))):
        raise ValueError("RAFS environment components differ from the OCI image layers")


def _key_id(signing_key):
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
    return content_digest(signing_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw))


_UNSIGNED = base64.b64encode(bytes(64)).decode("ascii")


def _transient(exc: BaseException) -> bool:
    if isinstance(exc, RegistryRequestError):
        return exc.status_code in {408, 429, 500, 502, 503, 504}
    return isinstance(exc, OSError)


def _upload_blob(client, repository, payload, expected_digest):
    from .build_deadline import build_execution_deadline, without_build_execution_deadline
    if content_digest(payload) != expected_digest:
        raise ValueError("environment changed after signing")
    for attempt in range(_UPLOAD_ATTEMPTS):
        if client.blob_exists(repository, expected_digest):
            return
        location = client.start_blob_upload(repository)
        try:
            location = client.upload_blob_chunk(location, payload)
            client.finish_blob_upload(location, expected_digest)
            return
        except BaseException as exc:
            try:
                with without_build_execution_deadline(), build_execution_deadline(1):
                    client.abort_blob_upload(location)
            except Exception as abort_error:
                # A failed cleanup must never replace the upload's own error;
                # an abandoned upload follows ordinary registry GC.
                _LOG.warning("could not abort a registry upload: %s", abort_error)
            if attempt + 1 >= _UPLOAD_ATTEMPTS or not _transient(exc):
                raise
            time.sleep(0.5 * 2 ** attempt)


class EnvironmentArtifactRegistry:
    """Immutable component publication and trusted lookup; no parallel catalog."""
    def __init__(self, client: RegistryClient, repository: str, trusted_keys: Mapping[str, bytes]):
        if not _REPOSITORY.fullmatch(repository):
            raise ValueError("invalid environment repository")
        self.client = client
        self.repository = repository
        self.trusted_keys = dict(trusted_keys)

    def publish_rafs(self, component: RafsEnvironmentComponent, *, tag: str) -> str:
        """Publish a signed RAFS component manifest with no registry layers."""
        component.authenticate(self.trusted_keys)
        config = canonical_bytes(component.to_dict())
        config_digest = content_digest(config)
        _upload_blob(self.client, self.repository, config, config_digest)
        manifest = canonical_bytes({"schemaVersion": 2, "mediaType": OCI_IMAGE, "layers": [],
            "config": {"mediaType": COMPONENT_MEDIA_TYPE, "digest": config_digest, "size": len(config)}})
        self.client.put_manifest(self.repository, tag, manifest, media_type=OCI_IMAGE)
        return content_digest(manifest)

    def load(self, digest: str) -> RafsEnvironmentComponent:
        require_digest(digest)
        document, _headers = self.client.manifest_document(self.repository, digest)
        return self.load_document(digest, document)

    def load_document(self, digest: str, document: dict) -> RafsEnvironmentComponent:
        """Authenticate an already-fetched manifest without reading it twice.

        This only reuses the caller's document. Config bytes are still fetched
        and authenticated, and callers retain their normal liveness/GC checks.
        """
        require_digest(digest)
        if not isinstance(document, dict):
            raise ValueError("invalid environment OCI metadata")
        # Publisher uses canonical JSON, so an attacker cannot substitute a
        # differently signed component for the selected immutable root digest.
        if content_digest(canonical_bytes(document)) != digest:
            raise ValueError("environment manifest content identity mismatch")
        config = document.get("config", {})
        if (document.get("schemaVersion") != 2 or document.get("mediaType") != OCI_IMAGE
                or not isinstance(config, dict) or config.get("mediaType") != COMPONENT_MEDIA_TYPE
                or type(config.get("size")) is not int or not 0 < config["size"] <= MAX_INDEX_BYTES):
            raise ValueError("invalid environment OCI metadata")
        require_digest(config.get("digest"))
        payload = self.client.blob_bytes(self.repository, config["digest"], max_bytes=config["size"])
        if len(payload) != config["size"] or content_digest(payload) != config["digest"]:
            raise ValueError("environment index content identity mismatch")
        component = RafsEnvironmentComponent.from_dict(json.loads(payload)).authenticate(self.trusted_keys)
        # RAFS bytes live in the chunk store; the registry holds only this
        # manifest and config, as it does for roots.
        if document.get("layers") != []:
            raise ValueError("environment OCI dependency closure differs from signed index")
        return component

ENVIRONMENT_ANNOTATION = "org.ucloud.immutable-environment.v1"
ENVIRONMENT_MEDIA_TYPE = "application/vnd.ucloud.environment.v1+json"
_ENVIRONMENT_DOMAIN = b"ucloud.immutable-environment.v1\0"


@dataclass(frozen=True)
class ImmutableEnvironment:
    source_image: str
    environment: object
    image_config: dict
    producer_key: str
    signature: str

    def unsigned(self):
        return {"schema": "ucloud-immutable-environment-v1", "source_image": self.source_image,
                "environment": self.environment.to_dict(), "image_config": self.image_config,
                "producer_key": self.producer_key}

    def to_dict(self):
        return self.unsigned() | {"signature": self.signature}

    @property
    def components(self):
        return (self.environment.base,
                *((self.environment.workspace,) if self.environment.workspace is not None else ()),
                *self.environment.toolkits)

    @classmethod
    def from_dict(cls, raw):
        from .environment_manifest import EnvironmentManifest
        from .image_rootfs import DockerImageConfig
        if (not isinstance(raw, dict) or set(raw) != {
                "schema", "source_image", "environment", "image_config", "producer_key", "signature"}
                or raw["schema"] != "ucloud-immutable-environment-v1"):
            raise ValueError("invalid immutable environment metadata")
        require_digest(raw["source_image"])
        require_digest(raw["producer_key"])
        DockerImageConfig.from_inspection(raw["image_config"])
        environment = EnvironmentManifest.from_dict(raw["environment"])
        if len(environment.toolkits) > 32:
            raise ValueError("environment component count exceeds mount bound")
        return cls(raw["source_image"], environment, raw["image_config"], raw["producer_key"], raw["signature"])

    def authenticate(self, trusted_keys):
        key = trusted_keys.get(self.producer_key)
        if key is None or content_digest(key) != self.producer_key:
            raise ValueError("environment producer is not trusted")
        try:
            signature = base64.b64decode(self.signature, validate=True)
            Ed25519PublicKey.from_public_bytes(key).verify(signature, _ENVIRONMENT_DOMAIN + canonical_bytes(self.unsigned()))
        except (ValueError, TypeError, InvalidSignature) as exc:
            raise ValueError("environment composition signature did not verify") from exc
        return self


def publish_environment(registry, *, source_image, environment, image_config, signing_key, tag,
                        source_diff_ids=None):
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
    key = signing_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    raw = {"schema": "ucloud-immutable-environment-v1", "source_image": source_image,
           "environment": environment.to_dict(), "image_config": image_config,
           "producer_key": content_digest(key), "signature": ""}
    candidate = ImmutableEnvironment.from_dict(raw)
    signed = ImmutableEnvironment.from_dict(raw | {"signature": base64.b64encode(signing_key.sign(
        _ENVIRONMENT_DOMAIN + canonical_bytes(candidate.unsigned()))).decode("ascii")})
    signed.authenticate(registry.trusted_keys)
    # Refuse missing/untrusted components before committing composition. Base
    # RAFS components must rebuild exactly this OCI config's diff_ids; toolkits
    # carry their own independently signed whole-image identities.
    components = [registry.load(digest) for digest in signed.components]
    bind_rafs_layers(components, source_image, source_diff_ids)
    config = canonical_bytes(signed.to_dict())
    digest = content_digest(config)
    _upload_blob(registry.client, registry.repository, config, digest)
    manifest = canonical_bytes({"schemaVersion": 2, "mediaType": OCI_IMAGE,
        "config": {"mediaType": ENVIRONMENT_MEDIA_TYPE, "digest": digest, "size": len(config)},
        "layers": []})
    registry.client.put_manifest(registry.repository, tag, manifest, media_type=OCI_IMAGE)
    return content_digest(manifest)


def load_environment(registry, digest):
    require_digest(digest)
    document, _ = registry.client.manifest_document(registry.repository, digest)
    if content_digest(canonical_bytes(document)) != digest:
        raise ValueError("environment root content identity mismatch")
    config = document.get("config", {})
    if (document.get("schemaVersion") != 2 or document.get("mediaType") != OCI_IMAGE
            or document.get("layers") != [] or not isinstance(config, dict)
            or config.get("mediaType") != ENVIRONMENT_MEDIA_TYPE
            or type(config.get("size")) is not int or not 0 < config["size"] <= MAX_INDEX_BYTES):
        raise ValueError("invalid immutable environment root")
    require_digest(config.get("digest"))
    data = registry.client.blob_bytes(registry.repository, config["digest"], max_bytes=config["size"])
    if len(data) != config["size"] or content_digest(data) != config["digest"]:
        raise ValueError("environment root metadata identity mismatch")
    return ImmutableEnvironment.from_dict(json.loads(data)).authenticate(registry.trusted_keys)


def annotated_image_manifest(document, root):
    """Replace any inherited root while retaining unrelated OCI annotations."""
    annotations = {**(document.get("annotations") or {}), ENVIRONMENT_ANNOTATION: root}
    return canonical_bytes({**document, "annotations": annotations})


def attach_environment_to_image(registry, *, image_repository, image_reference, environment_digest,
                                delete_replaced=False):
    environment = load_environment(registry, environment_digest)
    return attach_converted_environment(
        registry.client, image_repository, image_reference, attach_tag=image_reference,
        root_digest=environment_digest, source_image=environment.source_image, delete_replaced=delete_replaced,
    )


def attach_converted_environment(client, repository, reference, *, attach_tag, root_digest, source_image,
                                 delete_replaced=False):
    """Re-read the source after conversion. Only replace a tag owned by this build."""
    document, headers = client.manifest_document(repository, reference)
    if document.get("config", {}).get("digest") != source_image:
        raise ValueError("immutable environment does not match source OCI image")
    payload = annotated_image_manifest(document, root_digest)
    digest = content_digest(payload)
    client.put_manifest(repository, attach_tag, payload, media_type=document.get("mediaType", OCI_IMAGE))
    if delete_replaced and attach_tag == reference and not reference.startswith("sha256:"):
        old = next((str(v).strip() for k, v in (headers or {}).items()
                    if k.lower() == "docker-content-digest" and str(v).strip()), "")
        old = old or content_digest(canonical_bytes(document))
        if old != digest:
            try:
                client.delete_manifest(repository, old)
            except RegistryRequestError as exc:
                if exc.status_code != 404:
                    _LOG.warning("could not delete replaced pre-annotation manifest %s@%s: %s", repository, old, exc)
    return digest


def load_image_environment(registry, repository, reference, *, required=True):
    """Resolve the one signed attachment format used by builder and workers."""
    document, _ = registry.client.manifest_document(repository, reference)
    annotations = document.get("annotations", {})
    if not isinstance(annotations, dict):
        raise ValueError("invalid image environment annotations")
    root = annotations.get(ENVIRONMENT_ANNOTATION)
    if root is None and not required:
        return None
    require_digest(root)
    # Our attachment writer always emits canonical source-image manifests.
    # Verify pinned input identity rather than trusting a registry's digest header.
    if _DIGEST.fullmatch(reference) and content_digest(canonical_bytes(document)) != reference:
        raise ValueError("annotated source image identity mismatch")
    environment = load_environment(registry, root)
    config = document.get("config")
    if not isinstance(config, dict) or config.get("digest") != environment.source_image:
        raise ValueError("signed environment belongs to another OCI image")
    return root, environment
