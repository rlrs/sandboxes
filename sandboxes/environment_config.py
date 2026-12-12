"""Bootstrap trust for the optional immutable image adapter."""
import base64
from dataclasses import asdict
import json
import os
from pathlib import Path
import stat
from typing import Annotated, Literal

from pydantic import Field, StrictBool, StrictInt, StrictStr, field_validator, model_validator
from pydantic.dataclasses import dataclass

from .managed_registry import RegistryClient
from .validation import (
    EnvVarStr,
    RepoStr,
    STRICT_ARBITRARY_CONFIG,
    STRICT_CONFIG,
    Sha256HexStr,
    StrictFiniteFloat,
    validate_dict,
)

# Idle image compositions stay mounted until attached components exceed this
# share of the node's block devices (768 of the 1,024 VM init loads).
DEFAULT_DEVICE_BUDGET_PERCENT = 75


def load_trusted_keys(path):
    from .environment_artifact import content_digest
    descriptor = os.open(Path(path), os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid not in {0, os.geteuid()} or info.st_mode & 0o022:
            raise ValueError("environment producer trust file must be owned and not writable by others")
        data = stream.read(64 * 1024 + 1)
    if len(data) > 64 * 1024:
        raise ValueError("environment producer trust file exceeds its bound")
    raw = json.loads(data)
    if not isinstance(raw, dict) or not raw:
        raise ValueError("environment producer trust must be a nonempty key mapping")
    keys = {identity: base64.b64decode(value, validate=True) for identity, value in raw.items()}
    if any(len(key) != 32 or content_digest(key) != identity for identity, key in keys.items()):
        raise ValueError("environment producer key identity mismatch")
    return keys


def configured_environment_registry(url, repository, trusted_keys):
    if not any((url, repository, trusted_keys)):
        return None
    if not all((url, repository, trusted_keys)):
        raise ValueError("environment registry URL, repository and trusted producer keys must be configured together")
    from .environment_artifact import EnvironmentArtifactRegistry
    return EnvironmentArtifactRegistry(RegistryClient(url), repository, load_trusted_keys(trusted_keys))


def add_environment_registry_args(parser):
    parser.add_argument("--environment-registry-url", default="")
    parser.add_argument("--environment-registry-repository", default="")
    parser.add_argument("--environment-trusted-keys", type=Path)


def environment_registry_from_args(args):
    return configured_environment_registry(getattr(args, "environment_registry_url", ""),
        getattr(args, "environment_registry_repository", ""), getattr(args, "environment_trusted_keys", None))


def load_signing_key(key_path):
    """The Ed25519 environment signing key: a private, owned regular file."""
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import load_pem_private_key
    descriptor = os.open(key_path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("environment signing key must be a private owned regular file")
        payload = stream.read(16 * 1024 + 1)
    if len(payload) > 16 * 1024:
        raise ValueError("environment signing key is too large")
    key = load_pem_private_key(payload, password=None)
    if not isinstance(key, Ed25519PrivateKey):
        raise ValueError("environment signing requires an Ed25519 key")
    return key


def environment_publisher_from_args(args):
    """The builder agent's publisher: builds end in the chunk store
    (chunk_convert.rafs_build_publisher). Credentials and the pinned
    nydus-image are checked here, not at the first build."""
    import hashlib
    from .chunk_convert import rafs_build_publisher
    from .chunk_index import ChunkIndexClient
    registry = environment_registry_from_args(args)
    key_path = getattr(args, "environment_signing_key", None)
    config, token = getattr(args, "chunk_store_config", None), getattr(args, "chunk_index_token_file", None)
    if registry is None and key_path is None and config is None and token is None:
        return None
    if registry is None or key_path is None or config is None or token is None:
        raise ValueError("environment publication needs registry trust, a signing key, "
                         "--chunk-store-config and --chunk-index-token-file")
    store = ChunkStoreConfig.from_file(config)
    store.credentials()
    with open(store.nydus_image, "rb") as binary:
        if store.nydus_image_sha256 is None or hashlib.sha256(binary.read()).hexdigest() != store.nydus_image_sha256:
            raise ValueError(f"{store.nydus_image} is not the nydus-image chunk_store.nydus_image_sha256 pins")
    index = ChunkIndexClient(store.index_url, read_token(token).decode())
    return rafs_build_publisher(registry, store, index, load_signing_key(key_path),
                                args.image_file.absolute().parent / "environment-build" / "rafs")


def _origin(value, name):
    from urllib.parse import urlsplit
    parsed = urlsplit(value) if isinstance(value, str) else None
    if (parsed is None or parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.path not in ("", "/")
            or parsed.query or parsed.fragment or parsed.username or any(c in value for c in "\0\r\n ")):
        raise ValueError(f"immutable_environments.chunk_store.{name} must be an HTTP(S) origin")
    return parsed


def _no_bad_chars(value: str, forbidden: str, label: str) -> str:
    if not value or any(ch in value for ch in forbidden):
        raise ValueError(f"{label} is invalid")
    return value


def _validate_host_port(value: str, label: str) -> str:
    host, _, port = value.rpartition(":")
    if not host or not port.isdigit() or not 0 < int(port) < 65536 or any(c in host for c in "\0\r\n /"):
        raise ValueError(f"{label} must be host:port")
    return value


@dataclass(frozen=True, config=STRICT_ARBITRARY_CONFIG)
class StoreNodeConfig:
    """``chunk_store.store_node`` (C2.6): a read-through NVMe cache over S3 on
    the private network. Workers read through it with the index's read token
    and never reach S3; ``serve_index`` moves ``ucloud-chunk-index`` there too.
    """
    url: StrictStr  # How workers and the index name it, e.g. http://10.42.0.10:5091.
    listen: StrictStr  # host:port it binds.
    cache_dir: StrictStr
    cache_bytes: Annotated[StrictInt, Field(ge=1024 ** 3, le=1 << 50)]
    extent_bytes: Annotated[StrictInt, Field(ge=1 << 20, le=64 << 20)]  # Power of two, 1-64 MiB.
    s3_concurrency: Annotated[StrictInt, Field(ge=1, le=512)]
    serve_index: StrictBool
    # A full replica of the S3 prefix, not a cache: it mirrors every object,
    # never evicts, and refuses fills past cache_bytes (S3 stays the permanent
    # store; the deduplicated corpus fits). Off: a read-through LRU cache.
    replica: StrictBool = False
    mirror_seconds: Annotated[StrictInt, Field(ge=60, le=86400)] = 600
    # A block device holding cache_dir and the index (a Hetzner Volume,
    # /dev/disk/by-id/...), so the server can be replaced or resized without
    # refilling from S3. Store init mounts it; it must already be ext4.
    data_device: Annotated[StrictStr, Field(pattern=r"^/dev/disk/by-id/[A-Za-z0-9._:-]+$")] | None = None
    # ucloud-chunk-serve (runtime/chunk_serve, Go) pinned by sha256: it holds
    # ``listen`` (a specific address or 0.0.0.0) and answers reads from
    # resident extents on every core; this node then answers behind it on
    # chunk_store_node.NATIVE_UPSTREAM, a loopback port of its own.
    native_server_sha256: Sha256HexStr | None = None
    # The build package cache on this node (sandboxes.package_cache): an
    # allowlisted, caching HTTP proxy for package mirrors; builds use it as http_proxy.
    package_cache: object = None

    @field_validator("url")
    @classmethod
    def _validate_url(cls, value: str) -> str:
        _origin(value, "store_node.url")
        return value.rstrip("/")

    @field_validator("listen")
    @classmethod
    def _validate_listen(cls, value: str) -> str:
        return _validate_host_port(value, "immutable_environments.chunk_store.store_node.listen")

    @field_validator("cache_dir")
    @classmethod
    def _validate_cache_dir(cls, value: str) -> str:
        if not Path(value).is_absolute() or "\n" in value:
            raise ValueError("immutable_environments.chunk_store.store_node.cache_dir must be absolute")
        return value

    @field_validator("extent_bytes")
    @classmethod
    def _validate_power_of_two(cls, value: int) -> int:
        if value & (value - 1):
            raise ValueError("immutable_environments.chunk_store.store_node.extent_bytes must be a power of two")
        return value

    @field_validator("package_cache", mode="before")
    @classmethod
    def _coerce_package_cache(cls, value: object) -> object:
        if value is None:
            return None
        from .package_cache import PackageCacheConfig
        if isinstance(value, PackageCacheConfig):
            return value
        return PackageCacheConfig.from_dict(value)

    @model_validator(mode="after")
    def _validate_native_server(self) -> "StoreNodeConfig":
        host = self.listen.rpartition(":")[0]
        if self.native_server_sha256 is not None and host in ("127.0.0.1", "localhost"):
            raise ValueError("immutable_environments.chunk_store.store_node.native_server_sha256 requires a non-loopback listen address")
        return self

    @classmethod
    def from_dict(cls, raw):
        return validate_dict(
            cls,
            raw,
            label="immutable_environments.chunk_store.store_node",
            require_all=True,
            optional={"replica", "mirror_seconds", "data_device", "native_server_sha256", "package_cache"},
        )


# nydusd as the node bundle ships it (runtime/nydusd/build_pinned.sh): v2.4.5,
# with the experimental block-nbd export no release binary carries.
PINNED_NYDUS_COMMIT = "e3190057422fee17f594bb3a5c10741b45dac6ce"
NYDUSD_FEATURES = ("block-nbd",)
NYDUSD_INSTALL_PATH = "/usr/local/libexec/ucloud-sandboxes/nydusd"


@dataclass(frozen=True, config=STRICT_CONFIG)
class NydusdConfig:
    """``chunk_store.nydusd`` (C2.1, the 2026-10-03 nydusd-spike run):
    workers serve RAFS images with stock nydusd v2.4.5 (built with
    ``block-nbd``) from the store node's virtual blobs. The backend refuses a
    binary whose sha256 differs."""
    path: StrictStr
    sha256: Sha256HexStr

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        if not Path(value).is_absolute() or any(c in value for c in "\0\r\n '\""):
            raise ValueError("immutable_environments.chunk_store.nydusd needs an absolute path")
        return value

    @classmethod
    def from_dict(cls, raw):
        return validate_dict(cls, raw, label="immutable_environments.chunk_store.nydusd", require_all=True)


@dataclass(frozen=True, config=STRICT_CONFIG)
class SandboxBuildsConfig:
    """``immutable_environments.sandbox_builds`` (docs/images.md):
    recipes on a chunk-store base build in sandboxes on the workers, run by
    ``serve-sandbox-builds`` on the gateway host; ``slots`` builds at once,
    each sandbox with these resources and ``timeout_seconds`` for its steps;
    ``stack_slots`` of them filter and stack on the gateway host at once."""
    enabled: StrictBool = False
    slots: Annotated[StrictInt, Field(ge=1, le=64)] = 8
    stack_slots: Annotated[StrictInt, Field(ge=1, le=16)] = 3
    cpus: Annotated[StrictFiniteFloat, Field(ge=0.5, le=64.0)] = 4.0
    memory_mb: Annotated[StrictInt, Field(ge=1024)] = 8192
    disk_mb: Annotated[StrictInt, Field(ge=4096)] = 32768
    timeout_seconds: Annotated[StrictInt, Field(ge=60, le=4 * 3600)] = 1800

    @classmethod
    def from_dict(cls, raw):
        return validate_dict(cls, raw, label="immutable_environments.sandbox_builds")

    def to_dict(self):
        return asdict(self)


@dataclass(frozen=True, config=STRICT_CONFIG)
class ChunkStoreConfig:
    """``immutable_environments.chunk_store`` (docs/images.md).

    The S3 key is named by environment variable and read only by
    ``ucloud-chunk-index``, builders and the store node; workers get presigned
    URLs, or with ``store_node`` the node's URLs. Every field but
    ``store_node`` is required, as for ``snapshot_store``.
    """
    endpoint: StrictStr
    bucket: StrictStr
    region: StrictStr
    prefix: StrictStr
    access_key_id_env: EnvVarStr
    secret_access_key_env: EnvVarStr
    force_path_style: StrictBool
    index_url: StrictStr  # How builders and workers reach the service.
    index_listen: StrictStr  # host:port the gateway service binds.
    index_database: StrictStr
    read_token_file: StrictStr
    write_token_file: StrictStr
    url_ttl_seconds: Annotated[StrictInt, Field(ge=3600, le=7 * 86400)]
    mount_granularity: Literal["image", "layer"]  # image (merged bootstrap) or layer (stacked); S12 decides.
    nydus_image: StrictStr
    concurrent_misses: Annotated[StrictInt, Field(ge=1, le=256)]
    store_node: StoreNodeConfig | None = None  # Phase B (C2.6); off when absent.
    nydusd: NydusdConfig | None = None  # C2.1: needs the store node's virtual blobs; off when absent.
    # The nydus-image at ``nydus_image``, pinned: builders install it from
    # their bundle and refuse any other.
    nydus_image_sha256: Sha256HexStr | None = None

    @field_validator("store_node", mode="before")
    @classmethod
    def _coerce_store_node(cls, value: object) -> StoreNodeConfig | None:
        if value is None or isinstance(value, StoreNodeConfig):
            return value
        return StoreNodeConfig.from_dict(value)

    @field_validator("nydusd", mode="before")
    @classmethod
    def _coerce_nydusd(cls, value: object) -> NydusdConfig | None:
        if value is None or isinstance(value, NydusdConfig):
            return value
        return NydusdConfig.from_dict(value)

    @model_validator(mode="after")
    def _validate_chunk_store(self) -> "ChunkStoreConfig":
        if self.nydusd is not None and self.store_node is None:
            raise ValueError("immutable_environments.chunk_store.nydusd needs store_node")
        for name in ("endpoint", "bucket", "region", "prefix", "index_url", "index_listen",
                     "index_database", "read_token_file", "write_token_file", "nydus_image"):
            _no_bad_chars(getattr(self, name), "\0\r\n ", f"immutable_environments.chunk_store.{name}")
        from .config import normalize_s3_endpoint
        endpoint = normalize_s3_endpoint(
            self.endpoint,
            bucket=self.bucket,
            region=self.region,
            field_name="immutable_environments.chunk_store.endpoint",
        )
        normalized_prefix = self.prefix.strip("/")
        if "/" in self.bucket or any(part in ("", ".", "..") for part in normalized_prefix.split("/")):
            raise ValueError("immutable_environments.chunk_store has an invalid bucket or prefix")
        for name in ("index_database", "read_token_file", "write_token_file"):
            if not Path(getattr(self, name)).is_absolute():
                raise ValueError(f"immutable_environments.chunk_store.{name} must be absolute")
        if not self.index_url.startswith(("http://", "https://")):
            raise ValueError("immutable_environments.chunk_store index_url is invalid")
        _validate_host_port(self.index_listen, "immutable_environments.chunk_store.index_listen")
        if (self.store_node is not None and self.store_node.serve_index
                and _origin(self.index_url, "index_url").hostname != _origin(self.store_node.url, "store_node.url").hostname):
            raise ValueError("immutable_environments.chunk_store.index_url must name the store node with serve_index")
        object.__setattr__(self, "endpoint", endpoint)
        object.__setattr__(self, "prefix", normalized_prefix)
        return self

    @classmethod
    def from_dict(cls, raw):
        return validate_dict(
            cls,
            raw,
            label="immutable_environments.chunk_store",
            require_all=True,
            optional={"store_node", "nydusd", "nydus_image_sha256"},
        )

    @classmethod
    def from_file(cls, path):
        """The block alone, as store-node init writes it."""
        return cls.from_dict(json.loads(Path(path).read_text(encoding="utf-8")))

    def to_dict(self):
        raw = asdict(self)
        for name in ("store_node", "nydusd", "nydus_image_sha256"):
            if raw[name] is None:
                del raw[name]  # Older releases reject unknown fields.
        if raw.get("store_node") and not raw["store_node"]["replica"]:
            for name in ("replica", "mirror_seconds"):
                del raw["store_node"][name]
        for name in ("data_device", "native_server_sha256", "package_cache"):
            if raw.get("store_node") and raw["store_node"][name] is None:
                del raw["store_node"][name]
        return raw

    def credentials(self, environ=None):
        environ = os.environ if environ is None else environ
        try:
            return environ[self.access_key_id_env], environ[self.secret_access_key_env]
        except KeyError as exc:
            raise ValueError(f"chunk store credentials are missing: {exc.args[0]}") from None

    def presigner(self, environ=None):
        from .chunk_index import S3Presigner
        key, secret = self.credentials(environ)
        return S3Presigner(self.endpoint, self.bucket, self.region, key, secret, path_style=self.force_path_style)

    def object_store(self, environ=None):
        """Index-service and builder side only: holds the S3 key."""
        from .chunk_index import ChunkObjectStore
        from .storage_native_s3 import Boto3S3ObjectClient
        key, secret = self.credentials(environ)
        client = Boto3S3ObjectClient(endpoint=self.endpoint, bucket=self.bucket, region=self.region,
                                     credentials={"access_key_id": key, "secret_access_key": secret},
                                     force_path_style=self.force_path_style)
        return ChunkObjectStore(client, self.presigner(environ), self.prefix, url_seconds=self.url_ttl_seconds)


def read_token(path, *, create=False):
    """An owner-only bearer token file; ``create`` makes one when absent."""
    path = Path(path)
    if create and not path.exists():
        import secrets
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            stream.write(secrets.token_hex(32) + "\n")
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_uid not in {0, os.geteuid()}:
            raise ValueError("chunk index token files must be owner-only regular files")
        token = stream.read(4097).strip()
    if not 32 <= len(token) <= 4096:
        raise ValueError("chunk index token has an invalid length")
    return token


@dataclass(frozen=True, config=STRICT_CONFIG)
class EnvironmentDeploymentConfig:
    """The fleet's images: sandbox workers run only immutable environments.
    Paths refer to owned controller-side key files."""
    trusted_keys_file: StrictStr
    signing_key_file: StrictStr = ""
    repository: RepoStr = "environments"
    # Builders convert each build into the chunk store (docs/images.md).
    builder_enabled: StrictBool = False
    cache_bytes: Annotated[StrictInt, Field(ge=256 * 1024)] = 1024 ** 3
    # Concurrent component attaches per worker backend. 1 keeps attach serial,
    # as before 0.8.3: a 48-way burst ran first commands 7x slower in parallel.
    attach_concurrency: Annotated[StrictInt, Field(ge=1, le=256)] = 1
    # A deleted sandbox's image stays mounted for the next sandbox of that
    # image; the worker collects idle images, least recently used first, only
    # while attached components exceed this percentage of its block devices.
    device_budget_percent: Annotated[StrictInt, Field(ge=1, le=100)] = DEFAULT_DEVICE_BUDGET_PERCENT
    # Chunk store M2: the gateway sets each create's environment root (from
    # image-roots.sqlite3, else the annotation). Only once every worker runs
    # 0.9.0 with a chunk store: a dispatched root needs both capabilities.
    dispatch_roots: StrictBool = False
    # Volume-free builds (M2 plan §5.4): the gateway regenerates an
    # OCI-released image a build names from its chunk-store root (nydus-image
    # on the gateway); release-oci may then release build inputs.
    regenerate_bases: StrictBool = False
    # Chunk-store (RAFS) images, off by default (C2.13, design §9 M1).
    chunk_store: ChunkStoreConfig | None = None
    # Sandbox builds (docs/images.md); None: every recipe builds on builders.
    sandbox_builds: SandboxBuildsConfig | None = None

    @field_validator("chunk_store", mode="before")
    @classmethod
    def _coerce_chunk_store(cls, value: object) -> ChunkStoreConfig | None:
        if value is None or isinstance(value, ChunkStoreConfig):
            return value
        return ChunkStoreConfig.from_dict(value)

    @field_validator("sandbox_builds", mode="before")
    @classmethod
    def _coerce_sandbox_builds(cls, value: object) -> SandboxBuildsConfig | None:
        if value is None or isinstance(value, SandboxBuildsConfig):
            return value
        return SandboxBuildsConfig.from_dict(value)

    @model_validator(mode="after")
    def _validate_environment_deployment(self) -> "EnvironmentDeploymentConfig":
        for name in ("trusted_keys_file", "signing_key_file"):
            value = getattr(self, name)
            if any(c in value for c in "\0\r\n") or (value and not Path(value).is_absolute()):
                raise ValueError(f"immutable environment {name} must be an absolute path")
        if not self.trusted_keys_file:
            raise ValueError("immutable environment producer trust is required")
        if self.builder_enabled and not self.signing_key_file:
            raise ValueError("immutable environment builder requires signing_key_file")
        if self.regenerate_bases and (self.chunk_store is None or self.chunk_store.store_node is None):
            raise ValueError("immutable environment regenerate_bases reads roots through chunk_store.store_node")
        if self.builder_enabled and (self.chunk_store is None or self.chunk_store.nydus_image_sha256 is None):
            raise ValueError("immutable environment builder needs a chunk_store with nydus_image_sha256")
        if self.sandbox_builds is not None and self.sandbox_builds.enabled and (
                not self.signing_key_file or not self.dispatch_roots or self.chunk_store is None
                or self.chunk_store.nydus_image_sha256 is None or self.chunk_store.store_node is None):
            raise ValueError("sandbox_builds needs signing_key_file, dispatch_roots and a chunk_store with "
                             "nydus_image_sha256 and a store_node")
        return self

    @classmethod
    def from_dict(cls, raw):
        if raw is None:
            return None
        if not isinstance(raw, dict):
            raise ValueError("immutable_environments must be an object")
        values = dict(raw)
        # Configs written for 0.10.0 and earlier may still name these. Builds
        # always end in the chunk store, so the EROFS builder's switches go.
        builder_format = values.pop("builder_format", "rafs")
        if builder_format != "rafs":
            raise ValueError(f"immutable_environments.builder_format {builder_format!r} is not supported: builders "
                             "only convert builds into the chunk store; delete the key")
        if not isinstance(values.pop("preserve_mtimes", False), bool):
            raise ValueError("immutable environment preserve_mtimes must be boolean")
        if not isinstance(values.pop("allow_paths", []), list):
            raise ValueError("immutable environment allow_paths must be a list")
        # Attach-time prefetch and startup traces are gone (configs written for
        # 0.10.0 and earlier name both); every read loads on demand, as it did
        # with nydusd, so either value means the same now.
        for name in ("prefetch_enabled", "shared_traces"):
            if not isinstance(values.pop(name, False), bool):
                raise ValueError(f"immutable environment {name} must be boolean")
        # Sandbox workers always run immutable environments (no Docker image
        # store); to_dict writes the key true for 0.10.0, which reads it.
        if values.pop("worker_enabled", True) is not True:
            raise ValueError("immutable_environments.worker_enabled must be true: sandbox workers only run "
                             "immutable environments; delete the key")
        return validate_dict(cls, values, label="immutable_environments")

    def to_dict(self):
        # Older releases reject unknown fields: write the switch only once set,
        # so a release rollback still reads configs rendered with it off.
        raw = asdict(self) | {"worker_enabled": True}
        if not self.regenerate_bases:
            del raw["regenerate_bases"]
        if self.device_budget_percent == DEFAULT_DEVICE_BUDGET_PERCENT:
            del raw["device_budget_percent"]
        if self.chunk_store is None:
            del raw["chunk_store"]
        else:
            raw["chunk_store"] = self.chunk_store.to_dict()
        if self.sandbox_builds is None:
            del raw["sandbox_builds"]
        else:
            raw["sandbox_builds"] = self.sandbox_builds.to_dict()
        return raw


def environment_registry_from_deployment(config):
    selected = config.immutable_environments
    if selected is None:
        return None
    return configured_environment_registry(config.registry_url, selected.repository, selected.trusted_keys_file)
