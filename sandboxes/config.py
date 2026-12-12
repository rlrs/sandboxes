from __future__ import annotations

from dataclasses import asdict, field, fields, replace
import ipaddress
import json
from pathlib import Path
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import Field, StrictBool, StrictInt, StrictStr, field_validator, model_validator
from pydantic.dataclasses import dataclass

from .models import ResourceQuantity, ScalePolicy
from .pools import WorkerPoolConfig
from .providers import (
    ProviderConfiguration,
    default_provider_configuration,
    validate_provider_configuration,
)
from .storage_native_registry import DEFAULT_MAX_CONCURRENT_PUBLICATIONS
from .telemetry import TelemetrySettings
from .environment_config import EnvironmentDeploymentConfig
from .validation import (
    AbsPathStr,
    CleanStr,
    EnvVarStr,
    NonEmptyStr,
    NonNegFloat,
    NonNegInt,
    PercentFloat,
    PortInt,
    PosFloat,
    PosInt,
    STRICT_ARBITRARY_CONFIG,
    STRICT_CONFIG,
    Sha1HexStr,
    StrictFiniteFloat,
    validate_dict,
)


DEPLOYMENT_CONFIG_SCHEMA = 5
DEFAULT_DATA_ROOT = "/work/data/ucloud-sandboxes/state"
DEFAULT_REGISTRY_MOUNT_POINT = "/work/data"
DEFAULT_REGISTRY_DATA_ROOT = "/work/data/ucloud-sandbox-registry/docker-registry"
DEFAULT_REGISTRY_ALIAS = "ucloud-sandbox-registry"
DEFAULT_INSTALL_ROOT = "/work/ucloud-sandboxes"
DEFAULT_DIRECT_RUNSC_COMMIT = "0" * 40
_REGISTRY_GUARD_DEFAULTS = {
    "registry_disk_guard_enabled": True,
    "registry_disk_cleanup_percent": 70.0,
    "registry_disk_target_percent": 60.0,
    "registry_disk_refuse_percent": 90.0,
    "registry_disk_gc_interval_seconds": 1800,
    "registry_reference_grace_seconds": 3600,
    "registry_blob_grace_seconds": 7200,
}
_RUNTIME_POLICY_FIELDS = {
    "builder_scale_down_idle_seconds",
    "heartbeat_ttl_seconds",
    "default_node_resources",
}


@dataclass(frozen=True, config=STRICT_CONFIG)
class SnapshotStoreConfig:
    """Durable authority for detached storage-native snapshots.

    Secrets are deliberately named by environment variable rather than stored
    in deployment.json.  The autoscaler resolves them only while rendering a
    worker's root-only credential file.
    """

    kind: Literal["registry", "s3"] = "registry"
    endpoint: CleanStr = ""
    bucket: CleanStr = ""
    region: CleanStr = ""
    prefix: CleanStr = "ucloud-sandboxes"
    access_key_id_env: EnvVarStr = "UCLOUD_SNAPSHOT_S3_ACCESS_KEY_ID"
    secret_access_key_env: EnvVarStr = "UCLOUD_SNAPSHOT_S3_SECRET_ACCESS_KEY"
    security_token_env: EnvVarStr = "UCLOUD_SNAPSHOT_S3_SECURITY_TOKEN"

    @model_validator(mode="after")
    def _validate_store(self) -> "SnapshotStoreConfig":
        if self.kind == "registry":
            if self.endpoint or self.bucket or self.region:
                raise ValueError(
                    "registry snapshot store cannot configure S3 endpoint, bucket, or region"
                )
            return self
        if not self.endpoint.startswith(("http://", "https://")):
            raise ValueError("snapshot_store.endpoint must be HTTP(S) for S3")
        if "/" in self.bucket or not self.bucket:
            raise ValueError("snapshot_store.bucket is invalid")
        if not self.region:
            raise ValueError("snapshot_store.region is required for S3")
        normalized_prefix = self.prefix.strip("/")
        if not normalized_prefix or any(
            part in {"", ".", ".."} for part in normalized_prefix.split("/")
        ):
            raise ValueError("snapshot_store.prefix is invalid")
        endpoint = normalize_s3_endpoint(
            self.endpoint,
            bucket=self.bucket,
            region=self.region,
        )
        object.__setattr__(self, "endpoint", endpoint)
        object.__setattr__(self, "prefix", normalized_prefix)
        return self

    @classmethod
    def from_dict(cls, raw: object) -> "SnapshotStoreConfig":
        return validate_dict(cls, raw, label="snapshot_store", require_all=True)


@dataclass(frozen=True, config=STRICT_CONFIG)
class RegistryStoreConfig:
    """Storage driver used by the deployment's private OCI registry.

    Filesystem deployments retain the existing fail-closed mount contract.
    S3 deployments keep credentials out of deployment.json and let Docker
    Distribution store OCI blobs below an isolated bucket prefix.
    """

    kind: Literal["filesystem", "s3"] = "filesystem"
    mount_point: CleanStr = DEFAULT_REGISTRY_MOUNT_POINT
    data_root: CleanStr = DEFAULT_REGISTRY_DATA_ROOT
    endpoint: CleanStr = ""
    bucket: CleanStr = ""
    region: CleanStr = ""
    prefix: CleanStr = ""
    access_key_id_env: EnvVarStr = "UCLOUD_REGISTRY_S3_ACCESS_KEY_ID"
    secret_access_key_env: EnvVarStr = "UCLOUD_REGISTRY_S3_SECRET_ACCESS_KEY"
    force_path_style: StrictBool = False

    @model_validator(mode="after")
    def _validate_store(self) -> "RegistryStoreConfig":
        if self.kind == "filesystem":
            for label, value in (
                ("registry_store.mount_point", self.mount_point),
                ("registry_store.data_root", self.data_root),
            ):
                if not value or not Path(value).is_absolute() or value == "/":
                    raise ValueError(f"{label} must be an absolute non-root path")
            if not Path(self.data_root).is_relative_to(Path(self.mount_point)):
                raise ValueError(
                    "registry_store.data_root must be inside registry_store.mount_point"
                )
            if self.endpoint or self.bucket or self.region or self.prefix:
                raise ValueError(
                    "filesystem registry store cannot configure S3 endpoint, "
                    "bucket, region, or prefix"
                )
            if self.force_path_style:
                raise ValueError(
                    "registry_store.force_path_style requires an S3 registry store"
                )
            return self
        if self.mount_point or self.data_root:
            raise ValueError(
                "S3 registry store cannot configure filesystem mount_point or data_root"
            )
        if not self.endpoint.startswith(("http://", "https://")):
            raise ValueError("registry_store.endpoint must be HTTP(S) for S3")
        if "/" in self.bucket or not self.bucket:
            raise ValueError("registry_store.bucket is invalid")
        if not self.region:
            raise ValueError("registry_store.region is required for S3")
        normalized_prefix = self.prefix.strip("/")
        if not normalized_prefix or any(
            part in {"", ".", ".."} for part in normalized_prefix.split("/")
        ):
            raise ValueError("registry_store.prefix is invalid")
        endpoint = normalize_s3_endpoint(
            self.endpoint,
            bucket=self.bucket,
            region=self.region,
            field_name="registry_store.endpoint",
        )
        object.__setattr__(self, "endpoint", endpoint)
        object.__setattr__(self, "prefix", normalized_prefix)
        return self

    @classmethod
    def from_dict(cls, raw: object) -> "RegistryStoreConfig":
        return validate_dict(cls, raw, label="registry_store", require_all=True)


def normalize_s3_endpoint(
    endpoint: str,
    *,
    bucket: str,
    region: str,
    field_name: str = "snapshot_store.endpoint",
) -> str:
    """Return an SDK endpoint origin, accepting Hetzner's bucket URL too."""

    parsed = urlsplit(endpoint)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(f"{field_name} must be an HTTP(S) origin")
    hostname = parsed.hostname.rstrip(".").lower()
    if hostname == f"{bucket}.{region}.your-objectstorage.com".lower():
        hostname = f"{region}.your-objectstorage.com".lower()
    netloc = hostname
    if parsed.port is not None:
        netloc += f":{parsed.port}"
    return urlunsplit((parsed.scheme, netloc, "", "", ""))


# Always on after 0.10.0: noded's front door, creates, execs and pause tier,
# the pause tier itself, node-local model waits and split memory backing
# (docs/architecture.md). Deployment files may name them, true only, and
# to_dict writes them true, so 0.10.0 still loads the same file on a rollback.
RETIRED_NODED_FLAGS = (
    "direct_node_front_door", "direct_node_rust_create", "direct_node_rust_exec",
    "direct_node_rust_pause", "direct_pause_tier", "direct_local_model_waits",
    "direct_split_memory_backing", "direct_node_standalone_rust",
)
RETIRED_FALSE_FLAGS = ("direct_reflink_memory_restore",)


@dataclass(frozen=True, config=STRICT_CONFIG)
class SandboxPoolConfig:
    product_id: NonEmptyStr = "cpu-amd-zen5-32-vcpu"
    disk_gb: PosInt = 2000
    default_vcpu: PosFloat = 32.0
    default_memory_mb: PosInt = 98_304
    docker_quota_image_gb: PosInt = 440
    swap_gb: NonNegInt = 96
    direct_runsc_commit: Sha1HexStr = DEFAULT_DIRECT_RUNSC_COMMIT
    direct_network_allow_tcp: tuple[NonEmptyStr, ...] = ()
    network_relays: dict[str, str] = field(default_factory=dict)
    storage_native_repository: Annotated[NonEmptyStr, Field(pattern=r"^[a-z0-9._/-]+$")] = "ucloud-sandbox-snapshots"
    storage_native_cache_gb: PosInt = 32
    # The backend prewarms the low watermark at boot and refills toward it, so
    # a create burst up to the per-node create target takes pooled devices
    # instead of creating ublk devices in the request path (phase 4, O3).
    storage_native_pool_low_watermark: NonNegInt = 64
    storage_native_pool_high_watermark: PosInt = 64
    # Optional operator override. Disk quota and live memory admission provide
    # the default capacity bounds; a fixed device count ignores machine size.
    storage_native_max_ublk_devices: NonNegInt = 0
    storage_native_max_concurrent_publications: PosInt = (
        DEFAULT_MAX_CONCURRENT_PUBLICATIONS
    )
    # The storage daemon's bound on concurrent new-workspace prepares, its own
    # admission class beside the lifecycle slots. 0 follows
    # policy.create_target_concurrency_per_node.
    storage_native_max_concurrent_prepares: NonNegInt = 0
    direct_disk_headroom_mb: PosInt = 16 * 1024
    direct_max_concurrent_restores: PosInt = 8
    direct_idle_park_seconds: NonNegFloat = 0.0
    direct_ram_memory_backing: StrictBool = True
    # zswap ahead of the pause tier's swap: only for measured compressible heaps.
    direct_pause_tier_zswap: StrictBool = False
    # Split workspaces start with an XFS filesystem this large and grow online
    # toward disk_mb (docs/architecture.md). 0 formats full-size workspaces.
    direct_workspace_initial_grant_mb: NonNegInt = 512
    max_concurrent_image_pulls: PosInt = 8

    @field_validator("direct_network_allow_tcp", mode="before")
    @classmethod
    def _coerce_allow_tcp(cls, value: object) -> object:
        if isinstance(value, (list, tuple)):
            return tuple(value)
        raise ValueError("sandbox.direct_network_allow_tcp must be an array of non-empty strings")

    @field_validator("network_relays", mode="before")
    @classmethod
    def _coerce_relays(cls, value: object) -> dict[str, str]:
        from .relay_network import parse_network_relays
        return {
            name: relay.endpoint
            for name, relay in parse_network_relays(value).items()
        }

    @model_validator(mode="after")
    def _validate_pool(self) -> "SandboxPoolConfig":
        if self.storage_native_pool_low_watermark > self.storage_native_pool_high_watermark:
            raise ValueError(
                "sandbox.storage_native_pool_low_watermark cannot exceed "
                "sandbox.storage_native_pool_high_watermark"
            )
        if (
            self.storage_native_max_ublk_devices > 0
            and self.storage_native_pool_high_watermark > self.storage_native_max_ublk_devices
        ):
            raise ValueError(
                "sandbox.storage_native_pool_high_watermark cannot exceed "
                "sandbox.storage_native_max_ublk_devices"
            )
        if self.swap_gb < 1:
            raise ValueError("the pause tier requires sandbox.swap_gb")
        if self.direct_workspace_initial_grant_mb and self.direct_workspace_initial_grant_mb < 512:
            raise ValueError("sandbox.direct_workspace_initial_grant_mb must be 0 or at least 512")
        if self.resources.disk_mb < 1:
            raise ValueError(
                "sandbox disk must exceed Docker, swap, storage cache, and "
                "direct-runtime headroom"
            )
        return self

    @property
    def resources(self) -> ResourceQuantity:
        reserved_mb = (
            self.docker_quota_image_gb * 1024
            + self.swap_gb * 1024
            + self.storage_native_cache_gb * 1024
            + self.direct_disk_headroom_mb
        )
        return ResourceQuantity(
            vcpu=self.default_vcpu,
            memory_mb=self.default_memory_mb,
            disk_mb=self.disk_gb * 1024 - reserved_mb,
        )

    @classmethod
    def from_dict(cls, raw: object) -> "SandboxPoolConfig":
        # Optional extension of schema 5; existing deployment files remain valid.
        if isinstance(raw, dict):
            raw = {
                "network_relays": {},
                "direct_ram_memory_backing": True,
                "direct_pause_tier_zswap": False,
                "direct_workspace_initial_grant_mb": cls.direct_workspace_initial_grant_mb,
                "storage_native_max_concurrent_prepares": 0,
                **raw,
            }
            raw.pop("direct_node_rust_admission", None)
            for name in RETIRED_NODED_FLAGS:
                if raw.pop(name, True) is not True:
                    raise ValueError(
                        f"sandbox.{name} is retired and must be true or absent: "
                        "the agent and noded always run it"
                    )
            for name in RETIRED_FALSE_FLAGS:
                if raw.pop(name, False) is not False:
                    raise ValueError(f"sandbox.{name} is retired and must be false or absent")
        return validate_dict(cls, raw, label="sandbox", require_all=True)


@dataclass(frozen=True, config=STRICT_CONFIG)
class DedicatedSandboxConfig:
    """Optional dedicated-resource worker pool (whole physical cores, hard RAM).

    Disabled by default. Workers in this pool advertise ``dedicated-resources-v1``
    and ``dedicated-only-v1`` so shared sandboxes never land on them, reserve
    ``host_reserved_cores`` and ``host_reserved_memory_mb`` for host daemons,
    and pin each sandbox to whole physical core sibling groups without CFS
    throttling or swap. Set ``max_sandboxes_per_node=1`` for whole-VM exclusivity.
    """

    enabled: StrictBool = False
    product_id: NonEmptyStr = "ccx43"
    disk_gb: PosInt = 320
    default_vcpu: Annotated[StrictFiniteFloat, Field(ge=1.0)] = 14.0
    default_memory_mb: Annotated[StrictInt, Field(ge=256)] = 60_000
    min_nodes: NonNegInt = 0
    max_nodes: NonNegInt = 4
    host_reserved_cores: NonNegInt = 1
    host_reserved_memory_mb: NonNegInt = 2048
    max_sandboxes_per_node: NonNegInt = 0
    scale_down_idle_seconds: PosInt = 300
    docker_quota_image_gb: PosInt = 64
    storage_native_cache_gb: PosInt = 32
    direct_disk_headroom_mb: PosInt = 16 * 1024

    @model_validator(mode="after")
    def _validate_pool(self) -> "DedicatedSandboxConfig":
        if self.min_nodes > self.max_nodes:
            raise ValueError(
                "dedicated_sandbox.min_nodes cannot exceed dedicated_sandbox.max_nodes"
            )
        if self.resources.disk_mb < 1:
            raise ValueError(
                "dedicated_sandbox disk must exceed Docker, storage cache, and "
                "direct-runtime headroom"
            )
        return self

    @property
    def resources(self) -> ResourceQuantity:
        reserved_mb = (
            self.docker_quota_image_gb * 1024
            + self.storage_native_cache_gb * 1024
            + self.direct_disk_headroom_mb
        )
        return ResourceQuantity(
            vcpu=self.default_vcpu,
            memory_mb=self.default_memory_mb,
            disk_mb=self.disk_gb * 1024 - reserved_mb,
        )

    @classmethod
    def from_dict(cls, raw: object) -> "DedicatedSandboxConfig | None":
        if raw is None:
            return None
        return validate_dict(cls, raw, label="dedicated_sandbox")


@dataclass(frozen=True, config=STRICT_CONFIG)
class BuilderPoolConfig:
    product_id: NonEmptyStr = "cpu-amd-zen5-16-vcpu"
    disk_gb: PosInt = 250
    docker_quota_image_gb: NonNegInt = 200
    max_nodes: NonNegInt = 1
    scale_down_idle_seconds: NonNegInt = 900
    max_concurrent_image_pulls: PosInt = 8
    buildx_cache_ref: StrictStr = ""
    buildx_cache_max_bytes: PosInt = 32 * 1024**3
    buildx_cache_max_entries: PosInt = 64
    buildx_cache_max_age_seconds: PosInt = 7 * 86400
    build_execution_timeout_seconds: PosFloat = 1800.0
    max_finishing_builds: Annotated[StrictInt, Field(ge=0, le=2)] = 0

    @model_validator(mode="after")
    def _validate_pool(self) -> "BuilderPoolConfig":
        if self.disk_gb < self.docker_quota_image_gb + 32:
            raise ValueError(
                "builder.disk_gb must leave at least 32 GB outside the Docker quota"
            )
        return self

    @classmethod
    def from_dict(cls, raw: object) -> "BuilderPoolConfig":
        return validate_dict(
            cls,
            raw,
            label="builder",
            require_all=True,
            optional={"build_execution_timeout_seconds", "max_finishing_builds"},
        )


@dataclass(frozen=True, config=STRICT_CONFIG)
class RelayPostgresConfig:
    dsn_file: AbsPathStr
    schema: Annotated[NonEmptyStr, Field(max_length=63, pattern=r"^ucloud_shared(?:_[a-z0-9_]+)?$")] = "ucloud_shared"
    max_connections: PosInt = 16
    storage_budget_bytes: Annotated[StrictInt, Field(ge=32 * 1024**2 + 65536)] = 64 * 1024**3

    @classmethod
    def from_dict(cls, raw):
        if raw is None:
            return None
        return validate_dict(cls, raw, label="relay_postgres")


@dataclass(frozen=True, config=STRICT_CONFIG)
class UpstreamMirror:
    registry: NonEmptyStr
    port: PortInt
    # Root-only env file with REGISTRY_PROXY_USERNAME/REGISTRY_PROXY_PASSWORD.
    credentials_file: StrictStr = ""

    @field_validator("registry")
    @classmethod
    def _validate_registry(cls, value: str) -> str:
        if (
            value != value.lower()
            or "." not in value
            or value.endswith(".docker.io")
            or any(c not in "abcdefghijklmnopqrstuvwxyz0123456789.-" for c in value)
        ):
            raise ValueError(
                f"upstream_mirror registry {value!r} must be a lowercase host such as docker.io"
            )
        return value

    @field_validator("credentials_file")
    @classmethod
    def _validate_credentials_file(cls, value: str) -> str:
        if not value:
            return ""
        cleaned = value.strip()
        if any(ch in value for ch in ("\x00", "\r", "\n")) or not Path(cleaned).is_absolute() or cleaned == "/":
            raise ValueError("upstream_mirror.upstreams[].credentials_file must be an absolute non-root path")
        return cleaned

    @property
    def remote_url(self) -> str:
        return "https://" + ("registry-1.docker.io" if self.registry == "docker.io" else self.registry)


@dataclass(frozen=True, config=STRICT_CONFIG)
class UpstreamMirrorConfig:
    """C2.15: one Distribution proxy-mode instance per upstream registry."""

    listen_address: NonEmptyStr
    storage_root: AbsPathStr
    upstreams: tuple[UpstreamMirror, ...]
    # Distribution treats a zero TTL as "never expire"; the cache is always bounded.
    ttl_hours: PosInt = 168
    max_bytes: Annotated[StrictInt, Field(ge=1024**3)] = 256 * 1024**3

    @field_validator("listen_address")
    @classmethod
    def _validate_listen_address(cls, value: str) -> str:
        try:
            address = ipaddress.IPv4Address(value)
        except ValueError as exc:
            raise ValueError("upstream_mirror.listen_address must be an IPv4 address") from exc
        if not address.is_unspecified and (address.is_loopback or not address.is_private):
            raise ValueError("upstream_mirror.listen_address must be a private address or 0.0.0.0")
        return str(address)

    @field_validator("upstreams", mode="before")
    @classmethod
    def _coerce_upstreams(cls, value: object) -> object:
        if not isinstance(value, (list, tuple)) or not value:
            raise ValueError("upstream_mirror.upstreams must be a non-empty array")
        return tuple(value)

    @model_validator(mode="after")
    def _validate_distinct(self) -> "UpstreamMirrorConfig":
        if (
            len({u.registry for u in self.upstreams}) != len(self.upstreams)
            or len({u.port for u in self.upstreams}) != len(self.upstreams)
        ):
            raise ValueError("upstream_mirror upstream registries and ports must be distinct")
        return self

    @classmethod
    def from_dict(cls, raw: object) -> "UpstreamMirrorConfig | None":
        if raw is None:
            return None
        return validate_dict(cls, raw, label="upstream_mirror")

    def to_dict(self) -> dict[str, Any]:
        return {**asdict(self), "upstreams": [asdict(item) for item in self.upstreams]}

    def storage_dir(self, upstream: UpstreamMirror) -> Path:
        return Path(self.storage_root) / upstream.registry

    def local_url(self, upstream: UpstreamMirror) -> str:
        """How processes on the gateway itself reach a mirror."""

        host = "127.0.0.1" if self.listen_address == "0.0.0.0" else self.listen_address
        return f"http://{host}:{upstream.port}"


@dataclass(frozen=True, config=STRICT_ARBITRARY_CONFIG)
class DeploymentConfig:
    schema: PosInt
    deployment_id: NonEmptyStr
    provider: ProviderConfiguration
    data_root: AbsPathStr
    registry_store: RegistryStoreConfig
    gateway_private_host: NonEmptyStr
    registry_private_ip: CleanStr
    gateway_port: PortInt
    gateway_heartbeat_ttl_seconds: PosInt
    gateway_max_concurrent_sandbox_creates: NonNegInt
    gateway_max_http_request_threads: PosInt
    # Public gateway processes sharing the port (SO_REUSEPORT) on this host.
    gateway_processes: Annotated[StrictInt, Field(ge=1, le=16)]
    relay_port: PortInt
    relay_request_timeout_seconds: PosInt
    relay_worker_lease_seconds: PosInt
    relay_completed_request_retention_seconds: PosInt
    registry_port: PortInt
    registry_retention_days: PosFloat
    registry_keep_per_repository: NonNegInt
    autoscaler_interval_seconds: Annotated[StrictFiniteFloat, Field(ge=1.0)]
    autoscaler_max_init_per_cycle: NonNegInt
    autoscaler_init_retry_seconds: NonNegInt
    autoscaler_init_timeout_seconds: PosInt
    autoscaler_max_pending_delete_retries_per_cycle: NonNegInt
    # Worker registrations a failed create left in ``planned`` (stuck_starts.py);
    # 0 leaves them for an operator.
    autoscaler_max_stuck_start_deletes_per_cycle: NonNegInt
    # Worker sandboxes in later states whose id has no route; 0 leaves them.
    autoscaler_max_unrouted_sandbox_deletes_per_cycle: NonNegInt
    autoscaler_max_orphaned_migration_reconciles_per_cycle: NonNegInt
    autoscaler_max_storage_native_detaches_per_cycle: NonNegInt
    heartbeat_interval_seconds: PosInt
    telemetry: TelemetrySettings
    snapshot_store: SnapshotStoreConfig
    policy: ScalePolicy
    sandbox: SandboxPoolConfig
    builder: BuilderPoolConfig
    dedicated_sandbox: DedicatedSandboxConfig | None = None
    pools: dict[str, WorkerPoolConfig] = field(default_factory=dict)
    node_package_root: AbsPathStr = DEFAULT_INSTALL_ROOT + "/release"
    relay_postgres: RelayPostgresConfig | None = None
    immutable_environments: EnvironmentDeploymentConfig | None = None
    upstream_mirror: UpstreamMirrorConfig | None = None
    # Filesystem registry disk guard (docs/images.md): at the cleanup
    # threshold the registry-pressure unit prunes, evicts least-recently-used
    # managed images down to the target, and garbage collects; at the refuse
    # threshold the gateway stops accepting image builds and imports.
    # Set false on shared filesystems where whole-volume statvfs percentages do
    # not reflect registry usage.
    registry_disk_guard_enabled: StrictBool = True
    registry_disk_cleanup_percent: PercentFloat = 70.0
    registry_disk_target_percent: PercentFloat = 60.0
    registry_disk_refuse_percent: PercentFloat = 90.0
    # Minimum spacing between pressure-triggered blob sweeps without eviction.
    registry_disk_gc_interval_seconds: Annotated[StrictInt, Field(ge=60)] = 1800
    # Unreferenced snapshots, environments, and evictable images younger than
    # this stay.
    registry_reference_grace_seconds: Annotated[StrictInt, Field(ge=300)] = 3600
    # The quiescent blob collector keeps unreferenced blobs and links younger than
    # this to preserve uploads between requests; writers are always fenced.
    registry_blob_grace_seconds: Annotated[StrictInt, Field(ge=1800)] = 7200

    @field_validator("schema")
    @classmethod
    def _validate_schema(cls, value: int) -> int:
        if value != DEPLOYMENT_CONFIG_SCHEMA:
            raise ValueError(f"unsupported deployment config schema: {value}")
        return value

    @model_validator(mode="after")
    def _validate_deployment(self) -> "DeploymentConfig":
        if not (
            self.registry_disk_target_percent
            <= self.registry_disk_cleanup_percent
            <= self.registry_disk_refuse_percent
        ):
            raise ValueError(
                "registry disk thresholds must satisfy target <= cleanup <= refuse"
            )
        if self.snapshot_store.kind != "registry":
            raise ValueError(
                "split memory backing requires registry checkpoint publication; S3 split checkpoints are unsupported"
            )
        if self.gateway_port in {self.relay_port, self.registry_port} or (
            self.relay_port == self.registry_port
        ):
            raise ValueError("gateway, relay, and registry ports must be distinct")
        if self.builder.buildx_cache_ref:
            authority = self.builder.buildx_cache_ref.partition("/")[0]
            if authority != f"{self.registry_endpoint_host}:{self.registry_port}":
                raise ValueError(
                    "builder.buildx_cache_ref must use this deployment's private registry"
                )
        if (mirror := self.upstream_mirror) is not None:
            # 5001 is the private registry's loopback debug listener.
            if {u.port for u in mirror.upstreams} & {
                self.gateway_port,
                self.relay_port,
                self.registry_port,
                5001,
            }:
                raise ValueError(
                    "upstream_mirror ports must differ from the gateway, relay and registry ports"
                )
            root = Path(mirror.storage_root)
            if self.registry_store.kind == "filesystem" and (
                not root.is_relative_to(self.registry_store.mount_point)
                or root.is_relative_to(self.registry_data_dir())
                or self.registry_data_dir().is_relative_to(root)
            ):
                raise ValueError(
                    "upstream_mirror.storage_root must be on the registry Volume, "
                    "outside registry_store.data_root"
                )
            # Docker's own builder mirrors only Docker Hub; other upstreams need
            # the shared docker-container BuildKit builder (buildkitd.toml).
            if any(u.registry != "docker.io" for u in mirror.upstreams) and not self.builder.buildx_cache_ref:
                raise ValueError(
                    "upstream_mirror upstreams other than docker.io require builder.buildx_cache_ref"
                )
        return self

    @classmethod
    def default(cls, scope_id: str = "project-id") -> "DeploymentConfig":
        sandbox = SandboxPoolConfig()
        builder = BuilderPoolConfig()
        return cls(
            schema=DEPLOYMENT_CONFIG_SCHEMA,
            deployment_id="production",
            provider=default_provider_configuration(scope_id),
            data_root=DEFAULT_DATA_ROOT,
            registry_store=RegistryStoreConfig(),
            gateway_private_host="sandbox-gateway-production",
            registry_private_ip="",
            gateway_port=8090,
            gateway_heartbeat_ttl_seconds=120,
            gateway_max_concurrent_sandbox_creates=0,
            gateway_max_http_request_threads=1536,
            gateway_processes=1,
            relay_port=8092,
            relay_request_timeout_seconds=7200,
            relay_worker_lease_seconds=600,
            relay_completed_request_retention_seconds=3600,
            registry_port=5000,
            registry_retention_days=30.0,
            registry_keep_per_repository=0,
            autoscaler_interval_seconds=5.0,
            autoscaler_max_init_per_cycle=4,
            autoscaler_init_retry_seconds=30,
            autoscaler_init_timeout_seconds=1800,
            autoscaler_max_pending_delete_retries_per_cycle=16,
            autoscaler_max_stuck_start_deletes_per_cycle=0,
            autoscaler_max_unrouted_sandbox_deletes_per_cycle=0,
            autoscaler_max_orphaned_migration_reconciles_per_cycle=128,
            autoscaler_max_storage_native_detaches_per_cycle=2,
            heartbeat_interval_seconds=20,
            telemetry=TelemetrySettings(),
            snapshot_store=SnapshotStoreConfig(),
            policy=replace(
                ScalePolicy(),
                heartbeat_ttl_seconds=120,
                builder_scale_down_idle_seconds=builder.scale_down_idle_seconds,
                default_node_resources=sandbox.resources,
            ),
            sandbox=sandbox,
            builder=builder,
        )

    @classmethod
    def from_file(cls, path: Path) -> "DeploymentConfig":
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError("deployment config is not valid JSON") from exc
        return cls.from_dict(raw)

    @classmethod
    def from_dict(cls, raw: object) -> "DeploymentConfig":
        if not isinstance(raw, dict):
            raise ValueError("deployment config must be a JSON object")
        values = {
            "node_package_root": DEFAULT_INSTALL_ROOT + "/release",
            "dedicated_sandbox": None,
            "pools": {},
            "relay_postgres": None,
            "immutable_environments": None,
            "upstream_mirror": None,
            "gateway_processes": 1,
            "autoscaler_max_stuck_start_deletes_per_cycle": 0,
            "autoscaler_max_unrouted_sandbox_deletes_per_cycle": 0,
            **_REGISTRY_GUARD_DEFAULTS,
            **raw,
        }
        # Configs written for 0.9.75 and earlier may still name the placement.
        placement = values.pop("gateway_create_placement", "power_of_k")
        if placement != "power_of_k":
            raise ValueError(
                f"gateway_create_placement {placement!r} is not supported: ranked placement "
                "was removed and power_of_k is the only create placement; delete the key"
            )
        schema = values.get("schema")
        if isinstance(schema, bool) or not isinstance(schema, int) or schema < 1:
            raise ValueError("schema must be a positive integer")
        if schema != DEPLOYMENT_CONFIG_SCHEMA:
            raise ValueError(f"unsupported deployment config schema: {schema}")
        expected = {item.name for item in fields(cls)}
        missing = sorted(expected - set(values))
        extra = sorted(set(values) - expected)
        if missing or extra:
            details = []
            if missing:
                details.append("missing: " + ", ".join(missing))
            if extra:
                details.append("unknown: " + ", ".join(extra))
            raise ValueError(f"deployment config fields do not match schema ({'; '.join(details)})")
        provider = ProviderConfiguration.from_dict(values["provider"])
        if provider.kind == "ucloud" and "session_file" in provider.settings:
            raise ValueError("provider ucloud contains unknown fields: session_file")
        validate_provider_configuration(provider)
        sandbox = SandboxPoolConfig.from_dict(values["sandbox"])
        builder = BuilderPoolConfig.from_dict(values["builder"])
        heartbeat_ttl = values["gateway_heartbeat_ttl_seconds"]
        if isinstance(heartbeat_ttl, bool) or not isinstance(heartbeat_ttl, int) or heartbeat_ttl < 1:
            raise ValueError("gateway_heartbeat_ttl_seconds must be at least 1")
        decoded = {
            **values,
            "provider": provider,
            "sandbox": sandbox,
            "builder": builder,
            "dedicated_sandbox": DedicatedSandboxConfig.from_dict(values["dedicated_sandbox"]),
            "pools": _decode_pools(values["pools"]),
            "registry_store": RegistryStoreConfig.from_dict(values["registry_store"]),
            "snapshot_store": SnapshotStoreConfig.from_dict(values["snapshot_store"]),
            "telemetry": TelemetrySettings.from_dict(values["telemetry"]),
            "relay_postgres": RelayPostgresConfig.from_dict(values["relay_postgres"]),
            "immutable_environments": EnvironmentDeploymentConfig.from_dict(values["immutable_environments"]),
            "upstream_mirror": UpstreamMirrorConfig.from_dict(values["upstream_mirror"]),
            "policy": _decode_policy(
                values["policy"],
                heartbeat_ttl_seconds=heartbeat_ttl,
                builder_scale_down_idle_seconds=builder.scale_down_idle_seconds,
                default_node_resources=sandbox.resources,
            ),
        }
        return validate_dict(cls, decoded, label="deployment config")

    def control_state_file(self) -> Path:
        return self._state_file("control-state.sqlite")

    def image_file(self) -> Path:
        return self._state_file("images.sqlite")

    def routing_file(self) -> Path:
        return self._state_file("routes.sqlite")

    def registry_usage_file(self) -> Path:
        return self._state_file("registry-usage.sqlite")

    def registry_maintenance_state_file(self) -> Path:
        return self._state_file("registry-maintenance.json")

    def metrics_path(self) -> Path:
        return self._state_file("metrics.sqlite")

    def usage_history_file(self) -> Path:
        return self._state_file("usage-history.json")

    def autoscaler_state_file(self) -> Path:
        return self._state_file("autoscaler-state.sqlite")

    def session_file(self) -> Path:
        return self._state_file("ucloud-session.json")

    def gateway_token_file(self) -> Path:
        return self._state_file("gateway-token")

    def sandbox_api_token_file(self) -> Path:
        return self._state_file("sandbox-api-token")

    def heartbeat_token_file(self) -> Path:
        return self._state_file("heartbeat-token")

    def node_control_token_file(self) -> Path:
        return self._state_file("node-control-token")

    def relay_sandbox_token_file(self) -> Path:
        return self._state_file("relay-sandbox-token")

    def relay_worker_token_file(self) -> Path:
        return self._state_file("relay-worker-token")

    def init_ssh_private_key_file(self) -> Path:
        return self._state_file("ssh/gateway-init")

    def init_authorized_key_file(self) -> Path:
        return self._state_file("ssh/gateway-init.pub")

    def sandbox_node_package_bundle(self) -> Path:
        return Path(self.node_package_root) / "sandbox-node-package.tar.gz"

    def builder_node_package_bundle(self) -> Path:
        return Path(self.node_package_root) / "builder-node-package.tar.gz"

    def registry_data_dir(self) -> Path:
        if self.registry_store.kind != "filesystem":
            raise ValueError("S3 registry store has no local registry data directory")
        return Path(self.registry_store.data_root)

    @property
    def registry_mount_point(self) -> str:
        """Compatibility accessor for filesystem-specific deployment code."""

        return self.registry_store.mount_point

    @property
    def registry_data_root(self) -> str:
        """Compatibility accessor for filesystem-specific deployment code."""

        return self.registry_store.data_root

    @property
    def registry_endpoint_host(self) -> str:
        return (
            DEFAULT_REGISTRY_ALIAS
            if self.registry_private_ip
            else self.gateway_private_host
        )

    @property
    def registry_url(self) -> str:
        return f"http://127.0.0.1:{self.registry_port}"

    @property
    def registry_worker_url(self) -> str:
        return f"http://{self.registry_endpoint_host}:{self.registry_port}"

    @property
    def registry_host_alias(self) -> str:
        if not self.registry_private_ip:
            return ""
        return f"{DEFAULT_REGISTRY_ALIAS}={self.registry_private_ip}"

    def upstream_mirror_authorities(self) -> dict[str, str]:
        """Upstream registry -> the mirror authority builders and nodes use."""

        mirror = self.upstream_mirror
        if mirror is None:
            return {}
        host = self.registry_endpoint_host if mirror.listen_address == "0.0.0.0" else mirror.listen_address
        return {u.registry: f"{host}:{u.port}" for u in mirror.upstreams}

    @property
    def heartbeat_url(self) -> str:
        return (
            f"http://{self.gateway_private_host}:{self.gateway_port}/v1/nodes/heartbeat"
        )

    def to_dict(self) -> dict[str, Any]:
        policy = asdict(self.policy)
        for name in _RUNTIME_POLICY_FIELDS:
            policy.pop(name)
        provider = self.provider.to_dict()
        if self.provider.kind == "ucloud":
            provider.pop("session_file", None)
        # A rollback to 0.10.0 reads a missing flag as false.
        sandbox = {**asdict(self.sandbox), **dict.fromkeys(RETIRED_NODED_FLAGS, True)}
        sandbox["direct_network_allow_tcp"] = list(
            self.sandbox.direct_network_allow_tcp
        )
        return {
            "schema": self.schema,
            "deployment_id": self.deployment_id,
            **({"relay_postgres": asdict(self.relay_postgres)} if self.relay_postgres is not None else {}),
            **({"immutable_environments": self.immutable_environments.to_dict()} if self.immutable_environments is not None else {}),
            **({"upstream_mirror": self.upstream_mirror.to_dict()} if self.upstream_mirror is not None else {}),
            "provider": provider,
            "data_root": self.data_root,
            **(
                {"node_package_root": self.node_package_root}
                if self.node_package_root != DEFAULT_INSTALL_ROOT + "/release"
                else {}
            ),
            "registry_store": asdict(self.registry_store),
            "gateway_private_host": self.gateway_private_host,
            "registry_private_ip": self.registry_private_ip,
            "gateway_port": self.gateway_port,
            "gateway_heartbeat_ttl_seconds": self.gateway_heartbeat_ttl_seconds,
            "gateway_max_concurrent_sandbox_creates": (
                self.gateway_max_concurrent_sandbox_creates
            ),
            "gateway_max_http_request_threads": self.gateway_max_http_request_threads,
            "gateway_processes": self.gateway_processes,
            "relay_port": self.relay_port,
            "relay_request_timeout_seconds": self.relay_request_timeout_seconds,
            "relay_worker_lease_seconds": self.relay_worker_lease_seconds,
            "relay_completed_request_retention_seconds": (
                self.relay_completed_request_retention_seconds
            ),
            "registry_port": self.registry_port,
            "registry_retention_days": self.registry_retention_days,
            "registry_keep_per_repository": self.registry_keep_per_repository,
            **({"registry_disk_guard_enabled": False} if not self.registry_disk_guard_enabled else {}),
            "registry_disk_cleanup_percent": self.registry_disk_cleanup_percent,
            "registry_disk_target_percent": self.registry_disk_target_percent,
            "registry_disk_refuse_percent": self.registry_disk_refuse_percent,
            "registry_disk_gc_interval_seconds": self.registry_disk_gc_interval_seconds,
            "registry_reference_grace_seconds": self.registry_reference_grace_seconds,
            "registry_blob_grace_seconds": self.registry_blob_grace_seconds,
            "autoscaler_interval_seconds": self.autoscaler_interval_seconds,
            "autoscaler_max_init_per_cycle": self.autoscaler_max_init_per_cycle,
            "autoscaler_init_retry_seconds": self.autoscaler_init_retry_seconds,
            "autoscaler_init_timeout_seconds": self.autoscaler_init_timeout_seconds,
            "autoscaler_max_pending_delete_retries_per_cycle": (
                self.autoscaler_max_pending_delete_retries_per_cycle
            ),
            "autoscaler_max_stuck_start_deletes_per_cycle": (
                self.autoscaler_max_stuck_start_deletes_per_cycle
            ),
            "autoscaler_max_unrouted_sandbox_deletes_per_cycle": (
                self.autoscaler_max_unrouted_sandbox_deletes_per_cycle
            ),
            "autoscaler_max_orphaned_migration_reconciles_per_cycle": (
                self.autoscaler_max_orphaned_migration_reconciles_per_cycle
            ),
            "autoscaler_max_storage_native_detaches_per_cycle": (
                self.autoscaler_max_storage_native_detaches_per_cycle
            ),
            "heartbeat_interval_seconds": self.heartbeat_interval_seconds,
            "telemetry": asdict(self.telemetry),
            "snapshot_store": asdict(self.snapshot_store),
            "policy": policy,
            "sandbox": sandbox,
            "builder": asdict(self.builder),
            **(
                {"dedicated_sandbox": asdict(self.dedicated_sandbox)}
                if self.dedicated_sandbox is not None
                else {}
            ),
            **(
                {"pools": {name: pool.to_dict() for name, pool in self.pools.items()}}
                if self.pools
                else {}
            ),
        }

    def _state_file(self, relative: str) -> Path:
        return Path(self.data_root) / relative


def _decode_pools(raw: object) -> dict[str, WorkerPoolConfig]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ValueError("pools must be a JSON object")
    result: dict[str, WorkerPoolConfig] = {}
    for name, item in raw.items():
        if not isinstance(name, str):
            raise ValueError("pool names must be strings")
        pool = WorkerPoolConfig.from_dict(name, item)
        if pool.provider is not None:
            if pool.provider.kind == "ucloud" and "session_file" in pool.provider.settings:
                raise ValueError(
                    f"pools.{name}.provider ucloud contains unknown fields: session_file"
                )
            validate_provider_configuration(pool.provider)
        result[name] = pool
    return result


def _decode_policy(
    raw: object,
    *,
    heartbeat_ttl_seconds: int,
    builder_scale_down_idle_seconds: int,
    default_node_resources: ResourceQuantity,
) -> ScalePolicy:
    if not isinstance(raw, dict):
        raise ValueError("policy must be a JSON object")
    defaults = ScalePolicy()
    values = {
        "max_io_psi_full_avg10": defaults.max_io_psi_full_avg10,
        "drain_on_park_enabled": defaults.drain_on_park_enabled,
        "drain_on_park_moves_per_cycle": defaults.drain_on_park_moves_per_cycle,
        "drain_on_park_with_pending_enabled": defaults.drain_on_park_with_pending_enabled,
        "max_cpu_check_ms": defaults.max_cpu_check_ms,
        **raw,
    }
    # Configs written for 0.10.0 and earlier may still name the flag.
    if values.pop("parked_wake_consolidation_enabled", False) is not False:
        raise ValueError(
            "policy.parked_wake_consolidation_enabled is not supported: parked-wake "
            "consolidation was removed; delete the key"
        )
    if set(values) & _RUNTIME_POLICY_FIELDS:
        raise ValueError(
            "policy fields do not match schema (unknown: "
            + ", ".join(sorted(set(values) & _RUNTIME_POLICY_FIELDS))
            + ")"
        )
    return validate_dict(
        ScalePolicy,
        {
            **values,
            "heartbeat_ttl_seconds": heartbeat_ttl_seconds,
            "builder_scale_down_idle_seconds": builder_scale_down_idle_seconds,
            "default_node_resources": default_node_resources,
        },
        label="policy",
        require_all=True,
    )
