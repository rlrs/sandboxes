from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import math
from functools import lru_cache
from pathlib import Path
from pathlib import PurePosixPath
import re
import shlex
import subprocess
import sys
import time
from typing import Literal
from urllib.parse import urlsplit

from .deployment import DEFAULT_INIT_VERSION, package_version
from .direct_network import DirectNetworkTcpEgress
from .models import ResourceQuantity
from .environment_config import (DEFAULT_DEVICE_BUDGET_PERCENT, NYDUSD_FEATURES, NYDUSD_INSTALL_PATH,
                                 PINNED_NYDUS_COMMIT)
from .gvisor_distribution import GVISOR_COMMIT, GVISOR_SIDECARS
from .heartbeat_sender import DEFAULT_HEARTBEAT_INTERVAL_SECONDS
from .storage_native_publication import DEFAULT_MAX_CONCURRENT_PUBLICATIONS


DEFAULT_WORK_DIR = "/work/ucloud-sandboxes"
DEFAULT_UCLOUD_NODE_STATE_DIR = "/var/lib/ucloud-sandboxes/node-state"
DEFAULT_NODE_AGENT_HOST = "0.0.0.0"
DEFAULT_NODE_AGENT_PORT = 8090
DEFAULT_SSH_PORT_START = 22000
DEFAULT_SSH_PORT_END = 22999
DEFAULT_PACKAGE_SPEC = "sandboxes"
DEFAULT_DOCKER_QUOTA_IMAGE_GB = 200
DEFAULT_SWAP_GB = 0
DEFAULT_DOCKER_STORAGE_DIR = "/var/lib/ucloud-sandboxes"
DEFAULT_DOCKER_MTU = 0
DEFAULT_DOCKER_MAX_CONCURRENT_DOWNLOADS = 3
SHARED_BUILDX_BUILDER = "ucloud-shared-cache"
# Official multi-platform manifest, resolved and hash-checked on 2026-09-29.
PINNED_BUILDKIT_IMAGE = (
    "moby/buildkit:v0.33.0@sha256:"
    "6c2fa84a6b61ccd72899dde4239f8d5717f05f9a8ca6f3cad185fb1a95a94de3"
)
DEFAULT_MAX_CONCURRENT_IMAGE_PULLS = 8
DEFAULT_REMOTE_PACKAGE_DIR = "/var/cache/ucloud-sandboxes/init-packages"
DEFAULT_REMOTE_PACKAGE_FILENAME = "node-package.tar.gz"
STATIC_RUNTIME_RECEIPT_SCHEMA = 2
DEFAULT_DIRECT_RUNSC = "/usr/local/libexec/ucloud-gvisor/runsc"
DEFAULT_MANAGED_INIT = "/usr/local/libexec/ucloud-sandbox-init"
DEFAULT_NODED = "/usr/local/libexec/ucloud-noded"
# The Python agent's socket behind ucloud-noded, the node's front door.
NODE_AGENT_SOCKET = "/run/ucloud-sandboxes/node-agent/agent.sock"
# Creates /run/ucloud-sandboxes private at boot, before any unit runs.
RUNTIME_TMPFILES = "/etc/tmpfiles.d/ucloud-sandboxes.conf"
DEFAULT_STORAGE_NATIVE_BACKEND = "/usr/local/libexec/ucloud-storage-native-backend"
DEFAULT_STORAGE_NATIVE_BACKEND_SOCKET = (
    "/run/ucloud-sandboxes/storage-native/backend.sock"
)
DEFAULT_STORAGE_NATIVE_SERVICE_SOCKET = (
    "/run/ucloud-sandboxes/storage-native/service.sock"
)
DEFAULT_STORAGE_NATIVE_ROOT = "/var/lib/ucloud-sandboxes/storage-native"
DEFAULT_STORAGE_NATIVE_CACHE_ROOT = "/var/lib/ucloud-sandboxes/storage-native-cache"
DEFAULT_STORAGE_NATIVE_BACKEND_CONFIG = (
    "/etc/ucloud-sandboxes/storage-native-backend.json"
)
DEFAULT_STORAGE_NATIVE_RESIZE_BACKEND_CONFIG = (
    "/etc/ucloud-sandboxes/storage-native-resize-backend.json"
)
DEFAULT_STORAGE_NATIVE_CREDENTIAL_FILE = (
    "/etc/ucloud-sandboxes/storage-native-s3-credentials.json"
)
DEFAULT_STORAGE_NATIVE_CREDENTIAL_PROCESS = (
    "/usr/local/libexec/ucloud-storage-native-s3-credentials"
)
DEFAULT_STORAGE_NATIVE_CACHE_GB = 32
DEFAULT_STORAGE_NATIVE_REPOSITORY = "ucloud-sandbox-snapshots"
# Prewarmed at boot so a create burst up to the per-node create target takes
# pooled devices (phase 4 storage-prepare spec, O3).
DEFAULT_STORAGE_NATIVE_POOL_LOW_WATERMARK = 64
DEFAULT_STORAGE_NATIVE_POOL_HIGH_WATERMARK = 64
DEFAULT_STORAGE_NATIVE_MAX_UBLK_DEVICES = 0
DEFAULT_STORAGE_NATIVE_COMPACT_AFTER_LAYERS = 8
DEFAULT_STORAGE_NATIVE_COMPACT_AFTER_BYTES = 4 * 1024 * 1024 * 1024
PINNED_STORAGE_NATIVE_AGENTENV_COMMIT = "771ea55ca80abbfacc85e716ec91c40e82b3398b"
PINNED_STORAGE_NATIVE_HYBRID_UPPER_SUB_VERSION = 2
PINNED_STORAGE_NATIVE_PATCHES = (
    "agentenv-streaming-dense-export.patch",
    "agentenv-pooled-delete.patch",
    "agentenv-owner-identity.patch",
    "agentenv-owner-transitions.patch",
    "agentenv-premerged-identity.patch",
    "agentenv-device-reuse.patch",
    "agentenv-jemalloc.patch",
    "agentenv-storage-upgrade-compatibility.patch",
    "agentenv-positioned-read-advice.patch",
)
DEFAULT_DIRECT_DISK_HEADROOM_MB = 16 * 1024
DEFAULT_DIRECT_MAX_CONCURRENT_RESTORES = 8


@dataclass(frozen=True)
class VmRuntimeProfile:
    """Provider-specific host constraints consumed by the common VM init."""

    state_dir: str = ""


def vm_runtime_profile(provider_kind: str) -> VmRuntimeProfile:
    """Return the one runtime profile for a provider.

    Keeping this mapping beside the VM runtime defaults prevents bootstrap
    callers from growing their own provider conditionals.
    """

    if provider_kind == "ucloud":
        return VmRuntimeProfile(
            state_dir=DEFAULT_UCLOUD_NODE_STATE_DIR,
        )
    return VmRuntimeProfile()


SANDBOX_RUNTIME_PACKAGES = (
    "nftables",
    "iproute2",
    "iptables",
    "xfsprogs",
    "docker-ce",
    "docker-ce-cli",
    "containerd.io",
)
BUILDER_RUNTIME_PACKAGES = (
    *SANDBOX_RUNTIME_PACKAGES,
    "docker-buildx-plugin",
    # mkfs.erofs (1.9+ for layout 2) for toolkit (publish-environment) and
    # commit components; the gateway installs it from these debs too.
    "erofs-utils",
)
RUNTIME_KERNEL_MODULES = (
    # UCloud project mounts use virtiofs.  The host may have loaded this module
    # before our init script starts without retaining the module on the guest
    # filesystem, which makes the node unable to remount /work after a reboot.
    # Carry it in the same verified closure as the container runtime modules.
    "virtiofs",
    "xfs",
    "overlay",
    "ublk_drv",
    "bridge",
    "br_netfilter",
    "veth",
    "nf_tables",
    "nft_chain_nat",
    "nft_nat",
    "nft_ct",
    "nft_compat",
    "ip_tables",
    "iptable_nat",
    "xt_addrtype",
    "xt_conntrack",
    "xt_MASQUERADE",
    # Immutable environments: EROFS components and RAFS images over NBD
    # (environment_bootstrap, nydusd's block-nbd). Node-local model waits
    # log relay replies to an NFLOG group (local_wait). Hetzner's held kernel
    # package ships these; UCloud's minimal image has lacked such payloads.
    "erofs",
    "nbd",
    "nft_log",
    "nfnetlink_log",
)
DEFAULT_SSH_OPTIONS = (
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=10",
    "-o",
    "StrictHostKeyChecking=accept-new",
)


@dataclass(frozen=True)
class VmInitOptions:
    job_id: str
    heartbeat_url: str
    # "store" is a chunk store node (C2.6): infrastructure, not a fleet node.
    # It shares staging and the bundle's agent runtime, and nothing else.
    role: Literal["sandbox", "builder", "store"] = "sandbox"
    heartbeat_bearer_token_file: str = ""
    heartbeat_bearer_token: str = ""
    node_control_bearer_token_file: str = ""
    node_control_bearer_token: str = ""
    service_user: str = "ucloud"
    init_authorized_keys: tuple[str, ...] = ()
    node_id: str = ""
    work_dir: str = DEFAULT_WORK_DIR
    state_dir: str = ""
    package_spec: str = DEFAULT_PACKAGE_SPEC
    package_sha256: str = ""
    node_agent_host: str = DEFAULT_NODE_AGENT_HOST
    node_agent_port: int = DEFAULT_NODE_AGENT_PORT
    deployment_id: str = ""
    telemetry_otlp_endpoint: str = ""
    telemetry_cloud_provider: str = ""
    telemetry_cloud_machine_type: str = ""
    telemetry_trace_sample_ratio: float = 0.1
    telemetry_export_interval_ms: int = 5_000
    telemetry_export_timeout_ms: int = 3_000
    telemetry_max_queue_size: int = 4_096
    telemetry_max_export_batch_size: int = 512
    ssh_port_start: int = DEFAULT_SSH_PORT_START
    ssh_port_end: int = DEFAULT_SSH_PORT_END
    total_resources: ResourceQuantity = ResourceQuantity()
    docker_quota_image_gb: int = DEFAULT_DOCKER_QUOTA_IMAGE_GB
    swap_gb: int = DEFAULT_SWAP_GB
    max_concurrent_image_pulls: int = DEFAULT_MAX_CONCURRENT_IMAGE_PULLS
    docker_insecure_registries: tuple[str, ...] = ()
    # C2.15 pull-through mirrors as UPSTREAM=HOST:PORT, served over plain HTTP.
    registry_mirrors: tuple[str, ...] = ()
    host_aliases: tuple[str, ...] = ()
    buildx_cache_ref: str = ""
    buildx_cache_registry_url: str = ""
    build_execution_timeout_seconds: float = 1800.0
    max_finishing_image_builds: int = 0
    direct_runsc_commit: str = ""
    direct_network: str = "none"
    direct_network_allow_tcp: tuple[str, ...] = ()
    network_relays: dict[str, str] | None = None
    storage_native_registry_url: str = ""
    storage_native_repository: str = DEFAULT_STORAGE_NATIVE_REPOSITORY
    storage_native_snapshot_backend: Literal["registry", "s3"] = "registry"
    storage_native_s3_endpoint: str = ""
    storage_native_s3_bucket: str = ""
    storage_native_s3_region: str = ""
    storage_native_s3_prefix: str = ""
    storage_native_s3_access_key_id: str = ""
    storage_native_s3_secret_access_key: str = ""
    storage_native_s3_security_token: str = ""
    storage_native_cache_gb: int = DEFAULT_STORAGE_NATIVE_CACHE_GB
    storage_native_pool_low_watermark: int = DEFAULT_STORAGE_NATIVE_POOL_LOW_WATERMARK
    storage_native_pool_high_watermark: int = DEFAULT_STORAGE_NATIVE_POOL_HIGH_WATERMARK
    storage_native_max_ublk_devices: int = DEFAULT_STORAGE_NATIVE_MAX_UBLK_DEVICES
    storage_native_max_concurrent_publications: int = (
        DEFAULT_MAX_CONCURRENT_PUBLICATIONS
    )
    # 0 follows direct_max_concurrent_startups (the per-node create target).
    storage_native_max_concurrent_prepares: int = 0
    direct_disk_headroom_mb: int = DEFAULT_DIRECT_DISK_HEADROOM_MB
    direct_max_concurrent_restores: int = DEFAULT_DIRECT_MAX_CONCURRENT_RESTORES
    direct_max_concurrent_startups: int = 8
    direct_idle_park_seconds: float = 0.0
    direct_ram_memory_backing: bool = False
    direct_pause_tier_zswap: bool = False
    direct_node_rust_admission: bool = False
    direct_node_standalone_rust: bool = False
    direct_workspace_initial_grant_mb: int = 0
    environment_registry_url: str = ""
    environment_repository: str = ""
    environment_trusted_keys_json: str = ""
    environment_signing_key_pem: str = ""
    environment_cache_bytes: int = 1024 ** 3
    environment_attach_concurrency: int = 1
    environment_device_budget_percent: int = DEFAULT_DEVICE_BUDGET_PERCENT
    # immutable_environments.chunk_store: workers read RAFS images through
    # presigned URLs from ucloud-chunk-index, with its read token only.
    environment_chunk_index_url: str = ""
    environment_chunk_index_token: str = ""
    environment_chunk_concurrent_misses: int = 32
    # chunk_store.store_node: workers read only from the store node.
    environment_chunk_store_url: str = ""
    # chunk_store.nydusd: nydusd serves RAFS images from the store node (C2.1).
    environment_chunk_nydusd: str = ""
    environment_chunk_nydusd_sha256: str = ""
    # The store role and builders: the chunk_store block (JSON), the index
    # tokens (the store role both, a builder the write token) and the S3 key
    # (chunk_store_node.store_init_script, environment_bootstrap.settings).
    chunk_store_config_json: str = ""
    chunk_store_read_token: str = ""
    chunk_store_write_token: str = ""
    chunk_store_s3_access_key_id: str = ""
    chunk_store_s3_secret_access_key: str = ""
    heartbeat_interval_seconds: int = DEFAULT_HEARTBEAT_INTERVAL_SECONDS
    labels: dict[str, str] | None = None

    def storage_native_prepare_concurrency(self) -> int:
        return (
            self.storage_native_max_concurrent_prepares
            or self.direct_max_concurrent_startups
        )

    def normalized_node_id(self) -> str:
        return self.node_id or f"ucloud-vm-{self.job_id}"

    def advertised_node_url(self) -> str:
        return f"http://{self.normalized_node_id()}:{self.node_agent_port}"

    def capabilities(self) -> tuple[str, ...]:
        if self.role == "builder":
            return ("image-cache", "image-build", "snapshot")
        return ("sandbox", "image-cache")


@dataclass(frozen=True)
class VmInitRunResult:
    command: tuple[str, ...]
    returncode: int
    phase_durations_ms: tuple[tuple[str, int], ...] = ()
    total_duration_ms: int | None = None


@dataclass(frozen=True)
class VmInitPackageStageResult:
    local_path: Path
    remote_path: str
    command: tuple[str, ...]
    returncode: int
    package_sha256: str = ""
    reused: bool = False


def _buildkit_config(options: VmInitOptions) -> str:
    # GC cannot remove active build references: these are cache targets, not a
    # hard quota. Leave room for Docker's OCI images and EROFS conversion views.
    disk_bytes = (
        options.docker_quota_image_gb * 1024 ** 3
        if options.docker_quota_image_gb else options.total_resources.disk_mb * 1024 ** 2
    )
    cache_bytes = min(20 * 1024 ** 3, disk_bytes // 4)
    reserved_bytes = min(1024 ** 3, cache_bytes // 4)
    free_bytes = min(10 * 1024 ** 3, disk_bytes // 4)
    config = (
        '[worker.oci]\n'
        '  gc = true\n'
        '  max-parallelism = 4\n'
        f'  reservedSpace = {reserved_bytes}\n'
        f'  maxUsedSpace = {cache_bytes}\n'
        f'  minFreeSpace = {free_bytes}\n'
        '\n[system]\n'
        '  maxRegistryConcurrency = 4\n'
    )
    cache_url = urlsplit(options.buildx_cache_registry_url)
    mirrors = _registry_mirrors(options)
    plain_http = {authority for authorities in mirrors.values() for authority in authorities}
    if cache_url.scheme == "http":
        plain_http.add(cache_url.netloc)
    # BuildKit tries each mirror, then the upstream itself, so a mirror outage
    # degrades to direct pulls; content stays digest-verified either way.
    for registry, authorities in sorted(mirrors.items()):
        config += f'\n[registry.{json.dumps(registry)}]\n  mirrors = {json.dumps(authorities)}\n'
    for registry in sorted(set(options.docker_insecure_registries) | plain_http):
        # BuildKit uses exact registry authorities, unlike Docker's optional
        # CIDR matching. Refuse to silently drop an existing network policy.
        if "/" in registry:
            raise ValueError("BuildKit cache requires explicit insecure registry hosts, not CIDRs or URLs")
        # Only the plain-HTTP cache endpoint and mirrors bypass TLS. Other
        # explicitly insecure registries retain their TLS transport.
        transport = "http" if registry in plain_http else "insecure"
        config += f'\n[registry.{json.dumps(registry)}]\n  {transport} = true\n'
    return config


def _registry_mirrors(options: VmInitOptions) -> dict[str, list[str]]:
    mirrors: dict[str, list[str]] = {}
    for entry in options.registry_mirrors:
        registry, _, authority = entry.partition("=")
        if not registry or not authority or any(c.isspace() or c in "/=" for c in registry + authority):
            raise ValueError("registry mirror must use UPSTREAM=HOST:PORT.")
        mirrors.setdefault(registry, []).append(authority)
    return mirrors


def _buildkit_setup_script(options: VmInitOptions, service_user: str) -> str:
    if options.role != "builder" or not options.buildx_cache_ref:
        return ""
    config = _buildkit_config(options)
    aliases = "\n".join(f"{address}\t{host}\t# ucloud-sandboxes host-alias {host}" for host, address in
                        (alias.split("=", 1) for alias in options.host_aliases))
    alias_setup = ""
    if aliases:
        # Docker host networking copies the host's /etc/hosts on each start.
        # Verify the aliases installed above; do not rely on container-local
        # edits that Docker would discard when restarting this builder.
        alias_setup = f'''  ucloud_buildx_docker exec -i buildx_buildkit_{SHARED_BUILDX_BUILDER}0 sh -eu -c '
    while IFS= read -r entry; do
      grep -Fqx -- "$entry" /etc/hosts
    done
  ' <<'BUILDKIT_HOSTS'
{aliases}
BUILDKIT_HOSTS
'''
    # Keep this outside the static-runtime receipt branch: snapshot reuse must
    # still create/check the per-user builder used by this node's agent.
    return f'''# BEGIN shared BuildKit setup
UCLOUD_BUILDX_USER="{service_user}"
UCLOUD_BUILDX_HOME="$(getent passwd "$UCLOUD_BUILDX_USER" | cut -d: -f6)"
if [ -z "$UCLOUD_BUILDX_HOME" ]; then
  echo "Could not determine BuildKit service home" >&2
  exit 1
fi
UCLOUD_BUILDX_GROUP="$(id -gn "$UCLOUD_BUILDX_USER")"
$SUDO install -d -m 0700 -o "$UCLOUD_BUILDX_USER" -g "$UCLOUD_BUILDX_GROUP" "$UCLOUD_BUILDX_HOME/.docker"
UCLOUD_BUILDKIT_CONFIG_DIR=/etc/ucloud-sandboxes/buildkit
$SUDO install -d -m 0755 "$UCLOUD_BUILDKIT_CONFIG_DIR"
ucloud_buildx_docker() {{
  $SUDO runuser -u "$UCLOUD_BUILDX_USER" -- env \\
    HOME="$UCLOUD_BUILDX_HOME" DOCKER_CONFIG="$UCLOUD_BUILDX_HOME/.docker" docker "$@"
}}
(
  set -e
  desired_config="$(mktemp)"
  desired_receipt="$(mktemp)"
  trap 'rm -f "$desired_config" "$desired_receipt"' EXIT
  cat > "$desired_config" <<'BUILDKIT_CONFIG'
{config.rstrip()}
BUILDKIT_CONFIG
  printf '%s\\n' {shlex.quote(PINNED_BUILDKIT_IMAGE)} network=host \\
    "$UCLOUD_BUILDX_USER" "$UCLOUD_BUILDX_HOME" "$(sha256sum "$desired_config" | cut -d' ' -f1)" \\
    {shlex.quote(aliases)} > "$desired_receipt"
  config_file="$UCLOUD_BUILDKIT_CONFIG_DIR/buildkitd.toml"
  receipt_file="$UCLOUD_BUILDKIT_CONFIG_DIR/receipt"
  # inspect has no --format option, including in Buildx 0.37.1. Establish
  # absence with the supported ls formatter; an inspect/runtime failure must
  # abort instead of attempting to recreate an existing (possibly busy) node.
  builders="$(ucloud_buildx_docker buildx ls --format '{{{{.Name}}}}')"
  if grep -Fqx -- {SHARED_BUILDX_BUILDER} <<< "$builders"; then
    inspection="$(ucloud_buildx_docker buildx inspect {SHARED_BUILDX_BUILDER})"
    driver="$(printf '%s\\n' "$inspection" | awk '$1 == "Driver:" {{ print $2; exit }}')"
    if [ "$driver" != docker-container ] \\
      || ! cmp -s "$desired_config" "$config_file" \\
      || ! cmp -s "$desired_receipt" "$receipt_file"; then
      echo "Shared BuildKit configuration changed; replace this builder node instead of disrupting active builds" >&2
      exit 1
    fi
  else
    $SUDO install -m 0644 "$desired_config" "$config_file"
    ucloud_buildx_docker buildx create --name {SHARED_BUILDX_BUILDER} \\
      --driver docker-container --driver-opt {shlex.quote('image=' + PINNED_BUILDKIT_IMAGE)} \\
      --driver-opt network=host --buildkitd-config "$config_file"
    # Record successful creation before bootstrap so a transient image-pull
    # failure can retry initialization without recreating or losing the cache.
    $SUDO install -m 0644 "$desired_receipt" "$receipt_file"
  fi
  ucloud_buildx_docker buildx inspect {SHARED_BUILDX_BUILDER} --bootstrap
  test "$(ucloud_buildx_docker inspect buildx_buildkit_{SHARED_BUILDX_BUILDER}0 --format '{{{{.Config.Image}}}}')" = {shlex.quote(PINNED_BUILDKIT_IMAGE)}
  test "$(ucloud_buildx_docker inspect buildx_buildkit_{SHARED_BUILDX_BUILDER}0 --format '{{{{.HostConfig.NetworkMode}}}}')" = host
{alias_setup.rstrip()}
)
log_init_phase "buildkit-cache"
# END shared BuildKit setup
'''


@dataclass(frozen=True)
class _VmInitRenderContext:
    options: VmInitOptions
    work_dir: str
    agent_bin: str
    storage_agent_bin: str
    docker_data_root: str
    docker_quota_image: str
    docker_quota_root: str
    swap_file: str
    state_dir: str
    package_cache_dir: str
    static_runtime_receipt: str
    cached_agent_runtime_dir: str
    direct_runsc: str
    storage_native_backend: str
    storage_native_backend_socket: str
    storage_native_service_socket: str
    storage_native_root: str
    storage_native_cache_root: str
    storage_native_backend_config: str
    storage_native_resize_backend_config: str
    env_file: str
    node_service: str
    storage_backend_service: str
    storage_service: str
    authorized_keys_shell: str
    runtime_role: str
    runtime_packages_python: str
    runtime_kernel_modules_python: str
    runtime_kernel_modules_shell: str
    storage_publication_args: str
    telemetry_args: str
    writable_disk_mb: int
    direct_agent_command: str
    node_service_user: str
    node_service_group: str
    node_service_supplementary_groups: str
    node_service_exec_start_pre: str
    node_service_wants: str
    node_service_after: str
    node_service_requires: str
    noded_setup: str
    noded_start: str
    environment_setup: str
    environment_start: str
    chunk_store_environment: str
    buildkit_setup: str
    buildkit_service_environment: str
    memory_filesystem_prestart: str
    storage_runtime_root: str
    docker_registry_mirrors: list[str]
    docker_insecure_registries: list[str]
    nydusd_pin_check: str


def _build_vm_init_render_context(options: VmInitOptions) -> _VmInitRenderContext:
    work_dir = _clean_posix_path(options.work_dir)
    agent_bin = str(PurePosixPath(work_dir) / "bin" / "sandboxes")
    storage_agent_bin = str(
        PurePosixPath(work_dir) / "bin" / "sandboxes-storage"
    )
    docker_storage_dir = _clean_posix_path(DEFAULT_DOCKER_STORAGE_DIR)
    docker_data_root = str(PurePosixPath(docker_storage_dir) / "docker")
    docker_quota_image = str(PurePosixPath(docker_storage_dir) / "docker-xfs.img")
    docker_quota_root = str(PurePosixPath(docker_storage_dir) / "docker-xfs")
    swap_file = str(PurePosixPath(docker_storage_dir) / "swapfile")
    state_dir = _clean_posix_path(
        options.state_dir or str(PurePosixPath(work_dir) / "state")
    )
    package_cache_dir = str(PurePosixPath(options.package_spec).parent)
    static_runtime_receipt = static_runtime_receipt_for_remote_package(
        options.package_spec,
        role=options.role,
    )
    cached_agent_runtime_dir = str(PurePosixPath(package_cache_dir) / "agent-runtime")
    direct_runsc = DEFAULT_DIRECT_RUNSC
    storage_native_backend = DEFAULT_STORAGE_NATIVE_BACKEND
    storage_native_backend_socket = DEFAULT_STORAGE_NATIVE_BACKEND_SOCKET
    storage_native_service_socket = DEFAULT_STORAGE_NATIVE_SERVICE_SOCKET
    storage_native_root = DEFAULT_STORAGE_NATIVE_ROOT
    storage_native_cache_root = DEFAULT_STORAGE_NATIVE_CACHE_ROOT
    storage_native_backend_config = DEFAULT_STORAGE_NATIVE_BACKEND_CONFIG
    storage_native_resize_backend_config = DEFAULT_STORAGE_NATIVE_RESIZE_BACKEND_CONFIG
    env_file = "/etc/ucloud-sandboxes/node.env"
    node_service = "/etc/systemd/system/ucloud-sandbox-node.service"
    noded_service = "/etc/systemd/system/ucloud-sandbox-noded.service"
    storage_backend_service = (
        "/etc/systemd/system/ucloud-storage-native-backend.service"
    )
    storage_service = "/etc/systemd/system/ucloud-storage-native.service"
    authorized_keys_shell = "\n".join(
        f"  {shlex.quote(key)}" for key in options.init_authorized_keys
    )
    runtime_role = options.role
    runtime_packages = (
        BUILDER_RUNTIME_PACKAGES
        if options.role == "builder"
        else SANDBOX_RUNTIME_PACKAGES
    )
    runtime_packages_python = repr(list(runtime_packages))
    runtime_kernel_modules_python = repr(list(RUNTIME_KERNEL_MODULES))
    runtime_kernel_modules_shell = " ".join(
        shlex.quote(module) for module in RUNTIME_KERNEL_MODULES
    )
    heartbeat_flags = (
        " --heartbeat-url ${UCLOUD_HEARTBEAT_URL}"
        " --heartbeat-bearer-token-file ${UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE}"
        f" --heartbeat-interval-seconds {options.heartbeat_interval_seconds}"
    ) + "".join(
        f" --heartbeat-label {shlex.quote(key + '=' + value)}"
        for key, value in sorted((options.labels or {}).items())
    )
    builder_flags = ""
    if options.role == "builder":
        builder_flags += " --buildx-direct-push"
        builder_flags += f" --build-execution-timeout-seconds {options.build_execution_timeout_seconds:g}"
        builder_flags += f" --max-finishing-image-builds {options.max_finishing_image_builds}"
    if options.role == "builder" and options.buildx_cache_ref:
        builder_flags += f" --buildx-cache-ref {shlex.quote(options.buildx_cache_ref)}"
        builder_flags += f" --buildx-builder {SHARED_BUILDX_BUILDER}"
        if options.buildx_cache_registry_url:
            builder_flags += f" --buildx-cache-registry-url {shlex.quote(options.buildx_cache_registry_url)}"
    deployment_flag = " --deployment-id ${UCLOUD_DEPLOYMENT_ID}"
    node_control_auth_flag = (
        " --node-control-bearer-token-file ${UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE}"
    )
    version_flags = (
        " --agent-version ${UCLOUD_AGENT_VERSION} --init-version ${UCLOUD_INIT_VERSION}"
    )
    storage_publication_args = (
        " --snapshot-backend ${UCLOUD_STORAGE_NATIVE_SNAPSHOT_BACKEND}"
        " --snapshot-registry-url ${UCLOUD_STORAGE_NATIVE_REGISTRY_URL}"
        " --snapshot-repository ${UCLOUD_STORAGE_NATIVE_REPOSITORY}"
    )
    telemetry_args = (
        ' --telemetry-otlp-endpoint "${UCLOUD_TELEMETRY_OTLP_ENDPOINT}"'
        ' --telemetry-cloud-provider "${UCLOUD_TELEMETRY_CLOUD_PROVIDER}"'
        ' --telemetry-cloud-machine-type "${UCLOUD_TELEMETRY_CLOUD_MACHINE_TYPE}"'
        " --telemetry-trace-sample-ratio ${UCLOUD_TELEMETRY_TRACE_SAMPLE_RATIO}"
        " --telemetry-export-interval-ms ${UCLOUD_TELEMETRY_EXPORT_INTERVAL_MS}"
        " --telemetry-export-timeout-ms ${UCLOUD_TELEMETRY_EXPORT_TIMEOUT_MS}"
        " --telemetry-max-queue-size ${UCLOUD_TELEMETRY_MAX_QUEUE_SIZE}"
        " --telemetry-max-export-batch-size "
        "${UCLOUD_TELEMETRY_MAX_EXPORT_BATCH_SIZE}"
    )
    if options.storage_native_snapshot_backend == "s3":
        storage_publication_args += (
            " --snapshot-s3-endpoint ${UCLOUD_STORAGE_NATIVE_S3_ENDPOINT}"
            " --snapshot-s3-bucket ${UCLOUD_STORAGE_NATIVE_S3_BUCKET}"
            " --snapshot-s3-region ${UCLOUD_STORAGE_NATIVE_S3_REGION}"
            " --snapshot-s3-prefix ${UCLOUD_STORAGE_NATIVE_S3_PREFIX}"
            " --snapshot-s3-credential-process "
            "${UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS}"
        )
    if options.role == "sandbox":
        writable_disk_mb = (
            int(options.total_resources.disk_mb)
            - options.docker_quota_image_gb * 1024
            - options.swap_gb * 1024
            - options.storage_native_cache_gb * 1024
            - options.direct_disk_headroom_mb
        )
        if writable_disk_mb < 1:
            raise ValueError(
                "direct runtime has no guaranteed writable disk after Docker, "
                "swap, storage cache, and safety headroom"
            )
        direct_network_allow_flags = "".join(
            " --direct-network-allow-tcp " + shlex.quote(endpoint)
            for endpoint in options.direct_network_allow_tcp
        )
        if options.network_relays:
            direct_network_allow_flags += " --network-relays-json " + shlex.quote(
                json.dumps(
                    options.network_relays, sort_keys=True, separators=(",", ":")
                )
            )
        split_memory_flags = (
            " --memory-backing-hard-capacity-bytes ${UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES}"
            " --checkpoint-registry-url ${UCLOUD_STORAGE_NATIVE_REGISTRY_URL}"
            " --checkpoint-registry-repository ${UCLOUD_STORAGE_NATIVE_REPOSITORY}"
        )
        if options.direct_ram_memory_backing:
            split_memory_flags += " --application-memory-root ${UCLOUD_APPLICATION_MEMORY_ROOT}"
        if options.direct_workspace_initial_grant_mb:
            split_memory_flags += (
                f" --workspace-initial-grant-mb {options.direct_workspace_initial_grant_mb}"
            )
        direct_agent_command = (
            f"{agent_bin} serve-direct-node-agent"
            " --job-id ${UCLOUD_JOB_ID}"
            " --node-id ${UCLOUD_NODE_ID}"
            " --node-url ${UCLOUD_NODE_URL}"
            + f" --unix-socket {NODE_AGENT_SOCKET}"
            + (" --rust-admission" if options.direct_node_rust_admission else "")
            + f"{deployment_flag}{version_flags}"
            " --state-root ${UCLOUD_STATE_DIR}/direct-runtime"
            " --image-cache-root ${UCLOUD_DIRECT_IMAGE_CACHE_ROOT}"
            " --image-file ${UCLOUD_STATE_DIR}/images.sqlite"
            " --volume-mount-root ${UCLOUD_STORAGE_NATIVE_MOUNT_ROOT}"
            " --runsc ${UCLOUD_DIRECT_RUNSC}"
            " --runsc-commit ${UCLOUD_DIRECT_RUNSC_COMMIT}"
            " --network ${UCLOUD_DIRECT_NETWORK}"
            f"{direct_network_allow_flags}{split_memory_flags}"
            " --init-binary ${UCLOUD_DIRECT_INIT_BINARY}"
            " --managed-init-binary ${UCLOUD_MANAGED_INIT}"
            " --storage-native-socket ${UCLOUD_STORAGE_NATIVE_SERVICE_SOCKET}"
            " --max-concurrent-restores ${UCLOUD_DIRECT_MAX_CONCURRENT_RESTORES}"
            " --max-concurrent-startups ${UCLOUD_DIRECT_MAX_CONCURRENT_STARTUPS}"
            " --max-concurrent-image-pulls ${UCLOUD_MAX_CONCURRENT_IMAGE_PULLS}"
            " --idle-park-seconds ${UCLOUD_DIRECT_IDLE_PARK_SECONDS}"
            " --total-vcpu ${UCLOUD_TOTAL_VCPU}"
            " --total-memory-mb ${UCLOUD_TOTAL_MEMORY_MB}"
            " --total-disk-mb ${UCLOUD_DIRECT_WRITABLE_DISK_MB}"
            f"{node_control_auth_flag}{heartbeat_flags}"
            f"{telemetry_args}"
        )
        node_service_user = "root"
        node_service_group = "root"
        node_service_supplementary_groups = ""
        node_service_exec_start_pre = ""
        node_service_wants = (
            "network-online.target docker.service ucloud-storage-native.service"
        )
        node_service_after = (
            "network-online.target docker.service ucloud-storage-native.service"
        )
        node_service_requires = "docker.service ucloud-storage-native.service"
    else:
        writable_disk_mb = int(options.total_resources.disk_mb)
        direct_agent_command = (
            f"{agent_bin} serve-builder-agent"
            " --job-id ${UCLOUD_JOB_ID}"
            " --node-id ${UCLOUD_NODE_ID}"
            " --node-url ${UCLOUD_NODE_URL}"
            " --host ${UCLOUD_NODE_AGENT_HOST}"
            " --port ${UCLOUD_NODE_AGENT_PORT}"
            f"{deployment_flag}{version_flags}"
            " --state-file ${UCLOUD_STATE_DIR}/builder-node.json"
            " --image-file ${UCLOUD_STATE_DIR}/images.sqlite"
            " --total-vcpu ${UCLOUD_TOTAL_VCPU}"
            " --total-memory-mb ${UCLOUD_TOTAL_MEMORY_MB}"
            " --total-disk-mb ${UCLOUD_TOTAL_DISK_MB}"
            " --max-concurrent-image-pulls ${UCLOUD_MAX_CONCURRENT_IMAGE_PULLS}"
            f"{builder_flags}{node_control_auth_flag}{heartbeat_flags}"
            f"{telemetry_args}"
        )
        node_service_user = "$UCLOUD_SERVICE_USER"
        node_service_group = "$UCLOUD_SERVICE_GROUP"
        node_service_supplementary_groups = "SupplementaryGroups=docker"
        node_service_exec_start_pre = ""
        node_service_wants = "network-online.target docker.service"
        node_service_after = "network-online.target docker.service"
        node_service_requires = "docker.service"

    if options.role == "sandbox" and options.direct_node_standalone_rust:
        from .environment_bootstrap import SOCKET as ENV_SOCKET, TRUST_FILE as ENV_TRUST_FILE
        from .standalone_noded_config import DEFAULT_STANDALONE_NODED_CONFIG_PATH

        host = options.node_agent_host
        listen = f"[{host}]:{options.node_agent_port}" if ":" in host else f"{host}:{options.node_agent_port}"
        env_backend_socket = ENV_SOCKET if options.environment_registry_url else ""
        env_trusted_keys = ENV_TRUST_FILE if options.environment_registry_url else ""
        standalone_cfg_cmd = (
            "env PYTHONPATH=\"$UCLOUD_AGENT_RUNTIME_DIR/site-packages\" /usr/bin/python3 -m sandboxes.standalone_noded_config"
            f" --output {shlex.quote(DEFAULT_STANDALONE_NODED_CONFIG_PATH)}"
            " --job-id \"${UCLOUD_JOB_ID}\""
            " --node-id \"${UCLOUD_NODE_ID}\""
            " --node-url \"${UCLOUD_NODE_URL}\""
            " --deployment-id \"${UCLOUD_DEPLOYMENT_ID}\""
            " --agent-version \"${UCLOUD_AGENT_VERSION}\""
            " --init-version \"${UCLOUD_INIT_VERSION}\""
            " --state-root \"${UCLOUD_STATE_DIR}/direct-runtime\""
            " --image-cache-root \"${UCLOUD_DIRECT_IMAGE_CACHE_ROOT}\""
            " --volume-mount-root \"${UCLOUD_STORAGE_NATIVE_MOUNT_ROOT}\""
            " --storage-native-socket \"${UCLOUD_STORAGE_NATIVE_SERVICE_SOCKET}\""
            " --runsc \"${UCLOUD_DIRECT_RUNSC}\""
            " --runsc-commit \"${UCLOUD_DIRECT_RUNSC_COMMIT}\""
            " --init-binary \"${UCLOUD_DIRECT_INIT_BINARY}\""
            " --managed-init-binary \"${UCLOUD_MANAGED_INIT}\""
            " --network \"${UCLOUD_DIRECT_NETWORK}\""
            " --total-vcpu \"${UCLOUD_TOTAL_VCPU}\""
            " --total-memory-mb \"${UCLOUD_TOTAL_MEMORY_MB}\""
            " --total-disk-mb \"${UCLOUD_DIRECT_WRITABLE_DISK_MB}\""
            " --memory-backing-hard-capacity-bytes \"${UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES}\""
            + (" --application-memory-root \"${UCLOUD_APPLICATION_MEMORY_ROOT}\"" if options.direct_ram_memory_backing else "")
            + (f" --workspace-initial-grant-mb {options.direct_workspace_initial_grant_mb}" if options.direct_workspace_initial_grant_mb else "")
            + " --max-concurrent-startups \"${UCLOUD_DIRECT_MAX_CONCURRENT_STARTUPS}\""
            " --max-concurrent-restores \"${UCLOUD_DIRECT_MAX_CONCURRENT_RESTORES}\""
            " --max-concurrent-image-pulls \"${UCLOUD_MAX_CONCURRENT_IMAGE_PULLS}\""
            " --idle-park-seconds \"${UCLOUD_DIRECT_IDLE_PARK_SECONDS}\""
            + direct_network_allow_flags
            + (
                f" --environment-registry-url {shlex.quote(options.environment_registry_url)}"
                f" --environment-registry-repository {shlex.quote(options.environment_repository)}"
                f" --environment-backend-socket {shlex.quote(env_backend_socket)}"
                f" --trusted-keys-file {shlex.quote(env_trusted_keys)}"
                if options.environment_registry_url
                else ""
            )
            + (" --environment-rafs" if options.environment_chunk_store_url else "")
            + " --checkpoint-registry-url \"${UCLOUD_STORAGE_NATIVE_REGISTRY_URL}\""
            " --checkpoint-registry-repository \"${UCLOUD_STORAGE_NATIVE_REPOSITORY}\""
            f"{heartbeat_flags}"
        )
        noded_requires = "ucloud-storage-native.service"
        noded_after = "network-online.target ucloud-storage-native.service"
        if options.environment_registry_url:
            noded_requires += " ucloud-environment-io.service"
            noded_after += " ucloud-environment-io.service"
        noded_setup = f"""echo "Writing standalone Rust ucloud-noded configuration and systemd service"
$SUDO {standalone_cfg_cmd}
$SUDO tee {shlex.quote(noded_service)} >/dev/null <<'NODED_SERVICE'
[Unit]
Description=UCloud sandbox node daemon (standalone Rust ucloud-noded)
Wants=network-online.target {noded_requires}
After={noded_after}
Requires={noded_requires}

[Service]
Type=simple
User=root
Group=root
ExecStart={DEFAULT_NODED} --listen {listen} --standalone-config {DEFAULT_STANDALONE_NODED_CONFIG_PATH} --node-control-token-file {shlex.quote(options.node_control_bearer_token_file)}
LimitNOFILE=65536
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
NODED_SERVICE
if [ -e {shlex.quote(node_service)} ]; then
  $SUDO systemctl disable --now ucloud-sandbox-node.service || true
  $SUDO rm -f {shlex.quote(node_service)}
fi
"""
        noded_start = (
            "$SUDO systemctl reset-failed ucloud-sandbox-noded.service || true\n"
            "$SUDO systemctl enable ucloud-sandbox-noded.service\n"
            "$SUDO systemctl restart ucloud-sandbox-noded.service\n"
        )
    elif options.role == "sandbox":
        node_service_wants += " ucloud-sandbox-noded.service"
        node_service_after += " ucloud-sandbox-noded.service"
        host = options.node_agent_host
        listen = f"[{host}]:{options.node_agent_port}" if ":" in host else f"{host}:{options.node_agent_port}"
        # The daemon reads the same token to call the agent's internal endpoints
        # (the create handoff, escalations, growth events and the configuration).
        rust_flags = " --node-control-token-file " + shlex.quote(options.node_control_bearer_token_file)
        if options.direct_node_rust_admission:
            # The agent's way in: <state_root>/noded/noded.sock (noded_client.py).
            internal_socket = PurePosixPath(state_dir) / "direct-runtime" / "noded" / "noded.sock"
            rust_flags += " --rust-admission --internal-unix " + shlex.quote(str(internal_socket))
        noded_setup = f"""echo "Writing node front door systemd service"
$SUDO tee {shlex.quote(noded_service)} >/dev/null <<'NODED_SERVICE'
[Unit]
Description=UCloud sandbox node front door (ucloud-noded)
Wants=network-online.target
After=network-online.target
Before=ucloud-sandbox-node.service

[Service]
Type=simple
User=root
Group=root
ExecStart={DEFAULT_NODED} --listen {listen} --upstream-unix {NODE_AGENT_SOCKET}{rust_flags}
LimitNOFILE=65536
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
NODED_SERVICE
"""
        noded_start = ("$SUDO systemctl enable ucloud-sandbox-noded.service\n"
                       "$SUDO systemctl restart ucloud-sandbox-noded.service\n")
    else:
        noded_setup = f"""if [ -e {shlex.quote(noded_service)} ]; then
  $SUDO systemctl disable --now ucloud-sandbox-noded.service || true
  $SUDO rm -f {shlex.quote(noded_service)}
fi
"""
        noded_start = ""

    from .environment_bootstrap import settings as environment_bootstrap_settings
    environment_flags, environment_setup, environment_start = environment_bootstrap_settings(options)
    direct_agent_command += environment_flags
    chunk_store_environment = ""
    if environment_flags and options.role == "builder":
        # Conversion reads the root-only signing key, write token and S3 key,
        # and keeps image ownership and xattrs.
        node_service_user = "root"
        node_service_group = "root"
        from .chunk_store_node import STORE_ENV
        chunk_store_environment = f"EnvironmentFile={STORE_ENV}"  # The chunk store's S3 key, root-only.
    if environment_flags and options.role == "sandbox":
        node_service_after += " ucloud-environment-io.service"
        node_service_requires += " ucloud-environment-io.service"
    if not environment_flags and options.role == "sandbox":
        environment_setup = '''if [ -e "$UCLOUD_STATE_DIR/environment-adapter" ]; then
  echo 'immutable adapter rollback requires a fresh worker' >&2; exit 1
fi
'''
    buildkit_setup = _buildkit_setup_script(options, node_service_user)
    buildkit_service_environment = (
        'Environment="HOME=$UCLOUD_BUILDX_HOME" "DOCKER_CONFIG=$UCLOUD_BUILDX_HOME/.docker"'
        if buildkit_setup else ""
    )
    memory_filesystem_prestart = (
        "ExecStartPre=/usr/bin/env PYTHONPATH=$UCLOUD_AGENT_RUNTIME_DIR/site-packages /usr/bin/python3"
        " -m sandboxes.memory_filesystem --mount-root $UCLOUD_STORAGE_NATIVE_MOUNT_ROOT"
        " --hard-capacity-bytes $UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES\n"
    )
    if options.direct_ram_memory_backing:
        memory_filesystem_prestart = memory_filesystem_prestart.rstrip("\n") + (
            " --ram-root $UCLOUD_APPLICATION_MEMORY_ROOT"
            " --ram-capacity-bytes $UCLOUD_APPLICATION_MEMORY_CAPACITY_BYTES --ram-swappable\n"
        )
    storage_runtime_root = "${UCLOUD_STORAGE_NATIVE_MOUNT_ROOT}/.runtime"
    mirrors = _registry_mirrors(options)
    # Docker's daemon (and its embedded builder) mirrors only Docker Hub and
    # falls back to it; the mirrors are plain HTTP, hence insecure-registries.
    docker_registry_mirrors = ["http://" + authority for authority in mirrors.get("docker.io", [])]
    docker_insecure_registries = list(dict.fromkeys(
        (*options.docker_insecure_registries, *(a for authorities in mirrors.values() for a in authorities))))
    # chunk_store.nydusd naming the bundle's install path pins the bundle's binary.
    nydusd_pin_check = ""
    if options.environment_chunk_nydusd == NYDUSD_INSTALL_PATH:
        nydusd_pin_check = (
            '    [ "${UCLOUD_BUNDLED_NYDUSD_SHA256:-}" = ' + options.environment_chunk_nydusd_sha256 + ' ] || '
            '{ echo "chunk_store.nydusd pins a nydusd this bundle does not carry" >&2; exit 1; }\n')
    return _VmInitRenderContext(
        options=options,
        work_dir=work_dir,
        agent_bin=agent_bin,
        storage_agent_bin=storage_agent_bin,
        docker_data_root=docker_data_root,
        docker_quota_image=docker_quota_image,
        docker_quota_root=docker_quota_root,
        swap_file=swap_file,
        state_dir=state_dir,
        package_cache_dir=package_cache_dir,
        static_runtime_receipt=static_runtime_receipt,
        cached_agent_runtime_dir=cached_agent_runtime_dir,
        direct_runsc=direct_runsc,
        storage_native_backend=storage_native_backend,
        storage_native_backend_socket=storage_native_backend_socket,
        storage_native_service_socket=storage_native_service_socket,
        storage_native_root=storage_native_root,
        storage_native_cache_root=storage_native_cache_root,
        storage_native_backend_config=storage_native_backend_config,
        storage_native_resize_backend_config=storage_native_resize_backend_config,
        env_file=env_file,
        node_service=node_service,
        storage_backend_service=storage_backend_service,
        storage_service=storage_service,
        authorized_keys_shell=authorized_keys_shell,
        runtime_role=runtime_role,
        runtime_packages_python=runtime_packages_python,
        runtime_kernel_modules_python=runtime_kernel_modules_python,
        runtime_kernel_modules_shell=runtime_kernel_modules_shell,
        storage_publication_args=storage_publication_args,
        telemetry_args=telemetry_args,
        writable_disk_mb=writable_disk_mb,
        direct_agent_command=direct_agent_command,
        node_service_user=node_service_user,
        node_service_group=node_service_group,
        node_service_supplementary_groups=node_service_supplementary_groups,
        node_service_exec_start_pre=node_service_exec_start_pre,
        node_service_wants=node_service_wants,
        node_service_after=node_service_after,
        node_service_requires=node_service_requires,
        noded_setup=noded_setup,
        noded_start=noded_start,
        environment_setup=environment_setup,
        environment_start=environment_start,
        chunk_store_environment=chunk_store_environment,
        buildkit_setup=buildkit_setup,
        buildkit_service_environment=buildkit_service_environment,
        memory_filesystem_prestart=memory_filesystem_prestart,
        storage_runtime_root=storage_runtime_root,
        docker_registry_mirrors=docker_registry_mirrors,
        docker_insecure_registries=docker_insecure_registries,
        nydusd_pin_check=nydusd_pin_check,
    )


def _render_vm_init_header_and_env(ctx: _VmInitRenderContext) -> str:
    options = ctx.options
    work_dir = ctx.work_dir
    agent_bin = ctx.agent_bin
    storage_agent_bin = ctx.storage_agent_bin
    docker_data_root = ctx.docker_data_root
    docker_quota_image = ctx.docker_quota_image
    docker_quota_root = ctx.docker_quota_root
    swap_file = ctx.swap_file
    state_dir = ctx.state_dir
    package_cache_dir = ctx.package_cache_dir
    static_runtime_receipt = ctx.static_runtime_receipt
    cached_agent_runtime_dir = ctx.cached_agent_runtime_dir
    direct_runsc = ctx.direct_runsc
    storage_native_backend = ctx.storage_native_backend
    storage_native_backend_socket = ctx.storage_native_backend_socket
    storage_native_service_socket = ctx.storage_native_service_socket
    storage_native_root = ctx.storage_native_root
    storage_native_cache_root = ctx.storage_native_cache_root
    storage_native_backend_config = ctx.storage_native_backend_config
    storage_native_resize_backend_config = ctx.storage_native_resize_backend_config
    authorized_keys_shell = ctx.authorized_keys_shell
    runtime_role = ctx.runtime_role
    writable_disk_mb = ctx.writable_disk_mb
    docker_registry_mirrors = ctx.docker_registry_mirrors
    docker_insecure_registries = ctx.docker_insecure_registries
    return f"""#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -eq 0 ]; then
  SUDO=""
else
  SUDO="sudo"
fi

export DEBIAN_FRONTEND=noninteractive

UCLOUD_JOB_ID={shlex.quote(options.job_id)}
UCLOUD_NODE_ID={shlex.quote(options.normalized_node_id())}
UCLOUD_HEARTBEAT_URL={shlex.quote(options.heartbeat_url)}
UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE={shlex.quote(options.heartbeat_bearer_token_file)}
UCLOUD_HEARTBEAT_BEARER_TOKEN={shlex.quote(options.heartbeat_bearer_token)}
UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE={shlex.quote(options.node_control_bearer_token_file)}
UCLOUD_NODE_CONTROL_BEARER_TOKEN={shlex.quote(options.node_control_bearer_token)}
UCLOUD_SERVICE_USER={shlex.quote(options.service_user)}
UCLOUD_WORK_DIR={shlex.quote(work_dir)}
UCLOUD_AGENT_BIN={shlex.quote(agent_bin)}
UCLOUD_STORAGE_AGENT_BIN={shlex.quote(storage_agent_bin)}
UCLOUD_STATE_DIR={shlex.quote(state_dir)}
UCLOUD_DOCKER_DATA_ROOT={shlex.quote(docker_data_root)}
UCLOUD_PACKAGE_SPEC={shlex.quote(options.package_spec)}
UCLOUD_PACKAGE_EXPECTED_SHA256={shlex.quote(options.package_sha256)}
UCLOUD_PACKAGE_CACHE_DIR={shlex.quote(package_cache_dir)}
UCLOUD_PACKAGE_CACHE_ROOT="$(dirname "$UCLOUD_PACKAGE_CACHE_DIR")"
UCLOUD_STATIC_RUNTIME_RECEIPT={shlex.quote(static_runtime_receipt)}
UCLOUD_CACHED_AGENT_RUNTIME_DIR={shlex.quote(cached_agent_runtime_dir)}
UCLOUD_NODE_AGENT_HOST={shlex.quote(options.node_agent_host)}
UCLOUD_NODE_AGENT_PORT={options.node_agent_port}
UCLOUD_NODE_URL={shlex.quote(options.advertised_node_url())}
UCLOUD_AGENT_VERSION={shlex.quote(package_version())}
UCLOUD_DEPLOYMENT_ID={shlex.quote(options.deployment_id)}
UCLOUD_TELEMETRY_OTLP_ENDPOINT={shlex.quote(options.telemetry_otlp_endpoint)}
UCLOUD_TELEMETRY_CLOUD_PROVIDER={shlex.quote(options.telemetry_cloud_provider)}
UCLOUD_TELEMETRY_CLOUD_MACHINE_TYPE={shlex.quote(options.telemetry_cloud_machine_type)}
UCLOUD_TELEMETRY_TRACE_SAMPLE_RATIO={options.telemetry_trace_sample_ratio}
UCLOUD_TELEMETRY_EXPORT_INTERVAL_MS={options.telemetry_export_interval_ms}
UCLOUD_TELEMETRY_EXPORT_TIMEOUT_MS={options.telemetry_export_timeout_ms}
UCLOUD_TELEMETRY_MAX_QUEUE_SIZE={options.telemetry_max_queue_size}
UCLOUD_TELEMETRY_MAX_EXPORT_BATCH_SIZE={options.telemetry_max_export_batch_size}
UCLOUD_INIT_VERSION={shlex.quote(DEFAULT_INIT_VERSION)}
UCLOUD_SSH_PORT_START={options.ssh_port_start}
UCLOUD_SSH_PORT_END={options.ssh_port_end}
UCLOUD_TOTAL_VCPU={options.total_resources.vcpu}
UCLOUD_TOTAL_MEMORY_MB={options.total_resources.memory_mb}
UCLOUD_TOTAL_DISK_MB={options.total_resources.disk_mb}
UCLOUD_DOCKER_QUOTA_IMAGE_GB={options.docker_quota_image_gb}
UCLOUD_SWAP_GB={options.swap_gb}
UCLOUD_DOCKER_MTU={DEFAULT_DOCKER_MTU}
UCLOUD_DOCKER_MAX_CONCURRENT_DOWNLOADS={DEFAULT_DOCKER_MAX_CONCURRENT_DOWNLOADS}
UCLOUD_MAX_CONCURRENT_IMAGE_PULLS={options.max_concurrent_image_pulls}
UCLOUD_DOCKER_QUOTA_IMAGE={shlex.quote(docker_quota_image)}
UCLOUD_DOCKER_QUOTA_ROOT={shlex.quote(docker_quota_root)}
UCLOUD_SWAP_FILE={shlex.quote(swap_file)}
UCLOUD_DOCKER_INSECURE_REGISTRIES_JSON={shlex.quote(json.dumps(docker_insecure_registries))}
UCLOUD_DOCKER_REGISTRY_MIRRORS_JSON={shlex.quote(json.dumps(docker_registry_mirrors))}
UCLOUD_HOST_ALIASES_JSON={shlex.quote(json.dumps(list(options.host_aliases)))}
UCLOUD_NODE_ROLE={shlex.quote(runtime_role)}
UCLOUD_DIRECT_RUNSC={shlex.quote(direct_runsc)}
UCLOUD_DIRECT_RUNSC_COMMIT={shlex.quote(options.direct_runsc_commit)}
UCLOUD_MANAGED_INIT={shlex.quote(DEFAULT_MANAGED_INIT)}
UCLOUD_DIRECT_NETWORK={shlex.quote(options.direct_network)}
UCLOUD_DIRECT_INIT_BINARY=/usr/libexec/docker-init
UCLOUD_DIRECT_IMAGE_CACHE_ROOT=$UCLOUD_DOCKER_QUOTA_ROOT/ucloud-rootfs-cache
UCLOUD_DIRECT_WRITABLE_DISK_MB={writable_disk_mb}
UCLOUD_DIRECT_MAX_CONCURRENT_RESTORES={options.direct_max_concurrent_restores}
UCLOUD_DIRECT_MAX_CONCURRENT_STARTUPS={options.direct_max_concurrent_startups}
UCLOUD_DIRECT_IDLE_PARK_SECONDS={options.direct_idle_park_seconds}
UCLOUD_STORAGE_NATIVE_BACKEND={shlex.quote(storage_native_backend)}
UCLOUD_STORAGE_NATIVE_BACKEND_SOCKET={shlex.quote(storage_native_backend_socket)}
UCLOUD_STORAGE_NATIVE_SERVICE_SOCKET={shlex.quote(storage_native_service_socket)}
UCLOUD_STORAGE_NATIVE_ROOT={shlex.quote(storage_native_root)}
UCLOUD_STORAGE_NATIVE_MOUNT_ROOT=$UCLOUD_STORAGE_NATIVE_ROOT/mounts
UCLOUD_DIRECT_RAM_MEMORY_BACKING={int(options.direct_ram_memory_backing)}
UCLOUD_DIRECT_PAUSE_TIER_ZSWAP={int(options.direct_pause_tier_zswap)}
UCLOUD_APPLICATION_MEMORY_ROOT=/run/ucloud-sandboxes/application-memory
UCLOUD_APPLICATION_MEMORY_CAPACITY_BYTES={int(options.total_resources.memory_mb) * 1024**2}
UCLOUD_STORAGE_NATIVE_CACHE_ROOT={shlex.quote(storage_native_cache_root)}
UCLOUD_STORAGE_NATIVE_BACKEND_CONFIG={shlex.quote(storage_native_backend_config)}
UCLOUD_STORAGE_NATIVE_RESIZE_BACKEND_CONFIG={shlex.quote(storage_native_resize_backend_config)}
UCLOUD_STORAGE_NATIVE_CACHE_GB={options.storage_native_cache_gb}
UCLOUD_STORAGE_NATIVE_POOL_LOW_WATERMARK={options.storage_native_pool_low_watermark}
UCLOUD_STORAGE_NATIVE_POOL_HIGH_WATERMARK={options.storage_native_pool_high_watermark}
UCLOUD_STORAGE_NATIVE_MAX_UBLK_DEVICES={options.storage_native_max_ublk_devices}
UCLOUD_STORAGE_NATIVE_MAX_CONCURRENT_PUBLICATIONS={options.storage_native_max_concurrent_publications}
UCLOUD_STORAGE_NATIVE_MAX_CONCURRENT_PREPARES={options.storage_native_prepare_concurrency()}
UCLOUD_STORAGE_NATIVE_REGISTRY_URL={shlex.quote(options.storage_native_registry_url)}
UCLOUD_STORAGE_NATIVE_REPOSITORY={shlex.quote(options.storage_native_repository)}
UCLOUD_STORAGE_NATIVE_SNAPSHOT_BACKEND={shlex.quote(options.storage_native_snapshot_backend)}
UCLOUD_STORAGE_NATIVE_S3_ENDPOINT={shlex.quote(options.storage_native_s3_endpoint)}
UCLOUD_STORAGE_NATIVE_S3_BUCKET={shlex.quote(options.storage_native_s3_bucket)}
UCLOUD_STORAGE_NATIVE_S3_REGION={shlex.quote(options.storage_native_s3_region)}
UCLOUD_STORAGE_NATIVE_S3_PREFIX={shlex.quote(options.storage_native_s3_prefix)}
UCLOUD_STORAGE_NATIVE_S3_ACCESS_KEY_ID={shlex.quote(options.storage_native_s3_access_key_id)}
UCLOUD_STORAGE_NATIVE_S3_SECRET_ACCESS_KEY={shlex.quote(options.storage_native_s3_secret_access_key)}
UCLOUD_STORAGE_NATIVE_S3_SECURITY_TOKEN={shlex.quote(options.storage_native_s3_security_token)}
UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_FILE={shlex.quote(DEFAULT_STORAGE_NATIVE_CREDENTIAL_FILE)}
UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS={shlex.quote(DEFAULT_STORAGE_NATIVE_CREDENTIAL_PROCESS)}
UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES={writable_disk_mb * 1024 * 1024}
UCLOUD_INIT_AUTHORIZED_KEYS=(
{authorized_keys_shell}
)

echo "Initializing UCloud sandbox node $UCLOUD_NODE_ID for job $UCLOUD_JOB_ID"
UCLOUD_INIT_STARTED_NS="$(date +%s%N)"
UCLOUD_INIT_STARTED_MS=$((10#$UCLOUD_INIT_STARTED_NS / 1000000))
UCLOUD_INIT_PHASE_MS="$UCLOUD_INIT_STARTED_MS"

log_init_phase() {{
  local phase="$1"
  local now_ns now duration total
  now_ns="$(date +%s%N)"
  now=$((10#$now_ns / 1000000))
  duration=$((now - UCLOUD_INIT_PHASE_MS))
  total=$((now - UCLOUD_INIT_STARTED_MS))
  echo "Init phase complete: $phase duration_ms=${{duration}} total_ms=${{total}}"
  echo "UCLOUD_INIT_PHASE name=$phase duration_ms=${{duration}} total_ms=${{total}}"
  UCLOUD_INIT_PHASE_MS="$now"
}}

if ! id "$UCLOUD_SERVICE_USER" >/dev/null 2>&1; then
  $SUDO useradd --create-home --shell /bin/bash "$UCLOUD_SERVICE_USER"
fi
UCLOUD_SERVICE_GROUP="$(id -gn "$UCLOUD_SERVICE_USER")"
UCLOUD_SERVICE_HOME="$(getent passwd "$UCLOUD_SERVICE_USER" | cut -d: -f6)"
if [ -z "$UCLOUD_SERVICE_HOME" ]; then
  echo "Could not determine home for $UCLOUD_SERVICE_USER" >&2
  exit 1
fi
$SUDO mkdir -p "$UCLOUD_WORK_DIR" "$(dirname "$UCLOUD_DOCKER_DATA_ROOT")" /etc/ucloud-sandboxes
$SUDO chown "$UCLOUD_SERVICE_USER:$UCLOUD_SERVICE_GROUP" "$UCLOUD_WORK_DIR"
$SUDO install -d -m 0700 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_GROUP" "$UCLOUD_STATE_DIR"

if [ "${{#UCLOUD_INIT_AUTHORIZED_KEYS[@]}}" -gt 0 ]; then
  $SUDO install -d -m 700 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_GROUP" "$UCLOUD_SERVICE_HOME/.ssh"
  $SUDO touch "$UCLOUD_SERVICE_HOME/.ssh/authorized_keys"
  for key in "${{UCLOUD_INIT_AUTHORIZED_KEYS[@]}}"; do
    if ! $SUDO grep -Fx -- "$key" "$UCLOUD_SERVICE_HOME/.ssh/authorized_keys" >/dev/null 2>&1; then
      printf '%s\\n' "$key" | $SUDO tee -a "$UCLOUD_SERVICE_HOME/.ssh/authorized_keys" >/dev/null
    fi
  done
  $SUDO chown "$UCLOUD_SERVICE_USER:$UCLOUD_SERVICE_GROUP" "$UCLOUD_SERVICE_HOME/.ssh/authorized_keys"
  $SUDO chmod 600 "$UCLOUD_SERVICE_HOME/.ssh/authorized_keys"
fi

if [ -n "$UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE" ] && [ -n "$UCLOUD_HEARTBEAT_BEARER_TOKEN" ]; then
  echo "Installing heartbeat bearer token"
  $SUDO install -d -m 700 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_GROUP" "$(dirname "$UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE")"
  printf '%s' "$UCLOUD_HEARTBEAT_BEARER_TOKEN" | $SUDO tee "$UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE" >/dev/null
  $SUDO chown "$UCLOUD_SERVICE_USER:$UCLOUD_SERVICE_GROUP" "$UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE"
  $SUDO chmod 600 "$UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE"
fi
if [ -n "$UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE" ] && [ -n "$UCLOUD_NODE_CONTROL_BEARER_TOKEN" ]; then
  echo "Installing node-control bearer token"
  $SUDO install -d -m 700 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_GROUP" "$(dirname "$UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE")"
  printf '%s' "$UCLOUD_NODE_CONTROL_BEARER_TOKEN" | $SUDO tee "$UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE" >/dev/null
  $SUDO chown "$UCLOUD_SERVICE_USER:$UCLOUD_SERVICE_GROUP" "$UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE"
  $SUDO chmod 600 "$UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE"
fi
log_init_phase "users-and-secrets"
"""


def _render_vm_init_packages_and_runtime(ctx: _VmInitRenderContext) -> str:
    options = ctx.options
    runtime_role = ctx.runtime_role
    runtime_packages_python = ctx.runtime_packages_python
    runtime_kernel_modules_python = ctx.runtime_kernel_modules_python
    return f"""
wait_for_base_image_initialization() {{
  local cloud_init_status
  if ! command -v cloud-init >/dev/null 2>&1; then
    return 0
  fi
  echo "Waiting for base-image cloud initialization"
  set +e
  $SUDO timeout 600 cloud-init status --wait >/dev/null
  cloud_init_status=$?
  set -e
  case "$cloud_init_status" in
    0|2)
      # cloud-init returns 2 when it completed with a reported module error.
      # Package state is reconciled from the offline bundle below, so the
      # important property here is that cloud-final no longer owns dpkg.
      ;;
    124)
      echo "Timed out waiting for base-image cloud initialization" >&2
      return 1
      ;;
    *)
      echo "Could not determine that base-image cloud initialization finished" >&2
      return "$cloud_init_status"
      ;;
  esac
}}

wait_for_base_image_initialization
# OS packages are updated only through explicit maintenance.
$SUDO install -d -m 0755 /etc/apt/apt.conf.d
$SUDO tee /etc/apt/apt.conf.d/99zz-ucloud-no-unattended-upgrades >/dev/null <<'EOF'
APT::Periodic::Enable "0";
APT::Periodic::Update-Package-Lists "0";
APT::Periodic::Unattended-Upgrade "0";
EOF
$SUDO systemctl disable --now apt-daily.timer apt-daily-upgrade.timer
$SUDO systemctl mask apt-daily.timer apt-daily-upgrade.timer apt-daily.service apt-daily-upgrade.service unattended-upgrades.service

log_init_phase "base-image"

UCLOUD_OS_ID="$(. /etc/os-release && printf '%s' "$ID")"
UCLOUD_OS_VERSION_ID="$(. /etc/os-release && printf '%s' "$VERSION_ID")"
UCLOUD_OS_CODENAME="$(. /etc/os-release && printf '%s' "${{UBUNTU_CODENAME:-${{VERSION_CODENAME:-}}}}")"
UCLOUD_ARCHITECTURE="$(dpkg --print-architecture)"
UCLOUD_PACKAGE_BUNDLE_SHA256="$UCLOUD_PACKAGE_EXPECTED_SHA256"
UCLOUD_PACKAGE_BUNDLE_DIR="$UCLOUD_PACKAGE_CACHE_DIR/extracted"
UCLOUD_STATIC_RUNTIME_READY=0

receipt_value() {{
  local key="$1"
  awk -F= -v key="$key" '$1 == key {{ print substr($0, length(key) + 2); exit }}' \
    "$UCLOUD_STATIC_RUNTIME_RECEIPT"
}}

# The receipt and every referenced artifact are root-owned immutable snapshot
# inputs. A matching receipt lets a clone skip the large artifact verification
# and all static installation work. Any inconsistency falls back to the staged,
# digest-verified bundle below.
if [ -f "$UCLOUD_STATIC_RUNTIME_RECEIPT" ] \
  && [ "$(stat -c '%u:%a' "$UCLOUD_STATIC_RUNTIME_RECEIPT")" = "0:444" ] \
  && [ "$(receipt_value schema)" = {STATIC_RUNTIME_RECEIPT_SCHEMA} ] \
  && [ "$(receipt_value bundle_sha256)" = "$UCLOUD_PACKAGE_EXPECTED_SHA256" ] \
  && [ "$(receipt_value init_version)" = "$UCLOUD_INIT_VERSION" ] \
  && [ "$(receipt_value role)" = "$UCLOUD_NODE_ROLE" ] \
  && [ "$(receipt_value kernel_release)" = "$(uname -r)" ] \
  && [ -d "$UCLOUD_CACHED_AGENT_RUNTIME_DIR/site-packages/sandboxes" ] \
  && command -v docker >/dev/null 2>&1 \
  && [ -f "/lib/modules/$(uname -r)/updates/ucloud-sandboxes/.bundle-sha256" ] \
  && [ "$(cat "/lib/modules/$(uname -r)/updates/ucloud-sandboxes/.bundle-sha256")" = "$UCLOUD_PACKAGE_EXPECTED_SHA256" ]; then
  UCLOUD_PREBUILT_AGENT_SHA256="$(receipt_value agent_sha256)"
  if [[ "$UCLOUD_PREBUILT_AGENT_SHA256" =~ ^[0-9a-f]{{64}}$ ]]; then
    if [ "$UCLOUD_NODE_ROLE" != sandbox ] \
      || {{ [ -x "$UCLOUD_DIRECT_RUNSC" ] \
        && [ -x "$UCLOUD_MANAGED_INIT" ] \
        && [ -x "$UCLOUD_STORAGE_NATIVE_BACKEND" ] \
        && [ -f "$(dirname "$UCLOUD_DIRECT_RUNSC")/build-manifest.json" ] \
        && {{ [ "$UCLOUD_DIRECT_RUNSC_COMMIT" != {GVISOR_COMMIT} ] \
          || {{ [ -x "$(dirname \"$UCLOUD_DIRECT_RUNSC\")/gvisor-bin/checkpointgofer" ] \
            && [ -x "$(dirname \"$UCLOUD_DIRECT_RUNSC\")/gvisor-bin/gvisor-sentry-prewarmer" ] \
            && [ -x "$(dirname \"$UCLOUD_DIRECT_RUNSC\")/gvisor-bin/gvisor_sentry" ] \
            && [ -x "$(dirname \"$UCLOUD_DIRECT_RUNSC\")/gvisor-bin/runsc-metric-server" ]; }}; }}; }}; then
      UCLOUD_STATIC_RUNTIME_READY=1
      echo "Using snapshot-baked runtime $UCLOUD_PACKAGE_BUNDLE_SHA256"
    fi
  fi
fi

if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
  if [ ! -f "$UCLOUD_PACKAGE_SPEC" ]; then
    echo "A staged node package bundle is required" >&2
    exit 1
  fi
  if [ -z "$UCLOUD_PACKAGE_EXPECTED_SHA256" ]; then
    echo "The staged node package bundle requires an expected SHA-256 digest" >&2
    exit 1
  fi
  UCLOUD_ACTUAL_PACKAGE_SHA256="$(sha256sum "$UCLOUD_PACKAGE_SPEC" | awk '{{print $1}}')"
  if [ "$UCLOUD_ACTUAL_PACKAGE_SHA256" != "$UCLOUD_PACKAGE_EXPECTED_SHA256" ]; then
    echo "Node package bundle checksum does not match the staged artifact" >&2
    exit 1
  fi
  if ! tar -tzf "$UCLOUD_PACKAGE_SPEC" package-bundle.json >/dev/null 2>&1; then
    echo "The staged node package bundle is invalid" >&2
    exit 1
  fi
  # Static binaries are shared host paths. Once a different bundle is
  # installed, no older receipt may advertise those paths as ready.
  $SUDO find "$UCLOUD_PACKAGE_CACHE_ROOT" -mindepth 2 -maxdepth 2 \
    -type f -name "runtime-ready-v*-$UCLOUD_NODE_ROLE" -delete 2>/dev/null || true
  UCLOUD_PACKAGE_BUNDLE_TMP="$UCLOUD_PACKAGE_BUNDLE_DIR.tmp.$$"
  $SUDO rm -rf "$UCLOUD_PACKAGE_BUNDLE_TMP"
  $SUDO install -d -m 0755 -o root -g root "$UCLOUD_PACKAGE_CACHE_DIR"
  $SUDO install -d -m 0755 -o root -g root "$UCLOUD_PACKAGE_BUNDLE_TMP"
  $SUDO tar --no-same-owner --no-same-permissions \
    -xzf "$UCLOUD_PACKAGE_SPEC" -C "$UCLOUD_PACKAGE_BUNDLE_TMP"
  $SUDO rm -rf "$UCLOUD_PACKAGE_BUNDLE_DIR"
  $SUDO mv "$UCLOUD_PACKAGE_BUNDLE_TMP" "$UCLOUD_PACKAGE_BUNDLE_DIR"
  echo "Using verified node package bundle $UCLOUD_PACKAGE_BUNDLE_SHA256"
UCLOUD_PACKAGE_METADATA="$(python3 - \
      "$UCLOUD_PACKAGE_BUNDLE_DIR" \
      "$UCLOUD_OS_ID" "$UCLOUD_OS_VERSION_ID" "$UCLOUD_OS_CODENAME" \
      "$UCLOUD_ARCHITECTURE" <<'PY'
import hashlib
import json
import os
import re
from pathlib import Path
import sys

bundle_dir = Path(sys.argv[1])
expected_platform = {{
    "os_id": sys.argv[2],
    "version_id": sys.argv[3],
    "codename": sys.argv[4],
    "architecture": sys.argv[5],
}}
manifest = json.loads(
    (bundle_dir / "package-bundle.json").read_text(encoding="utf-8")
)
if manifest.get("version") != 1:
    raise SystemExit("unsupported node package bundle version")
runtime = manifest.get("runtime")
if not isinstance(runtime, dict) or runtime.get("platform") != expected_platform:
    raise SystemExit("bundled runtime platform does not match this VM")
if runtime.get("role") != {runtime_role!r}:
    raise SystemExit("bundled runtime role does not match this VM")
if runtime.get("packages") != {runtime_packages_python}:
    raise SystemExit("invalid bundled runtime package list")

def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()

def verified_artifact(metadata: dict, file_name: str, label: str) -> str:
    sha256 = str(metadata.get("sha256") or "")
    size = metadata.get("size")
    if not re.fullmatch(r"[0-9a-f]{{64}}", sha256) or not isinstance(size, int) or size <= 0:
        raise SystemExit(f"invalid {{label}} metadata")
    path = bundle_dir / file_name
    if path.is_symlink() or not path.is_file():
        raise SystemExit(f"missing or nonregular {{label}}")
    if path.stat().st_size != size:
        raise SystemExit(f"{{label}} size mismatch")
    if digest(path) != sha256:
        raise SystemExit(f"{{label}} checksum mismatch")
    return sha256

package_dir = bundle_dir / "runtime" / "debs"
actual_files = {{path.name for path in package_dir.glob("*.deb")}}
declared_files = set()
files = runtime.get("files")
if not isinstance(files, list) or not files:
    raise SystemExit("bundled runtime package set is empty")
for item in files:
    if not isinstance(item, dict):
        raise SystemExit("invalid bundled runtime file")
    filename = str(item.get("name") or "")
    if Path(filename).name != filename or not filename.endswith(".deb"):
        raise SystemExit("invalid bundled runtime filename")
    declared_files.add(filename)
    path = package_dir / filename
    if not path.is_file() or path.stat().st_size != item.get("size"):
        raise SystemExit(f"bundled runtime file size mismatch: {{filename}}")
    if digest(path) != item.get("sha256"):
        raise SystemExit(f"runtime file checksum mismatch: {{filename}}")
if actual_files != declared_files:
    raise SystemExit("bundled runtime file set mismatch")
agent = runtime.get("agent")
if not isinstance(agent, dict):
    raise SystemExit("preassembled node-agent runtime metadata is absent")
if agent.get("file") != "runtime/agent/node-agent-runtime.tar":
    raise SystemExit("invalid preassembled node-agent runtime filename")
if agent.get("python") != f"{{sys.version_info.major}}.{{sys.version_info.minor}}":
    raise SystemExit("preassembled node-agent Python version does not match this VM")
agent_sha256 = verified_artifact(
    agent,
    "runtime/agent/node-agent-runtime.tar",
    "preassembled node-agent runtime",
)
kernel = runtime.get("kernel")
if not isinstance(kernel, dict):
    raise SystemExit("bundled kernel metadata is absent")
kernel_release = os.uname().release
if kernel.get("release") != kernel_release:
    raise SystemExit("bundled kernel module release does not match this VM")
if kernel.get("load") != {runtime_kernel_modules_python}:
    raise SystemExit("bundled kernel module load list does not match this runtime")
module_dir = bundle_dir / "runtime" / "kernel" / kernel_release
actual_modules = {{path.name for path in module_dir.glob("*.ko*")}}
declared_modules = set()
modules = kernel.get("files")
if not isinstance(modules, list) or not modules:
    raise SystemExit("bundled kernel module closure is absent")
for module in modules:
    if not isinstance(module, dict):
        raise SystemExit("bundled kernel module metadata is invalid")
    file_name = str(module.get("name") or "")
    if Path(file_name).name != file_name or not re.fullmatch(
        r"[A-Za-z0-9_.-]+\\.ko(?:\\.(?:gz|xz|zst))?", file_name
    ):
        raise SystemExit("invalid bundled kernel module filename")
    declared_modules.add(file_name)
    module_path = module_dir / file_name
    if not module_path.is_file() or module_path.stat().st_size != module.get("size"):
        raise SystemExit(f"bundled kernel module size mismatch: {{file_name}}")
    if digest(module_path) != module.get("sha256"):
        raise SystemExit(f"kernel module checksum mismatch: {{file_name}}")
if actual_modules != declared_modules:
    raise SystemExit("bundled kernel module file set mismatch")

result = [agent_sha256]
if runtime.get("role") == "sandbox":
    direct = runtime.get("direct_runsc")
    if not isinstance(direct, dict):
        raise SystemExit("direct runtime binary metadata is absent")
    if direct.get("file") != "runtime/direct/runsc":
        raise SystemExit("invalid direct runtime binary filename")
    commit = str(direct.get("commit") or "")
    if not re.fullmatch(r"[0-9a-f]{{40}}", commit):
        raise SystemExit("invalid direct runtime binary metadata")
    if commit != {options.direct_runsc_commit!r}:
        raise SystemExit(
            "bundled direct runsc commit does not match deployment configuration"
        )
    direct_sha256 = verified_artifact(
        direct, "runtime/direct/runsc", "direct runtime binary"
    )

    sidecars = direct.get("sidecars", [])
    required_sidecars = {{"runtime/direct/gvisor-bin/" + name for name in {GVISOR_SIDECARS!r}}} if commit == {GVISOR_COMMIT!r} else set()
    if not isinstance(sidecars, list) or any(not isinstance(item, dict) for item in sidecars):
        raise SystemExit("invalid gVisor companion metadata")
    declared_sidecars = {{item.get("file") for item in sidecars}}
    if declared_sidecars != required_sidecars or len(sidecars) != len(required_sidecars):
        raise SystemExit("gVisor companion executable set mismatch")
    sidecar_dir = bundle_dir / "runtime/direct/gvisor-bin"
    if sidecar_dir.is_symlink():
        raise SystemExit("gVisor companion directory cannot be a symlink")
    actual_sidecars = {{"runtime/direct/gvisor-bin/" + path.name for path in sidecar_dir.iterdir()}} if sidecar_dir.exists() else set()
    if actual_sidecars != required_sidecars:
        raise SystemExit("gVisor companion files do not match metadata")
    for item in sidecars:
        verified_artifact(item, item["file"], "gVisor companion executable")

    # Split memory backing needs authenticated gVisor build provenance.
    build_manifest = direct.get("build_manifest")
    if not isinstance(build_manifest, dict):
        raise SystemExit("gVisor build provenance metadata is absent")
    verified_artifact(build_manifest, "runtime/direct/build-manifest.json", "gVisor build provenance")

    managed = runtime.get("managed_init")
    if not isinstance(managed, dict):
        raise SystemExit("managed-process init metadata is absent")
    if managed.get("file") != "runtime/direct/ucloud-sandbox-init":
        raise SystemExit("invalid managed-process init filename")
    managed_sha256 = verified_artifact(
        managed,
        "runtime/direct/ucloud-sandbox-init",
        "managed-process init",
    )

    storage = runtime.get("storage_native")
    if not isinstance(storage, dict):
        raise SystemExit("storage-native backend metadata is absent")
    expected_files = {{
        "file": "runtime/storage-native/backend",
        "manifest_file": "runtime/storage-native/build-manifest.json",
        "license_file": "runtime/storage-native/LICENSE",
    }}
    for key, expected in expected_files.items():
        if storage.get(key) != expected:
            raise SystemExit(f"invalid storage-native {{key}}")
    for key in ("sha256", "manifest_sha256", "license_sha256"):
        if not re.fullmatch(r"[0-9a-f]{{64}}", str(storage.get(key) or "")):
            raise SystemExit(f"invalid storage-native {{key}}")
    if storage.get("agentenv_commit") != {PINNED_STORAGE_NATIVE_AGENTENV_COMMIT!r}:
        raise SystemExit("storage-native backend is not the pinned AgentEnv commit")
    host_arch = str(storage.get("host_architecture") or "")
    accepted_arches = {{"amd64": {{"x86_64"}}, "arm64": {{"aarch64"}}}}
    if host_arch not in accepted_arches.get(expected_platform["architecture"], set()):
        raise SystemExit("storage-native backend architecture does not match this VM")
    storage_sha256 = verified_artifact(
        storage, expected_files["file"], "storage-native backend"
    )
    paths = {{key: bundle_dir / value for key, value in expected_files.items()}}
    for key in ("manifest_file", "license_file"):
        if not paths[key].is_file():
            raise SystemExit(f"missing storage-native {{key}}")
    if digest(paths["manifest_file"]) != storage["manifest_sha256"]:
        raise SystemExit("storage-native build manifest checksum mismatch")
    if digest(paths["license_file"]) != storage["license_sha256"]:
        raise SystemExit("storage-native license checksum mismatch")
    build = json.loads(paths["manifest_file"].read_text(encoding="utf-8"))
    patches = build.get("patches")
    expected_patches = {list(PINNED_STORAGE_NATIVE_PATCHES)!r}
    if (
        build.get("schema") != 3
        or build.get("agentenv_commit") != storage["agentenv_commit"]
        or build.get("hybrid_upper_sub_version") != {PINNED_STORAGE_NATIVE_HYBRID_UPPER_SUB_VERSION!r}
        or build.get("artifact_sha256") != storage["sha256"]
        or build.get("host_architecture") != host_arch
        or build.get("license") != "MIT"
        or not isinstance(patches, list)
        or [item.get("name") for item in patches if isinstance(item, dict)]
        != expected_patches
        or not all(
            isinstance(item, dict)
            and re.fullmatch(r"[0-9a-f]{{64}}", str(item.get("sha256") or ""))
            for item in patches
        )
    ):
        raise SystemExit("storage-native build manifest provenance mismatch")
    # Optional: the chunk store's RAFS daemon (C2.1), runtime/nydusd/build_pinned.sh.
    nydusd = runtime.get("nydusd")
    nydusd_sha256 = ""
    if nydusd is not None:
        nydusd_files = {{"file": "runtime/nydusd/nydusd", "manifest_file": "runtime/nydusd/build-manifest.json",
                        "license_file": "runtime/nydusd/LICENSE"}}
        if not isinstance(nydusd, dict) or any(nydusd.get(key) != value for key, value in nydusd_files.items()):
            raise SystemExit("invalid nydusd metadata")
        if nydusd.get("nydus_commit") != {PINNED_NYDUS_COMMIT!r} or nydusd.get("features") != {list(NYDUSD_FEATURES)!r}:
            raise SystemExit("nydusd is not the pinned commit and features")
        nydusd_sha256 = verified_artifact(nydusd, nydusd_files["file"], "nydusd")
        for key, digest_key in (("manifest_file", "manifest_sha256"), ("license_file", "license_sha256")):
            if digest(bundle_dir / nydusd_files[key]) != nydusd.get(digest_key):
                raise SystemExit(f"nydusd {{key}} checksum mismatch")
    noded = runtime.get("noded")
    if not isinstance(noded, dict) or noded.get("file") != "runtime/noded/ucloud-noded":
        raise SystemExit("the sandbox bundle carries no ucloud-noded")
    noded_sha256 = verified_artifact(noded, "runtime/noded/ucloud-noded", "ucloud-noded")
    # nydusd's digest may be empty, so it stays last: read collapses empty tab fields.
    result.extend((direct_sha256, managed_sha256, storage_sha256, noded_sha256, nydusd_sha256))

print("\\t".join(result))
PY
)"
IFS=$'\t' read -r \
  UCLOUD_PREBUILT_AGENT_SHA256 \
  UCLOUD_BUNDLED_DIRECT_RUNSC_SHA256 \
  UCLOUD_BUNDLED_MANAGED_INIT_SHA256 \
  UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_SHA256 \
  UCLOUD_BUNDLED_NODED_SHA256 \
  UCLOUD_BUNDLED_NYDUSD_SHA256 \
  <<< "$UCLOUD_PACKAGE_METADATA"
UCLOUD_PREBUILT_AGENT_ARCHIVE="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/agent/node-agent-runtime.tar"
UCLOUD_BUNDLED_KERNEL_MODULE_DIR="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/kernel/$(uname -r)"
if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  UCLOUD_BUNDLED_DIRECT_RUNSC="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/runsc"
  UCLOUD_BUNDLED_MANAGED_INIT="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/ucloud-sandbox-init"
  UCLOUD_BUNDLED_NODED="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/noded/ucloud-noded"
  UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/storage-native/backend"
  UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_MANIFEST="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/storage-native/build-manifest.json"
  UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_LICENSE="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/storage-native/LICENSE"
fi
echo "Verified pinned Docker/gVisor bundle for $UCLOUD_OS_ID $UCLOUD_OS_VERSION_ID $UCLOUD_ARCHITECTURE"
fi
log_init_phase "package-bundle"

# A new bundle must never hot-swap an older hybrid writable format. Require
# a fresh worker image instead; sealed layers are the migration boundary.
if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  $SUDO python3 - "$UCLOUD_STORAGE_NATIVE_BACKEND" \
    /usr/share/doc/ucloud-sandboxes/storage-native/build-manifest.json <<'STORAGE_UPGRADE_GUARD'
import json
from pathlib import Path
import sys

backend, manifest = map(Path, sys.argv[1:])
if backend.exists():
    try:
        installed = json.loads(manifest.read_text())
    except (OSError, ValueError):
        installed = {{}}
    if not isinstance(installed, dict) or (
        installed.get("hybrid_upper_sub_version") != {PINNED_STORAGE_NATIVE_HYBRID_UPPER_SUB_VERSION!r}
        or installed.get("agentenv_commit") != {PINNED_STORAGE_NATIVE_AGENTENV_COMMIT!r}
    ):
        raise SystemExit(
            "Refusing in-place storage format upgrade: seal/publish on the old "
            "worker and restore into fresh uppers on a fresh worker image."
        )
STORAGE_UPGRADE_GUARD
fi

install_bundled_runtime() {{
  local package_dir="$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/debs"
  local package_file package_name install_status offline_apt_root
  local policy_rc_d_created=0
  local -a local_packages=()
  local -a missing_local_packages=()
  local -a portable_packages=()
  shopt -s nullglob
  local package_files=("$package_dir"/*.deb)
  shopt -u nullglob
  for package_file in "${{package_files[@]}}"; do
    package_name="$(dpkg-deb -f "$package_file" Package)"
    case "$package_name" in
      docker-ce|docker-ce-cli|containerd.io|docker-buildx-plugin|runsc)
        portable_packages+=("$package_file")
        ;;
      *)
        local_packages+=("$package_file")
        ;;
    esac
  done
  # The verified bundle contains a complete offline dependency closure, but
  # explicitly giving every .deb to APT also upgrades host packages that are
  # already usable. On fresh UCloud images that needlessly regenerates the
  # initramfs and dominates node bootstrap. Ask APT to install only packages
  # absent from the base image; it still validates the installed dependency
  # versions and fails closed because the configured sources are empty.
  for package_file in "${{local_packages[@]}}"; do
    package_name="$(dpkg-deb -f "$package_file" Package)"
    if [ "$(dpkg-query -W -f='${{db:Status-Abbrev}}' "$package_name" 2>/dev/null || true)" = "ii " ]; then
      # An older base image can carry a library that a newly bundled package
      # needs at the bundled version (eject 2.2 -> libmount1 2.2). Supply
      # newer bundled versions of installed packages; never downgrade.
      installed_version="$(dpkg-query -W -f='${{Version}}' "$package_name")"
      bundled_version="$(dpkg-deb -f "$package_file" Version)"
      if ! dpkg --compare-versions "$bundled_version" gt "$installed_version"; then
        continue
      fi
    fi
    missing_local_packages+=("$package_file")
  done
  install_status=0
  if [ "${{#missing_local_packages[@]}}" -gt 0 ]; then
    # APT 3 on Ubuntu 26.04 rejects even explicitly supplied local .deb files
    # when --no-download is set. Give APT an empty source configuration
    # instead: dependencies may be satisfied only by the verified bundle or
    # packages already installed on the image, with no network fallback.
    offline_apt_root="$(mktemp -d)"
    : > "$offline_apt_root/sources.list"
    mkdir -p "$offline_apt_root/sources.list.d"
    # Docker and containerd are configured and started once below. Prevent
    # support-package scripts from starting services with vendor defaults.
    if [ ! -e /usr/sbin/policy-rc.d ]; then
      printf '#!/bin/sh\nexit 101\n' | $SUDO tee /usr/sbin/policy-rc.d >/dev/null
      $SUDO chmod 0755 /usr/sbin/policy-rc.d
      policy_rc_d_created=1
    fi
    # A newly reachable VM may still carry packages unpacked by cloud-init.
    # Finish that transaction before APT evaluates our complete offline set.
    # This is idempotent when the base image is already clean.
    if $SUDO dpkg --configure --pending; then
      if $SUDO apt-get install --no-install-recommends -y \
        -o DPkg::Lock::Timeout=60 -o Dpkg::Use-Pty=0 \
        -o Dir::Etc::sourcelist="$offline_apt_root/sources.list" \
        -o Dir::Etc::sourceparts="$offline_apt_root/sources.list.d" \
        -o APT::Get::List-Cleanup=0 "${{missing_local_packages[@]}}"; then
        install_status=0
      else
        install_status=$?
      fi
    else
      install_status=$?
    fi
    rm -rf "$offline_apt_root"
  fi
  if [ "$policy_rc_d_created" -eq 1 ]; then
    $SUDO rm -f /usr/sbin/policy-rc.d
  fi
  if [ "$install_status" -ne 0 ]; then
    return "$install_status"
  fi
  # Runtime packages contain self-contained binaries and systemd units. Install
  # their verified payloads exactly; the host package database is not runtime
  # authority. Ubuntu uses merged-/usr directory symlinks such as
  # /lib -> usr/lib. GNU tar otherwise replaces those symlinks when a package
  # contains a compatibility ./lib directory header, leaving kernel modules
  # and boot services split across two trees after the next reboot.
  for package_file in "${{portable_packages[@]}}"; do
    if ! dpkg-deb --fsys-tarfile "$package_file" \
      | $SUDO tar --extract --keep-directory-symlink --file=- --directory=/; then
      return 1
    fi
  done
  # Keep a canonical /usr copy even when containerd.io ships this unit through
  # the compatibility /lib path.
  if [ -f /lib/systemd/system/containerd.service ] \
    && [ ! /lib/systemd/system/containerd.service \
      -ef /usr/lib/systemd/system/containerd.service ]; then
    $SUDO install -m 0644 /lib/systemd/system/containerd.service \
      /usr/lib/systemd/system/containerd.service
  fi
  if ! getent group docker >/dev/null 2>&1; then
    $SUDO groupadd --system docker
  fi
  return 0
}}

if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
  echo "Installing Docker, gVisor, and host support from the verified bundle"
  install_bundled_runtime
else
  echo "Docker, gVisor, and host support are already snapshot-baked"
fi
command -v docker >/dev/null 2>&1
log_init_phase "runtime-bundle"
"""


def _render_vm_init_host_and_storage(ctx: _VmInitRenderContext) -> str:
    nydusd_pin_check = ctx.nydusd_pin_check
    runtime_kernel_modules_shell = ctx.runtime_kernel_modules_shell
    return f"""
if [ "$UCLOUD_HOST_ALIASES_JSON" != "[]" ]; then
  echo "Installing host aliases"
  export UCLOUD_HOST_ALIASES_JSON
  HOSTS_TMP="$(mktemp)"
  $SUDO cp /etc/hosts "$HOSTS_TMP"
  python3 - <<'PY' "$HOSTS_TMP"
import json
import os
import sys

hosts_path = sys.argv[1]
aliases = json.loads(os.environ.get("UCLOUD_HOST_ALIASES_JSON") or "[]")
marker_prefix = "# ucloud-sandboxes host-alias "
with open(hosts_path, encoding="utf-8") as handle:
    lines = [
        line
        for line in handle.readlines()
        if marker_prefix not in line
    ]
for alias in aliases:
    host, address = alias.split("=", 1)
    lines.append(f"{{address}}\t{{host}}\t{{marker_prefix}}{{host}}\\n")
with open(hosts_path, "w", encoding="utf-8") as handle:
    handle.writelines(lines)
PY
  $SUDO install -m 0644 "$HOSTS_TMP" /etc/hosts
  rm -f "$HOSTS_TMP"
fi
log_init_phase "host-aliases"

# nbd fixes its device pool at load and this init loads it first, so the
# pool environment_bootstrap asks for applies to every load of the module.
printf 'options nbd nbds_max=1024 max_part=0\n' | $SUDO tee /etc/modprobe.d/ucloud-sandboxes-nbd.conf >/dev/null
# nbd and ublk devices belong to the agent and its storage daemons. udev would
# blkid-probe each one and re-probe it after every close-for-write (watch):
# 8-10 cores of udev workers on a 64-vCPU worker creating ~500 sandboxes.
# Installed before nbd loads its 1,024 devices; udisks is a desktop service.
printf '%s\n' 'SUBSYSTEM=="block", KERNEL=="nbd*|ublkb*", ENV{{UDEV_DISABLE_PERSISTENT_STORAGE_RULES_FLAG}}="1", ENV{{UDISKS_IGNORE}}="1"' \
  | $SUDO tee /etc/udev/rules.d/10-ucloud-sandboxes-devices.rules >/dev/null
printf '%s\n' 'SUBSYSTEM=="block", KERNEL=="nbd*|ublkb*", OPTIONS+="nowatch"' \
  | $SUDO tee /etc/udev/rules.d/99-ucloud-sandboxes-devices-nowatch.rules >/dev/null
$SUDO udevadm control --reload 2>/dev/null || true
$SUDO systemctl mask --now udisks2.service >/dev/null 2>&1 || true
UCLOUD_RUNTIME_KERNEL_MODULES=({runtime_kernel_modules_shell})
UCLOUD_KERNEL_RELEASE="$(uname -r)"
UCLOUD_KERNEL_MODULE_ROOT="/lib/modules/$UCLOUD_KERNEL_RELEASE"
UCLOUD_KERNEL_MODULE_TARGET="$UCLOUD_KERNEL_MODULE_ROOT/updates/ucloud-sandboxes"
UCLOUD_KERNEL_MODULE_MARKER="$UCLOUD_KERNEL_MODULE_TARGET/.bundle-sha256"
UCLOUD_KERNEL_MODULES_LOADED=0
if [ ! -f "$UCLOUD_KERNEL_MODULE_MARKER" ] \
  || [ "$(cat "$UCLOUD_KERNEL_MODULE_MARKER")" != "$UCLOUD_PACKAGE_BUNDLE_SHA256" ]; then
  echo "Installing bundled container-runtime kernel module closure"
  $SUDO rm -rf "$UCLOUD_KERNEL_MODULE_TARGET"
  $SUDO mkdir -p "$UCLOUD_KERNEL_MODULE_TARGET"
  UCLOUD_KERNEL_INDEX_REUSABLE=1
  for module_file in "$UCLOUD_BUNDLED_KERNEL_MODULE_DIR"/*.ko*; do
    [ -f "$module_file" ] || {{ echo "Bundled kernel module closure is empty" >&2; exit 1; }}
    module_name="${{module_file##*/}}"
    # Minimal UCloud images retain depmod's index from the matching kernel
    # package even when some module payloads are absent. Restore each verified
    # module to that canonical indexed path so modprobe can use the existing
    # index without a full depmod scan. Unknown or ambiguous paths fall back to
    # the conventional updates directory and the safe depmod path below.
    indexed_module_path="$(awk -F: -v name="$module_name" '
      {{ count=split($1, parts, "/"); candidate=parts[count] }}
      candidate == name {{ found=$1; matches++ }}
      END {{ if (matches == 1) print found; else exit 1 }}
    ' "$UCLOUD_KERNEL_MODULE_ROOT/modules.dep" 2>/dev/null || true)"
    if [ -n "$indexed_module_path" ] \
      && [[ "$indexed_module_path" != /* ]] \
      && [[ "$indexed_module_path" != *..* ]]; then
      module_target="$UCLOUD_KERNEL_MODULE_ROOT/$indexed_module_path"
      $SUDO install -d -m 0755 "$(dirname "$module_target")"
    else
      UCLOUD_KERNEL_INDEX_REUSABLE=0
      module_target="$UCLOUD_KERNEL_MODULE_TARGET/$module_name"
    fi
    if [ ! -f "$module_target" ] || ! cmp -s "$module_file" "$module_target"; then
      $SUDO install -m 0644 "$module_file" "$module_target"
    fi
  done
  for module_metadata in modules.order modules.builtin modules.builtin.modinfo; do
    if [ ! -e "$UCLOUD_KERNEL_MODULE_ROOT/$module_metadata" ]; then
      $SUDO touch "$UCLOUD_KERNEL_MODULE_ROOT/$module_metadata"
    fi
  done
  if [ "$UCLOUD_KERNEL_INDEX_REUSABLE" -eq 1 ]; then
    UCLOUD_KERNEL_MODULES_LOADED=1
    for module in "${{UCLOUD_RUNTIME_KERNEL_MODULES[@]}}"; do
      if ! $SUDO modprobe "$module"; then
        UCLOUD_KERNEL_INDEX_REUSABLE=0
        UCLOUD_KERNEL_MODULES_LOADED=0
        break
      fi
    done
  fi
  if [ "$UCLOUD_KERNEL_INDEX_REUSABLE" -eq 0 ]; then
    echo "Refreshing kernel module index"
    $SUDO depmod -a "$UCLOUD_KERNEL_RELEASE"
  else
    echo "Reused matching kernel module index"
  fi
  printf '%s\n' "$UCLOUD_PACKAGE_BUNDLE_SHA256" \
    | $SUDO tee "$UCLOUD_KERNEL_MODULE_MARKER" >/dev/null
fi
if [ "$UCLOUD_KERNEL_MODULES_LOADED" -eq 0 ]; then
  for module in "${{UCLOUD_RUNTIME_KERNEL_MODULES[@]}}"; do
    $SUDO modprobe "$module"
  done
fi
log_init_phase "kernel-modules"


if [ "$UCLOUD_SWAP_GB" -gt 0 ]; then
  echo "Preparing bounded host swap"
  $SUDO mkdir -p "$(dirname "$UCLOUD_SWAP_FILE")"
  UCLOUD_EXPECTED_SWAP_BYTES=$((UCLOUD_SWAP_GB * 1024 * 1024 * 1024))
  if [ -e "$UCLOUD_SWAP_FILE" ]; then
    UCLOUD_ACTUAL_SWAP_BYTES="$($SUDO stat -c %s "$UCLOUD_SWAP_FILE")"
    if [ "$UCLOUD_ACTUAL_SWAP_BYTES" -ne "$UCLOUD_EXPECTED_SWAP_BYTES" ]; then
      echo "Existing swap file has unexpected size; refusing an unsafe live resize" >&2
      exit 1
    fi
  else
    if ! $SUDO fallocate -l "${{UCLOUD_SWAP_GB}}G" "$UCLOUD_SWAP_FILE"; then
      $SUDO dd if=/dev/zero of="$UCLOUD_SWAP_FILE" bs=1M \
        count=$((UCLOUD_SWAP_GB * 1024)) status=progress
    fi
  fi
  $SUDO chmod 0600 "$UCLOUD_SWAP_FILE"
  if [ "$($SUDO blkid -s TYPE -o value "$UCLOUD_SWAP_FILE" 2>/dev/null || true)" != "swap" ]; then
    $SUDO mkswap "$UCLOUD_SWAP_FILE"
  fi
  if ! $SUDO swapon --show=NAME --noheadings | grep -Fx "$UCLOUD_SWAP_FILE" >/dev/null; then
    $SUDO swapon "$UCLOUD_SWAP_FILE"
  fi
  if ! grep -F "$UCLOUD_SWAP_FILE none swap sw 0 0" /etc/fstab >/dev/null 2>&1; then
    echo "$UCLOUD_SWAP_FILE none swap sw 0 0" | $SUDO tee -a /etc/fstab >/dev/null
  fi
  echo "vm.swappiness=60" | $SUDO tee /etc/sysctl.d/90-ucloud-sandbox-swap.conf >/dev/null
  $SUDO sysctl -q -p /etc/sysctl.d/90-ucloud-sandbox-swap.conf
  # C1.1 zswap is optional and off by default (2026-10-02 qualification). A
  # full reclaim of a paused sandbox compresses every page, then writes it all
  # back: 2-5x slower than plain swap and CPU-bound, and random heaps do not
  # compress at all. Enable it only for a profile measured to compress (a text
  # heap: 2.95x), and measure that profile's reclaim and refault first.
  if [ "$UCLOUD_DIRECT_PAUSE_TIER_ZSWAP" -eq 1 ]; then
    echo zstd | $SUDO tee /sys/module/zswap/parameters/compressor >/dev/null
    echo Y | $SUDO tee /sys/module/zswap/parameters/enabled >/dev/null
  elif [ "$UCLOUD_NODE_ROLE" = sandbox ] && [ -e /sys/module/zswap/parameters/enabled ]; then
    echo N | $SUDO tee /sys/module/zswap/parameters/enabled >/dev/null
  fi
fi
log_init_phase "swap"

if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  # Buffered snapshot/rootfs I/O can fill page cache while MemAvailable stays
  # high. Give background reclaim headroom before allocations stall in direct
  # reclaim/compaction. This is a free-page watermark, not an admission cap.
  echo "vm.watermark_scale_factor=100" \
    | $SUDO tee /etc/sysctl.d/90-ucloud-sandbox-reclaim.conf >/dev/null
  $SUDO sysctl -q -p /etc/sysctl.d/90-ucloud-sandbox-reclaim.conf
fi

if [ "$UCLOUD_DOCKER_QUOTA_IMAGE_GB" -gt 0 ]; then
  echo "Preparing XFS/project-quota Docker data root"
  if ! grep -qw xfs /proc/filesystems; then
    echo "XFS kernel support is unavailable" >&2
    exit 1
  fi
  $SUDO mkdir -p "$UCLOUD_DOCKER_QUOTA_ROOT"
  docker_quota_grown=0
  if [ ! -f "$UCLOUD_DOCKER_QUOTA_IMAGE" ]; then
    $SUDO truncate -s "${{UCLOUD_DOCKER_QUOTA_IMAGE_GB}}G" "$UCLOUD_DOCKER_QUOTA_IMAGE"
  elif [ "$($SUDO stat -c %s "$UCLOUD_DOCKER_QUOTA_IMAGE")" -lt "$((UCLOUD_DOCKER_QUOTA_IMAGE_GB * 1073741824))" ]; then
    # A snapshot may carry a smaller store than this deployment configures.
    # Grow the sparse image and its filesystem online; never shrink it.
    $SUDO truncate -s "${{UCLOUD_DOCKER_QUOTA_IMAGE_GB}}G" "$UCLOUD_DOCKER_QUOTA_IMAGE"
    docker_quota_grown=1
  fi
  if ! $SUDO blkid "$UCLOUD_DOCKER_QUOTA_IMAGE" >/dev/null 2>&1; then
    $SUDO mkfs.xfs -f -m reflink=1 "$UCLOUD_DOCKER_QUOTA_IMAGE"
  fi
  if ! findmnt -M "$UCLOUD_DOCKER_QUOTA_ROOT" >/dev/null 2>&1; then
    $SUDO mount -o loop,pquota "$UCLOUD_DOCKER_QUOTA_IMAGE" "$UCLOUD_DOCKER_QUOTA_ROOT"
  fi
  if [ "$docker_quota_grown" -eq 1 ]; then
    $SUDO losetup -c "$(findmnt -n -o SOURCE -M "$UCLOUD_DOCKER_QUOTA_ROOT")"
    $SUDO xfs_growfs "$UCLOUD_DOCKER_QUOTA_ROOT" >/dev/null
  fi
  if ! grep -F " $UCLOUD_DOCKER_QUOTA_ROOT xfs " /etc/fstab >/dev/null 2>&1; then
    echo "$UCLOUD_DOCKER_QUOTA_IMAGE $UCLOUD_DOCKER_QUOTA_ROOT xfs loop,pquota,nofail 0 0" | $SUDO tee -a /etc/fstab >/dev/null
  fi
  UCLOUD_DOCKER_DATA_ROOT="$UCLOUD_DOCKER_QUOTA_ROOT"
fi
log_init_phase "docker-storage"

if ! grep -qw overlay /proc/filesystems; then
  echo "overlay filesystem support is unavailable" >&2
  exit 1
fi

if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  # The direct daemon is the sole owner of its registry, OCI bundles, and
  # lifecycle journals.
  $SUDO install -d -m 0700 -o root -g root "$UCLOUD_STATE_DIR/direct-runtime"
  $SUDO install -d -m 0700 -o root -g root "$UCLOUD_DIRECT_IMAGE_CACHE_ROOT"
  if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
    echo "Installing bundle-verified direct runsc runtime"
    $SUDO install -d -m 0755 -o root -g root "$(dirname "$UCLOUD_DIRECT_RUNSC")"
    $SUDO install -m 0755 -o root -g root "$UCLOUD_BUNDLED_DIRECT_RUNSC" "$UCLOUD_DIRECT_RUNSC"
    printf '%s  %s\n' "$UCLOUD_BUNDLED_DIRECT_RUNSC_SHA256" "$UCLOUD_DIRECT_RUNSC" | sha256sum --check --status -
    if [ "$UCLOUD_DIRECT_RUNSC_COMMIT" = {GVISOR_COMMIT} ]; then
      $SUDO install -d -m 0755 -o root -g root "$(dirname "$UCLOUD_DIRECT_RUNSC")/gvisor-bin"
      for sidecar in {" ".join(GVISOR_SIDECARS)}; do
        $SUDO install -m 0755 -o root -g root \
          "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/gvisor-bin/$sidecar" \
          "$(dirname "$UCLOUD_DIRECT_RUNSC")/gvisor-bin/$sidecar"
        cmp "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/gvisor-bin/$sidecar" \
          "$(dirname "$UCLOUD_DIRECT_RUNSC")/gvisor-bin/$sidecar"
      done
    fi
    if [ -f "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/build-manifest.json" ]; then
      $SUDO install -m 0644 -o root -g root \
        "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/direct/build-manifest.json" \
        "$(dirname "$UCLOUD_DIRECT_RUNSC")/build-manifest.json"
    fi
    "$UCLOUD_DIRECT_RUNSC" --version >/dev/null
    echo "Installing bundle-verified managed-process init"
    $SUDO install -m 0755 -o root -g root "$UCLOUD_BUNDLED_MANAGED_INIT" "$UCLOUD_MANAGED_INIT"
    printf '%s  %s\n' "$UCLOUD_BUNDLED_MANAGED_INIT_SHA256" "$UCLOUD_MANAGED_INIT" | sha256sum --check --status -
    test "$("$UCLOUD_MANAGED_INIT" version)" = managed-primary-v1
    echo "Installing bundle-verified node front door"
    $SUDO install -m 0755 -o root -g root "$UCLOUD_BUNDLED_NODED" {shlex.quote(DEFAULT_NODED)}
    printf '%s  %s\n' "$UCLOUD_BUNDLED_NODED_SHA256" {shlex.quote(DEFAULT_NODED)} | sha256sum --check --status -
    echo "Installing bundle-verified storage-native backend"
    $SUDO install -m 0755 -o root -g root \
      "$UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND" "$UCLOUD_STORAGE_NATIVE_BACKEND"
    printf '%s  %s\n' \
      "$UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_SHA256" \
      "$UCLOUD_STORAGE_NATIVE_BACKEND" | sha256sum --check --status -
    $SUDO install -d -m 0755 -o root -g root \
      /usr/share/doc/ucloud-sandboxes/storage-native
    $SUDO install -m 0644 -o root -g root \
      "$UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_MANIFEST" \
      /usr/share/doc/ucloud-sandboxes/storage-native/build-manifest.json
    $SUDO install -m 0644 -o root -g root \
      "$UCLOUD_BUNDLED_STORAGE_NATIVE_BACKEND_LICENSE" \
      /usr/share/doc/ucloud-sandboxes/storage-native/LICENSE
    if [ -n "${{UCLOUD_BUNDLED_NYDUSD_SHA256:-}}" ]; then
      echo "Installing bundle-verified nydusd"
      $SUDO install -D -m 0755 -o root -g root "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/nydusd/nydusd" {NYDUSD_INSTALL_PATH}
      printf '%s  %s\n' "$UCLOUD_BUNDLED_NYDUSD_SHA256" {NYDUSD_INSTALL_PATH} | sha256sum --check --status -
      $SUDO install -d -m 0755 -o root -g root /usr/share/doc/ucloud-sandboxes/nydusd
      $SUDO install -m 0644 -o root -g root "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/nydusd/build-manifest.json" \
        "$UCLOUD_PACKAGE_BUNDLE_DIR/runtime/nydusd/LICENSE" /usr/share/doc/ucloud-sandboxes/nydusd/
    fi
{nydusd_pin_check}  fi
  $SUDO install -d -m 0700 -o root -g root \
    "$UCLOUD_STORAGE_NATIVE_ROOT" \
    "$UCLOUD_STORAGE_NATIVE_ROOT/runtime" \
    "$UCLOUD_STORAGE_NATIVE_ROOT/mounts" \
    "$UCLOUD_STORAGE_NATIVE_CACHE_ROOT" \
    "$UCLOUD_STORAGE_NATIVE_CACHE_ROOT/remote-blocks" \
    "$UCLOUD_STORAGE_NATIVE_CACHE_ROOT/resize-blocks"
  if [ "$UCLOUD_STORAGE_NATIVE_SNAPSHOT_BACKEND" = s3 ]; then
    export \
      UCLOUD_STORAGE_NATIVE_S3_ACCESS_KEY_ID \
      UCLOUD_STORAGE_NATIVE_S3_SECRET_ACCESS_KEY \
      UCLOUD_STORAGE_NATIVE_S3_SECURITY_TOKEN
    UCLOUD_STORAGE_NATIVE_CREDENTIAL_TMP="$($SUDO mktemp "/etc/ucloud-sandboxes/.storage-native-s3-credentials.XXXXXX")"
    python3 - <<'PY' | $SUDO tee "$UCLOUD_STORAGE_NATIVE_CREDENTIAL_TMP" >/dev/null
import json
import os

payload = {{
    "AccessKeyId": os.environ["UCLOUD_STORAGE_NATIVE_S3_ACCESS_KEY_ID"],
    "SecretAccessKey": os.environ["UCLOUD_STORAGE_NATIVE_S3_SECRET_ACCESS_KEY"],
}}
token = os.environ.get("UCLOUD_STORAGE_NATIVE_S3_SECURITY_TOKEN", "")
if token:
    payload["SecurityToken"] = token
print(json.dumps(payload, ensure_ascii=True, separators=(",", ":")))
PY
    $SUDO chown root:root "$UCLOUD_STORAGE_NATIVE_CREDENTIAL_TMP"
    $SUDO chmod 0600 "$UCLOUD_STORAGE_NATIVE_CREDENTIAL_TMP"
    $SUDO mv -f \
      "$UCLOUD_STORAGE_NATIVE_CREDENTIAL_TMP" \
      "$UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_FILE"
    $SUDO install -d -m 0755 -o root -g root \
      "$(dirname "$UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS")"
    printf '%s\n' \
      '#!/bin/sh' \
      "exec cat '$UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_FILE'" \
      | $SUDO tee "$UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS" >/dev/null
    $SUDO chown root:root "$UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS"
    $SUDO chmod 0700 "$UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS"
    unset \
      UCLOUD_STORAGE_NATIVE_S3_ACCESS_KEY_ID \
      UCLOUD_STORAGE_NATIVE_S3_SECRET_ACCESS_KEY \
      UCLOUD_STORAGE_NATIVE_S3_SECURITY_TOKEN
  fi
  UCLOUD_STORAGE_NATIVE_CONFIG_TMP="$($SUDO mktemp "/etc/ucloud-sandboxes/.storage-native-backend.XXXXXX")"
  python3 - \
    "$UCLOUD_STORAGE_NATIVE_CACHE_ROOT/remote-blocks" \
    "$UCLOUD_STORAGE_NATIVE_CACHE_GB" \
    "$UCLOUD_STORAGE_NATIVE_SNAPSHOT_BACKEND" \
    "$UCLOUD_STORAGE_NATIVE_S3_ENDPOINT" \
    "$UCLOUD_STORAGE_NATIVE_S3_REGION" \
    "$UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS" <<'PY' \
    | $SUDO tee "$UCLOUD_STORAGE_NATIVE_CONFIG_TMP" >/dev/null
import json
import sys

config = {{
    "cacheConfig": {{
        "cacheDir": sys.argv[1],
        "cacheSizeGB": int(sys.argv[2]),
        "cacheType": "file",
        "refillSize": 262144,
    }},
    "download": {{"enable": False}},
    "nrIoRings": 4,
    "registryFsVersion": "v2",
}}
if sys.argv[3] == "s3":
    config["ossConfig"] = {{
        "enable": True,
        "accessKeyId": "",
        "secretAccessKey": "",
        "securityToken": "",
        "credentialProcess": sys.argv[6],
        "defaultEndpoint": sys.argv[4],
        "defaultRegion": sys.argv[5],
    }}
print(json.dumps(config, sort_keys=True))
PY
  $SUDO chown root:root "$UCLOUD_STORAGE_NATIVE_CONFIG_TMP"
  $SUDO chmod 0600 "$UCLOUD_STORAGE_NATIVE_CONFIG_TMP"
  $SUDO mv -f \
    "$UCLOUD_STORAGE_NATIVE_CONFIG_TMP" "$UCLOUD_STORAGE_NATIVE_BACKEND_CONFIG"
  # AgentEnv's offline resize helper uses the C++ file cache, whose eviction
  # rules are not compatible with the daemon's shared Rust runtime cache.
  # Keep it in an isolated directory even though background download is off.
  UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP="$($SUDO mktemp "/etc/ucloud-sandboxes/.storage-native-resize-backend.XXXXXX")"
  python3 - "$UCLOUD_STORAGE_NATIVE_CACHE_ROOT/resize-blocks" <<'PY' \
    | $SUDO tee "$UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP" >/dev/null
import json
import sys

print(json.dumps({{
    "cacheConfig": {{
        "cacheDir": sys.argv[1],
        "cacheSizeGB": 1,
        "cacheType": "file",
        "refillSize": 262144,
    }},
    "download": {{"enable": False}},
    "nrIoRings": 1,
    "registryFsVersion": "v2",
}}, sort_keys=True))
PY
  $SUDO chown root:root "$UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP"
  $SUDO chmod 0600 "$UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP"
  $SUDO mv -f \
    "$UCLOUD_STORAGE_NATIVE_RESIZE_CONFIG_TMP" \
    "$UCLOUD_STORAGE_NATIVE_RESIZE_BACKEND_CONFIG"
  if [ ! -x "$UCLOUD_DIRECT_INIT_BINARY" ]; then
    for direct_init_candidate in \
      /usr/libexec/docker/docker-init \
      /usr/bin/docker-init; do
      if [ -x "$direct_init_candidate" ]; then
        UCLOUD_DIRECT_INIT_BINARY="$direct_init_candidate"
        break
      fi
    done
  fi
  if [ -z "$UCLOUD_DIRECT_INIT_BINARY" ] || [ ! -x "$UCLOUD_DIRECT_INIT_BINARY" ]; then
    echo "Direct runtime requires docker-init" >&2
    exit 1
  fi
fi
log_init_phase "direct-runtime"
detect_routed_mtu() {{
  local iface iface_mtu mtu=""
  while IFS= read -r iface; do
    [ -n "$iface" ] || continue
    [ "$iface" != lo ] || continue
    [ -r "/sys/class/net/$iface/mtu" ] || continue
    iface_mtu="$(cat "/sys/class/net/$iface/mtu")"
    if [[ "$iface_mtu" =~ ^[0-9]+$ ]] \
      && [ "$iface_mtu" -ge 576 ] \
      && {{ [ -z "$mtu" ] || [ "$iface_mtu" -lt "$mtu" ]; }}; then
      mtu="$iface_mtu"
    fi
  done < <(
    ip -o route show table main 2>/dev/null \
      | awk '{{for (i=1; i<=NF; i++) if ($i=="dev") print $(i+1)}}' \
      | sort -u
  )
  if ! [[ "${{mtu:-}}" =~ ^[0-9]+$ ]] || [ "$mtu" -lt 576 ]; then
    mtu=1420
  fi
  printf '%s\\n' "$mtu"
}}

if [ "$UCLOUD_DOCKER_MTU" -eq 0 ]; then
  UCLOUD_DOCKER_MTU="$(detect_routed_mtu)"
fi
export UCLOUD_DOCKER_DATA_ROOT UCLOUD_DOCKER_QUOTA_IMAGE_GB UCLOUD_DOCKER_MTU UCLOUD_DOCKER_MAX_CONCURRENT_DOWNLOADS UCLOUD_DOCKER_INSECURE_REGISTRIES_JSON UCLOUD_DOCKER_REGISTRY_MIRRORS_JSON
echo "Configuring Docker daemon with bridge MTU $UCLOUD_DOCKER_MTU"
$SUDO mkdir -p /etc/docker
DOCKER_DAEMON_JSON="$(mktemp)"
python3 - <<'PY' > "$DOCKER_DAEMON_JSON"
import json
import os

config = {{
    "data-root": os.environ["UCLOUD_DOCKER_DATA_ROOT"],
    "experimental": True,
    "max-concurrent-downloads": int(os.environ["UCLOUD_DOCKER_MAX_CONCURRENT_DOWNLOADS"]),
    "max-concurrent-uploads": 8,
}}
insecure_registries = json.loads(os.environ.get("UCLOUD_DOCKER_INSECURE_REGISTRIES_JSON") or "[]")
if insecure_registries:
    config["insecure-registries"] = insecure_registries
registry_mirrors = json.loads(os.environ.get("UCLOUD_DOCKER_REGISTRY_MIRRORS_JSON") or "[]")
if registry_mirrors:
    config["registry-mirrors"] = registry_mirrors
docker_mtu = int(os.environ.get("UCLOUD_DOCKER_MTU") or "0")
if docker_mtu > 0:
    config["mtu"] = docker_mtu
if int(os.environ["UCLOUD_DOCKER_QUOTA_IMAGE_GB"]) > 0:
    config["storage-driver"] = "overlay2"
    config["features"] = {{"containerd-snapshotter": False}}
print(json.dumps(config, indent=2))
PY
if [ ! -f /etc/docker/daemon.json ] || ! cmp -s "$DOCKER_DAEMON_JSON" /etc/docker/daemon.json; then
  $SUDO install -m 0644 "$DOCKER_DAEMON_JSON" /etc/docker/daemon.json
  UCLOUD_DOCKER_RESTART_NEEDED=1
else
  UCLOUD_DOCKER_RESTART_NEEDED=0
fi
rm -f "$DOCKER_DAEMON_JSON"
if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
  $SUDO systemctl daemon-reload
fi
$SUDO systemctl enable containerd.service
if ! systemctl is-active --quiet containerd.service; then
  if ! $SUDO systemctl restart containerd.service; then
    $SUDO journalctl -u containerd.service -n 80 --no-pager >&2 || true
    exit 1
  fi
fi
if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ] \
  || [ "$UCLOUD_DOCKER_RESTART_NEEDED" -eq 1 ]; then
  $SUDO dockerd --validate --config-file /etc/docker/daemon.json
fi
$SUDO systemctl enable docker
if [ "$UCLOUD_DOCKER_RESTART_NEEDED" -eq 1 ] || ! systemctl is-active --quiet docker; then
  if ! $SUDO systemctl restart docker; then
    $SUDO journalctl -u containerd.service -u docker.service -n 80 --no-pager >&2 || true
    exit 1
  fi
else
  echo "Docker daemon already configured and running"
fi
if [ "$UCLOUD_DOCKER_MTU" -gt 0 ] && ip link show docker0 >/dev/null 2>&1; then
  $SUDO ip link set docker0 mtu "$UCLOUD_DOCKER_MTU" || true
fi
$SUDO usermod -aG docker "$UCLOUD_SERVICE_USER"
log_init_phase "docker-daemon"
"""


def _render_vm_init_python_and_services(ctx: _VmInitRenderContext) -> str:
    work_dir = ctx.work_dir
    env_file = ctx.env_file
    node_service = ctx.node_service
    storage_backend_service = ctx.storage_backend_service
    storage_service = ctx.storage_service
    storage_publication_args = ctx.storage_publication_args
    telemetry_args = ctx.telemetry_args
    direct_agent_command = ctx.direct_agent_command
    node_service_user = ctx.node_service_user
    node_service_group = ctx.node_service_group
    node_service_supplementary_groups = ctx.node_service_supplementary_groups
    node_service_exec_start_pre = ctx.node_service_exec_start_pre
    node_service_wants = ctx.node_service_wants
    node_service_after = ctx.node_service_after
    node_service_requires = ctx.node_service_requires
    noded_setup = ctx.noded_setup
    noded_start = ctx.noded_start
    environment_setup = ctx.environment_setup
    environment_start = ctx.environment_start
    chunk_store_environment = ctx.chunk_store_environment
    buildkit_setup = ctx.buildkit_setup
    buildkit_service_environment = ctx.buildkit_service_environment
    memory_filesystem_prestart = ctx.memory_filesystem_prestart
    storage_runtime_root = ctx.storage_runtime_root
    standalone_rust = ctx.options.role == "sandbox" and ctx.options.direct_node_standalone_rust
    node_unit_block = (
        ""
        if standalone_rust
        else f"""echo "Writing node-agent systemd service"
$SUDO tee {shlex.quote(node_service)} >/dev/null <<NODE_SERVICE
[Unit]
Description=UCloud sandbox node agent
Wants={node_service_wants}
After={node_service_after}
Requires={node_service_requires}

[Service]
Type=simple
User={node_service_user}
Group={node_service_group}
{node_service_supplementary_groups}
EnvironmentFile={env_file}
{chunk_store_environment}
{buildkit_service_environment}
WorkingDirectory={work_dir}
{node_service_exec_start_pre}
ExecStart={direct_agent_command}
LimitNOFILE=65536
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
NODE_SERVICE
"""
    )
    node_start_block = (
        ""
        if standalone_rust
        else (
            "$SUDO systemctl reset-failed ucloud-sandbox-node.service || true\n"
            "$SUDO systemctl enable ucloud-sandbox-node.service\n"
            "$SUDO systemctl restart ucloud-sandbox-node.service\n"
        )
    )
    health_failed_unit = "ucloud-sandbox-noded.service" if standalone_rust else "ucloud-sandbox-node.service"
    return f"""
{buildkit_setup}

echo "Activating bundled sandboxes runtime"
UCLOUD_AGENT_RUNTIME_DIR="$UCLOUD_CACHED_AGENT_RUNTIME_DIR"
UCLOUD_AGENT_RUNTIME_TMP="$UCLOUD_AGENT_RUNTIME_DIR.tmp.$$"
if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
  $SUDO rm -rf "$UCLOUD_AGENT_RUNTIME_TMP"
  $SUDO install -d -m 0755 -o root -g root "$UCLOUD_AGENT_RUNTIME_TMP"
  $SUDO tar --no-same-owner --no-same-permissions \
    -xf "$UCLOUD_PREBUILT_AGENT_ARCHIVE" -C "$UCLOUD_AGENT_RUNTIME_TMP"
  test -d "$UCLOUD_AGENT_RUNTIME_TMP/site-packages/sandboxes"
  $SUDO rm -rf "$UCLOUD_AGENT_RUNTIME_DIR"
  $SUDO mv "$UCLOUD_AGENT_RUNTIME_TMP" "$UCLOUD_AGENT_RUNTIME_DIR"
fi
test -d "$UCLOUD_AGENT_RUNTIME_DIR/site-packages/sandboxes"
$SUDO install -d -m 0755 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_GROUP" "$(dirname "$UCLOUD_AGENT_BIN")"
UCLOUD_AGENT_LAUNCHER="$(mktemp)"
printf '#!/bin/sh\nexec env PYTHONPATH=%q /usr/bin/python3 -m sandboxes.cli "$@"\n' \
  "$UCLOUD_AGENT_RUNTIME_DIR/site-packages" > "$UCLOUD_AGENT_LAUNCHER"
$SUDO install -m 0755 -o "$UCLOUD_SERVICE_USER" -g "$UCLOUD_SERVICE_GROUP" "$UCLOUD_AGENT_LAUNCHER" "$UCLOUD_AGENT_BIN"
rm -f "$UCLOUD_AGENT_LAUNCHER"
UCLOUD_STORAGE_AGENT_LAUNCHER="$(mktemp)"
printf '#!/bin/sh\nexec env PYTHONPATH=%q /usr/bin/python3 -m sandboxes.storage_native_service "$@"\n' \
  "$UCLOUD_AGENT_RUNTIME_DIR/site-packages" > "$UCLOUD_STORAGE_AGENT_LAUNCHER"
$SUDO install -m 0755 -o root -g root "$UCLOUD_STORAGE_AGENT_LAUNCHER" "$UCLOUD_STORAGE_AGENT_BIN"
rm -f "$UCLOUD_STORAGE_AGENT_LAUNCHER"
if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  # The memory filesystem requires a private /run/ucloud-sandboxes. After a
  # reboot, storage-native's RuntimeDirectory would create it 0755 first and
  # its ExecStartPre would refuse it: make every boot create it 0700.
  printf 'd /run/ucloud-sandboxes 0700 root root -\\n' | $SUDO tee {RUNTIME_TMPFILES} >/dev/null
  $SUDO install -d -m 0700 -o root -g root /run/ucloud-sandboxes
  $SUDO chmod 0700 /run/ucloud-sandboxes
  UCLOUD_RAM_MEMORY_ARGS=()
  if [ "$UCLOUD_DIRECT_RAM_MEMORY_BACKING" -eq 1 ]; then
    UCLOUD_RAM_MEMORY_ARGS=(--ram-root "$UCLOUD_APPLICATION_MEMORY_ROOT" --ram-capacity-bytes "$UCLOUD_APPLICATION_MEMORY_CAPACITY_BYTES" --ram-swappable)
  fi
  $SUDO env PYTHONPATH="$UCLOUD_AGENT_RUNTIME_DIR/site-packages" /usr/bin/python3 \
    -m sandboxes.memory_filesystem \
    --mount-root "$UCLOUD_STORAGE_NATIVE_MOUNT_ROOT" \
    --hard-capacity-bytes "$UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES" "${{UCLOUD_RAM_MEMORY_ARGS[@]}}"
fi
if [ "$UCLOUD_STATIC_RUNTIME_READY" -eq 0 ]; then
  UCLOUD_STATIC_RUNTIME_RECEIPT_TMP="$($SUDO mktemp "$UCLOUD_PACKAGE_CACHE_DIR/.runtime-ready.XXXXXX")"
  printf '%s\n' \
    'schema={STATIC_RUNTIME_RECEIPT_SCHEMA}' \
    "bundle_sha256=$UCLOUD_PACKAGE_BUNDLE_SHA256" \
    "init_version=$UCLOUD_INIT_VERSION" \
    "role=$UCLOUD_NODE_ROLE" \
    "kernel_release=$(uname -r)" \
    "agent_sha256=$UCLOUD_PREBUILT_AGENT_SHA256" \
    | $SUDO tee "$UCLOUD_STATIC_RUNTIME_RECEIPT_TMP" >/dev/null
  $SUDO chown root:root "$UCLOUD_STATIC_RUNTIME_RECEIPT_TMP"
  $SUDO chmod 0444 "$UCLOUD_STATIC_RUNTIME_RECEIPT_TMP"
  $SUDO mv -f "$UCLOUD_STATIC_RUNTIME_RECEIPT_TMP" "$UCLOUD_STATIC_RUNTIME_RECEIPT"
  echo "Recorded snapshot-ready runtime $UCLOUD_PACKAGE_BUNDLE_SHA256"
fi
log_init_phase "python-package"

{environment_setup}
echo "Writing node environment"
$SUDO tee {shlex.quote(env_file)} >/dev/null <<NODE_ENV
UCLOUD_JOB_ID=$UCLOUD_JOB_ID
UCLOUD_NODE_ID=$UCLOUD_NODE_ID
UCLOUD_HEARTBEAT_URL=$UCLOUD_HEARTBEAT_URL
UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE=$UCLOUD_HEARTBEAT_BEARER_TOKEN_FILE
UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE=$UCLOUD_NODE_CONTROL_BEARER_TOKEN_FILE
UCLOUD_SERVICE_USER=$UCLOUD_SERVICE_USER
UCLOUD_SERVICE_GROUP=$UCLOUD_SERVICE_GROUP
UCLOUD_WORK_DIR=$UCLOUD_WORK_DIR
UCLOUD_STATE_DIR=$UCLOUD_STATE_DIR
UCLOUD_NODE_AGENT_HOST=$UCLOUD_NODE_AGENT_HOST
UCLOUD_NODE_AGENT_PORT=$UCLOUD_NODE_AGENT_PORT
UCLOUD_NODE_URL=$UCLOUD_NODE_URL
UCLOUD_AGENT_VERSION=$UCLOUD_AGENT_VERSION
UCLOUD_DEPLOYMENT_ID=$UCLOUD_DEPLOYMENT_ID
UCLOUD_INIT_VERSION=$UCLOUD_INIT_VERSION
UCLOUD_TELEMETRY_OTLP_ENDPOINT=$UCLOUD_TELEMETRY_OTLP_ENDPOINT
UCLOUD_TELEMETRY_CLOUD_PROVIDER=$UCLOUD_TELEMETRY_CLOUD_PROVIDER
UCLOUD_TELEMETRY_CLOUD_MACHINE_TYPE=$UCLOUD_TELEMETRY_CLOUD_MACHINE_TYPE
UCLOUD_TELEMETRY_TRACE_SAMPLE_RATIO=$UCLOUD_TELEMETRY_TRACE_SAMPLE_RATIO
UCLOUD_TELEMETRY_EXPORT_INTERVAL_MS=$UCLOUD_TELEMETRY_EXPORT_INTERVAL_MS
UCLOUD_TELEMETRY_EXPORT_TIMEOUT_MS=$UCLOUD_TELEMETRY_EXPORT_TIMEOUT_MS
UCLOUD_TELEMETRY_MAX_QUEUE_SIZE=$UCLOUD_TELEMETRY_MAX_QUEUE_SIZE
UCLOUD_TELEMETRY_MAX_EXPORT_BATCH_SIZE=$UCLOUD_TELEMETRY_MAX_EXPORT_BATCH_SIZE
UCLOUD_SSH_PORT_START=$UCLOUD_SSH_PORT_START
UCLOUD_SSH_PORT_END=$UCLOUD_SSH_PORT_END
UCLOUD_TOTAL_VCPU=$UCLOUD_TOTAL_VCPU
UCLOUD_TOTAL_MEMORY_MB=$UCLOUD_TOTAL_MEMORY_MB
UCLOUD_TOTAL_DISK_MB=$UCLOUD_TOTAL_DISK_MB
UCLOUD_DOCKER_DATA_ROOT=$UCLOUD_DOCKER_DATA_ROOT
UCLOUD_DOCKER_QUOTA_IMAGE_GB=$UCLOUD_DOCKER_QUOTA_IMAGE_GB
UCLOUD_DOCKER_MTU=$UCLOUD_DOCKER_MTU
UCLOUD_MAX_CONCURRENT_IMAGE_PULLS=$UCLOUD_MAX_CONCURRENT_IMAGE_PULLS
UCLOUD_DOCKER_QUOTA_IMAGE=$UCLOUD_DOCKER_QUOTA_IMAGE
UCLOUD_DOCKER_QUOTA_ROOT=$UCLOUD_DOCKER_QUOTA_ROOT
UCLOUD_DOCKER_INSECURE_REGISTRIES_JSON=$UCLOUD_DOCKER_INSECURE_REGISTRIES_JSON
UCLOUD_HOST_ALIASES_JSON=$UCLOUD_HOST_ALIASES_JSON
UCLOUD_NODE_ROLE=$UCLOUD_NODE_ROLE
UCLOUD_DIRECT_RUNSC=$UCLOUD_DIRECT_RUNSC
UCLOUD_DIRECT_RUNSC_COMMIT=$UCLOUD_DIRECT_RUNSC_COMMIT
UCLOUD_MANAGED_INIT=$UCLOUD_MANAGED_INIT
UCLOUD_DIRECT_INIT_BINARY=$UCLOUD_DIRECT_INIT_BINARY
UCLOUD_DIRECT_IMAGE_CACHE_ROOT=$UCLOUD_DIRECT_IMAGE_CACHE_ROOT
UCLOUD_DIRECT_WRITABLE_DISK_MB=$UCLOUD_DIRECT_WRITABLE_DISK_MB
UCLOUD_DIRECT_MAX_CONCURRENT_RESTORES=$UCLOUD_DIRECT_MAX_CONCURRENT_RESTORES
UCLOUD_DIRECT_MAX_CONCURRENT_STARTUPS=$UCLOUD_DIRECT_MAX_CONCURRENT_STARTUPS
UCLOUD_STORAGE_NATIVE_BACKEND=$UCLOUD_STORAGE_NATIVE_BACKEND
UCLOUD_STORAGE_NATIVE_BACKEND_SOCKET=$UCLOUD_STORAGE_NATIVE_BACKEND_SOCKET
UCLOUD_STORAGE_NATIVE_SERVICE_SOCKET=$UCLOUD_STORAGE_NATIVE_SERVICE_SOCKET
UCLOUD_STORAGE_NATIVE_ROOT=$UCLOUD_STORAGE_NATIVE_ROOT
UCLOUD_STORAGE_NATIVE_MOUNT_ROOT=$UCLOUD_STORAGE_NATIVE_MOUNT_ROOT
UCLOUD_STORAGE_NATIVE_CACHE_ROOT=$UCLOUD_STORAGE_NATIVE_CACHE_ROOT
UCLOUD_STORAGE_NATIVE_BACKEND_CONFIG=$UCLOUD_STORAGE_NATIVE_BACKEND_CONFIG
UCLOUD_STORAGE_NATIVE_RESIZE_BACKEND_CONFIG=$UCLOUD_STORAGE_NATIVE_RESIZE_BACKEND_CONFIG
UCLOUD_STORAGE_NATIVE_CACHE_GB=$UCLOUD_STORAGE_NATIVE_CACHE_GB
UCLOUD_STORAGE_NATIVE_POOL_LOW_WATERMARK=$UCLOUD_STORAGE_NATIVE_POOL_LOW_WATERMARK
UCLOUD_STORAGE_NATIVE_POOL_HIGH_WATERMARK=$UCLOUD_STORAGE_NATIVE_POOL_HIGH_WATERMARK
UCLOUD_STORAGE_NATIVE_MAX_UBLK_DEVICES=$UCLOUD_STORAGE_NATIVE_MAX_UBLK_DEVICES
UCLOUD_STORAGE_NATIVE_REGISTRY_URL=$UCLOUD_STORAGE_NATIVE_REGISTRY_URL
UCLOUD_STORAGE_NATIVE_REPOSITORY=$UCLOUD_STORAGE_NATIVE_REPOSITORY
UCLOUD_STORAGE_NATIVE_SNAPSHOT_BACKEND=$UCLOUD_STORAGE_NATIVE_SNAPSHOT_BACKEND
UCLOUD_STORAGE_NATIVE_S3_ENDPOINT=$UCLOUD_STORAGE_NATIVE_S3_ENDPOINT
UCLOUD_STORAGE_NATIVE_S3_BUCKET=$UCLOUD_STORAGE_NATIVE_S3_BUCKET
UCLOUD_STORAGE_NATIVE_S3_REGION=$UCLOUD_STORAGE_NATIVE_S3_REGION
UCLOUD_STORAGE_NATIVE_S3_PREFIX=$UCLOUD_STORAGE_NATIVE_S3_PREFIX
UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS=$UCLOUD_STORAGE_NATIVE_S3_CREDENTIAL_PROCESS
UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES=$UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES
UCLOUD_APPLICATION_MEMORY_ROOT=$UCLOUD_APPLICATION_MEMORY_ROOT
UCLOUD_APPLICATION_MEMORY_CAPACITY_BYTES=$UCLOUD_APPLICATION_MEMORY_CAPACITY_BYTES
NODE_ENV

if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  echo "Writing storage-native backend and service units"
  $SUDO tee {shlex.quote(storage_backend_service)} >/dev/null <<STORAGE_BACKEND_SERVICE
[Unit]
Description=UCloud storage-native ublk backend
Wants=network-online.target
After=network-online.target

[Service]
Type=simple
User=root
Group=root
RuntimeDirectory=ucloud-sandboxes/storage-native
RuntimeDirectoryMode=0700
ExecStartPre=/usr/sbin/modprobe ublk_drv
ExecStart=${{UCLOUD_STORAGE_NATIVE_BACKEND}} --socket-path ${{UCLOUD_STORAGE_NATIVE_BACKEND_SOCKET}} --global-config ${{UCLOUD_STORAGE_NATIVE_BACKEND_CONFIG}} --resize-global-config ${{UCLOUD_STORAGE_NATIVE_RESIZE_BACKEND_CONFIG}} --metrics-listen-addr "127.0.0.1:9103" --enable-pool --pool-low-watermark ${{UCLOUD_STORAGE_NATIVE_POOL_LOW_WATERMARK}} --pool-high-watermark ${{UCLOUD_STORAGE_NATIVE_POOL_HIGH_WATERMARK}} --pool-startup-prewarm true
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
STORAGE_BACKEND_SERVICE

  $SUDO tee {shlex.quote(storage_service)} >/dev/null <<STORAGE_SERVICE
[Unit]
Description=UCloud storage-native node service
Wants=network-online.target
After=network-online.target ucloud-storage-native-backend.service
Requires=ucloud-storage-native-backend.service

[Service]
Type=simple
User=root
Group=root
EnvironmentFile={env_file}
WorkingDirectory={work_dir}
{memory_filesystem_prestart}ExecStart=${{UCLOUD_STORAGE_AGENT_BIN}} --socket ${{UCLOUD_STORAGE_NATIVE_SERVICE_SOCKET}} --backend-socket ${{UCLOUD_STORAGE_NATIVE_BACKEND_SOCKET}} --backend-global-config ${{UCLOUD_STORAGE_NATIVE_BACKEND_CONFIG}} --journal ${{UCLOUD_STORAGE_NATIVE_ROOT}}/journal.sqlite --runtime-root {storage_runtime_root} --mount-root ${{UCLOUD_STORAGE_NATIVE_ROOT}}/mounts --hard-capacity-bytes ${{UCLOUD_STORAGE_NATIVE_HARD_CAPACITY_BYTES}}{storage_publication_args} --max-concurrent-publications ${{UCLOUD_STORAGE_NATIVE_MAX_CONCURRENT_PUBLICATIONS}} --max-concurrent-prepares ${{UCLOUD_STORAGE_NATIVE_MAX_CONCURRENT_PREPARES}} --snapshot-compact-after-layers {DEFAULT_STORAGE_NATIVE_COMPACT_AFTER_LAYERS} --snapshot-compact-after-bytes {DEFAULT_STORAGE_NATIVE_COMPACT_AFTER_BYTES} --device-pool-enabled --device-pool-low-watermark ${{UCLOUD_STORAGE_NATIVE_POOL_LOW_WATERMARK}} --device-pool-high-watermark ${{UCLOUD_STORAGE_NATIVE_POOL_HIGH_WATERMARK}} --max-ublk-devices ${{UCLOUD_STORAGE_NATIVE_MAX_UBLK_DEVICES}}{telemetry_args} --deployment-id ${{UCLOUD_DEPLOYMENT_ID}} --node-id ${{UCLOUD_NODE_ID}}
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
STORAGE_SERVICE
fi

{noded_setup}{node_unit_block}
$SUDO systemctl daemon-reload
{environment_start}
if [ "$UCLOUD_NODE_ROLE" = sandbox ]; then
  $SUDO systemctl reset-failed ucloud-storage-native-backend.service ucloud-storage-native.service || true
  $SUDO systemctl enable ucloud-storage-native-backend.service
  $SUDO systemctl enable ucloud-storage-native.service
  $SUDO systemctl restart ucloud-storage-native-backend.service
  $SUDO systemctl restart ucloud-storage-native.service
fi
{noded_start}{node_start_block}NODE_AGENT_READY=0
for _ in $(seq 1 100); do
  if curl -fsS "http://127.0.0.1:${{UCLOUD_NODE_AGENT_PORT}}/healthz" >/dev/null; then
    NODE_AGENT_READY=1
    break
  fi
  sleep 0.1
done
if [ "$NODE_AGENT_READY" -ne 1 ]; then
  $SUDO systemctl status {health_failed_unit} --no-pager -l || true
  echo "Node agent did not become healthy after service start" >&2
  exit 1
fi

echo "UCloud sandbox node init complete. Waiting for heartbeat readiness in the control plane."
log_init_phase "systemd-services"
"""


def render_vm_init_script(options: VmInitOptions) -> str:
    validate_vm_init_options(options)
    if options.role == "store":
        from .chunk_store_node import store_init_script
        return store_init_script(options)
    ctx = _build_vm_init_render_context(options)
    return "".join(
        (
            _render_vm_init_header_and_env(ctx),
            _render_vm_init_packages_and_runtime(ctx),
            _render_vm_init_host_and_storage(ctx),
            _render_vm_init_python_and_services(ctx),
        )
    )


def _validate_core_vm_init_options(options: VmInitOptions) -> None:
    if not options.job_id:
        raise ValueError("job id is required.")
    if not options.heartbeat_url:
        raise ValueError("heartbeat url is required.")
    if not options.package_spec:
        raise ValueError("package spec is required.")
    if options.node_agent_port < 1 or options.node_agent_port > 65535:
        raise ValueError("node agent port must be in [1, 65535].")
    if options.ssh_port_start < 1 or options.ssh_port_start > 65535:
        raise ValueError("ssh port start must be in [1, 65535].")
    if options.ssh_port_end < 1 or options.ssh_port_end > 65535:
        raise ValueError("ssh port end must be in [1, 65535].")
    if options.ssh_port_start > options.ssh_port_end:
        raise ValueError("ssh port start must be <= ssh port end.")
    if options.heartbeat_interval_seconds < 1:
        raise ValueError("heartbeat interval must be positive.")
    if options.role not in {"sandbox", "builder", "store"}:
        raise ValueError("node role must be sandbox, builder or store")
    from .chunk_store_node import validate_store_options

    validate_store_options(options)
    for name in (
        "direct_ram_memory_backing",
        "direct_pause_tier_zswap",
        "direct_node_rust_admission",
        "direct_node_standalone_rust",
    ):
        if not isinstance(getattr(options, name), bool):
            raise ValueError(f"{name} must be a boolean")
    if options.role != "sandbox" and options.direct_ram_memory_backing:
        raise ValueError("split memory backing is only supported by sandbox workers")
    grant = options.direct_workspace_initial_grant_mb
    if isinstance(grant, bool) or not isinstance(grant, int) or (grant and grant < 512):
        raise ValueError("direct_workspace_initial_grant_mb must be 0 or at least 512")


def _validate_sandbox_role_storage_options(options: VmInitOptions) -> None:
    if options.storage_native_snapshot_backend not in {"registry", "s3"}:
        raise ValueError("storage-native snapshot backend must be registry or s3")
    if options.storage_native_snapshot_backend == "s3":
        if not re.fullmatch(r"https?://[^\s]+", options.storage_native_s3_endpoint):
            raise ValueError("storage-native S3 endpoint must be HTTP(S)")
        if (
            not options.storage_native_s3_bucket
            or "/" in options.storage_native_s3_bucket
            or not options.storage_native_s3_region
            or not options.storage_native_s3_prefix.strip("/")
        ):
            raise ValueError(
                "storage-native S3 bucket, region, and prefix are required"
            )
        if (
            not options.storage_native_s3_access_key_id
            or not options.storage_native_s3_secret_access_key
        ):
            raise ValueError("storage-native S3 credentials are required")
    if (
        not options.storage_native_repository
        or options.storage_native_repository.startswith("/")
        or options.storage_native_repository.endswith("/")
        or not re.fullmatch(
            r"[a-z0-9]+(?:[._/-][a-z0-9]+)*",
            options.storage_native_repository,
        )
    ):
        raise ValueError("invalid storage-native repository")
    if options.storage_native_cache_gb < 1:
        raise ValueError("storage-native cache size must be positive.")
    if options.storage_native_pool_low_watermark < 0:
        raise ValueError("storage-native pool low watermark cannot be negative.")
    if options.storage_native_pool_high_watermark < 1:
        raise ValueError("storage-native pool high watermark must be positive.")
    if (
        options.storage_native_pool_low_watermark
        > options.storage_native_pool_high_watermark
    ):
        raise ValueError(
            "storage-native pool low watermark cannot exceed high watermark."
        )
    if options.storage_native_max_ublk_devices < 0:
        raise ValueError("storage-native maximum ublk devices cannot be negative.")
    if (
        options.storage_native_max_ublk_devices > 0
        and options.storage_native_pool_high_watermark
        > options.storage_native_max_ublk_devices
    ):
        raise ValueError(
            "storage-native pool high watermark cannot exceed maximum ublk devices."
        )
    if options.storage_native_max_concurrent_publications < 1:
        raise ValueError(
            "storage-native publication concurrency must be positive."
        )
    if (
        options.storage_native_max_concurrent_prepares < 0
        or options.storage_native_prepare_concurrency() < 1
    ):
        raise ValueError("storage-native prepare concurrency must be positive.")


def _validate_sandbox_role_options(options: VmInitOptions) -> None:
    if options.storage_native_snapshot_backend != "registry":
        raise ValueError(
            "split memory backing requires registry checkpoint publication; "
            "S3 split checkpoints are unsupported"
        )
    if not re.fullmatch(r"[0-9a-f]{40}", options.direct_runsc_commit):
        raise ValueError(
            "direct runtime requires an exact 40-character runsc commit"
        )
    if options.direct_network not in {"none", "sandbox"}:
        raise ValueError(
            "direct runtime network must be either 'none' or 'sandbox'."
        )
    from .relay_network import parse_network_relays

    parse_network_relays(options.network_relays or {})
    if options.network_relays and options.direct_network != "sandbox":
        raise ValueError("network relays require sandbox networking")
    for endpoint in options.direct_network_allow_tcp:
        DirectNetworkTcpEgress.parse(endpoint)
    if options.direct_network == "none" and options.direct_network_allow_tcp:
        raise ValueError("direct network TCP egress requires sandbox networking.")
    if options.docker_quota_image_gb < 1:
        raise ValueError(
            "direct runtime requires bounded Docker image infrastructure."
        )
    if not re.fullmatch(r"https?://[^/\s]+", options.storage_native_registry_url):
        raise ValueError(
            "direct runtime requires an HTTP(S) storage-native Registry origin"
        )
    _validate_sandbox_role_storage_options(options)
    if options.direct_disk_headroom_mb < 1:
        raise ValueError("direct runtime disk headroom must be positive.")
    guaranteed_mb = (
        int(options.total_resources.disk_mb)
        - options.docker_quota_image_gb * 1024
        - options.swap_gb * 1024
        - options.storage_native_cache_gb * 1024
        - options.direct_disk_headroom_mb
    )
    if guaranteed_mb < 1:
        raise ValueError(
            "direct runtime physical disk cannot guarantee Docker, swap, "
            "cache, headroom, and one writable MiB"
        )
    if options.direct_max_concurrent_startups < 1:
        raise ValueError("direct max concurrent startups must be positive.")
    if options.direct_max_concurrent_restores < 1:
        raise ValueError("direct max concurrent restores must be positive.")


def _validate_vm_init_limits_and_strings(options: VmInitOptions) -> None:
    if options.docker_quota_image_gb < 0:
        raise ValueError("docker quota image size cannot be negative.")
    if options.swap_gb < 0:
        raise ValueError("swap size cannot be negative.")
    if options.max_concurrent_image_pulls < 1:
        raise ValueError("max concurrent image pulls must be positive.")
    if (
        type(options.max_finishing_image_builds) is not int
        or not 0 <= options.max_finishing_image_builds <= 2
    ):
        raise ValueError(
            "max finishing image builds must be an integer between 0 and 2."
        )
    if (
        type(options.build_execution_timeout_seconds) not in {int, float}
        or not math.isfinite(options.build_execution_timeout_seconds)
        or options.build_execution_timeout_seconds <= 0
    ):
        raise ValueError("build execution timeout must be positive and finite.")
    _validate_service_user(options.service_user)
    for value_name, value in {
        "job id": options.job_id,
        "heartbeat url": options.heartbeat_url,
        "heartbeat bearer token file": options.heartbeat_bearer_token_file,
        "heartbeat bearer token": options.heartbeat_bearer_token,
        "node control bearer token file": options.node_control_bearer_token_file,
        "node control bearer token": options.node_control_bearer_token,
        "service user": options.service_user,
        "node id": options.node_id,
        "node agent host": options.node_agent_host,
        "deployment id": options.deployment_id,
        "work dir": options.work_dir,
        "state dir": options.state_dir,
        "package spec": options.package_spec,
        "package sha256": options.package_sha256,
        "storage-native registry URL": options.storage_native_registry_url,
        "storage-native repository": options.storage_native_repository,
        "storage-native snapshot backend": options.storage_native_snapshot_backend,
        "storage-native S3 endpoint": options.storage_native_s3_endpoint,
        "storage-native S3 bucket": options.storage_native_s3_bucket,
        "storage-native S3 region": options.storage_native_s3_region,
        "storage-native S3 prefix": options.storage_native_s3_prefix,
    }.items():
        _reject_newline(value_name, value)
    if not options.package_sha256:
        raise ValueError("package sha256 is required.")
    if len(options.package_sha256) != 64 or any(
        character not in "0123456789abcdef" for character in options.package_sha256
    ):
        raise ValueError("package sha256 must be a lowercase SHA-256 digest.")
    for name, value in (
        ("deployment id", options.deployment_id),
        ("heartbeat bearer token file", options.heartbeat_bearer_token_file),
        ("heartbeat bearer token", options.heartbeat_bearer_token),
        ("node control bearer token file", options.node_control_bearer_token_file),
        ("node control bearer token", options.node_control_bearer_token),
    ):
        if not value.strip():
            raise ValueError(f"{name} is required")


def _validate_vm_init_lists_and_buildx(options: VmInitOptions) -> None:
    for registry in options.docker_insecure_registries:
        if not registry.strip():
            raise ValueError("docker insecure registry cannot be empty.")
        _reject_newline("docker insecure registry", registry)
    for alias in options.host_aliases:
        if not alias.strip():
            raise ValueError("host alias cannot be empty.")
        _reject_newline("host alias", alias)
        if alias.count("=") != 1:
            raise ValueError("host alias must use HOST=ADDRESS.")
        host, address = alias.split("=", 1)
        if not host or not address:
            raise ValueError("host alias must use HOST=ADDRESS.")
        if any(ch.isspace() for ch in host + address):
            raise ValueError("host alias cannot contain whitespace.")
    for key, value in (options.labels or {}).items():
        _reject_newline("label key", key)
        _reject_newline("label value", value)
        if "=" in key:
            raise ValueError("label keys cannot contain '='.")
    _reject_newline("buildx cache ref", options.buildx_cache_ref)
    if options.buildx_cache_ref and options.role != "builder":
        raise ValueError("buildx_cache_ref requires the builder role")
    _reject_newline("buildx cache registry URL", options.buildx_cache_registry_url)
    if options.buildx_cache_registry_url:
        cache_url = urlsplit(options.buildx_cache_registry_url)
        if (
            not options.buildx_cache_ref
            or cache_url.scheme not in {"http", "https"}
            or not cache_url.hostname
            or cache_url.username is not None
            or cache_url.password is not None
            or cache_url.path not in {"", "/"}
            or cache_url.query
            or cache_url.fragment
            or any(c.isspace() for c in cache_url.netloc)
        ):
            raise ValueError(
                "buildx cache registry URL requires a cache ref and an HTTP(S) registry authority"
            )
        if options.buildx_cache_ref.split("/", 1)[0] != cache_url.netloc:
            raise ValueError(
                "buildx cache registry URL must match the cache ref registry"
            )
    for key in options.init_authorized_keys:
        if not key.strip():
            raise ValueError("init authorized keys cannot contain empty keys.")
        _reject_newline("init authorized key", key)
        if "\0" in key:
            raise ValueError("init authorized key cannot contain NUL.")


def validate_vm_init_options(options: VmInitOptions) -> None:
    from .environment_bootstrap import validate as validate_environment_bootstrap

    validate_environment_bootstrap(options)
    _validate_core_vm_init_options(options)
    if options.role == "sandbox":
        _validate_sandbox_role_options(options)
    _validate_vm_init_limits_and_strings(options)
    _validate_vm_init_lists_and_buildx(options)


def ssh_init_command(
    ssh_command: str,
    *,
    private_key_file: str | None = None,
    known_hosts_file: str | None = None,
) -> tuple[str, ...]:
    return (
        *ssh_command_with_options(
            ssh_command,
            private_key_file=private_key_file,
            known_hosts_file=known_hosts_file,
        ),
        "bash",
        "-s",
    )


def ssh_remote_command(
    ssh_command: str,
    remote_command: str,
    *,
    private_key_file: str | None = None,
    known_hosts_file: str | None = None,
) -> tuple[str, ...]:
    if not remote_command:
        raise ValueError("remote command is required.")
    return (
        *ssh_command_with_options(
            ssh_command,
            private_key_file=private_key_file,
            known_hosts_file=known_hosts_file,
        ),
        remote_command,
    )


def ssh_command_with_options(
    ssh_command: str,
    *,
    private_key_file: str | None = None,
    known_hosts_file: str | None = None,
) -> tuple[str, ...]:
    argv = tuple(shlex.split(ssh_command))
    if not argv:
        raise ValueError("SSH command is empty.")
    if argv[0] != "ssh":
        raise ValueError(f"Expected ssh command, got: {argv[0]}")
    private_key_args: tuple[str, ...] = ()
    if private_key_file:
        _reject_newline("private key file", private_key_file)
        private_key_args = ("-i", private_key_file)
    known_hosts_args: tuple[str, ...] = ()
    if known_hosts_file:
        _reject_newline("known hosts file", known_hosts_file)
        known_hosts_args = ("-o", f"UserKnownHostsFile={known_hosts_file}")
    return (
        argv[0],
        *DEFAULT_SSH_OPTIONS,
        *known_hosts_args,
        *private_key_args,
        *argv[1:],
    )


def run_init_over_ssh(
    ssh_command: str,
    script: str,
    *,
    timeout_seconds: int | None = None,
    private_key_file: str | None = None,
    known_hosts_file: str | None = None,
) -> VmInitRunResult:
    command = ssh_init_command(
        ssh_command,
        private_key_file=private_key_file,
        known_hosts_file=known_hosts_file,
    )
    completed = subprocess.run(
        command,
        input=script,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
        timeout=timeout_seconds,
    )
    output = completed.stdout or ""
    if output:
        print(output, end="" if output.endswith("\n") else "\n", file=sys.stderr)
    phases, total_duration_ms = parse_vm_init_phases(output)
    return VmInitRunResult(
        command=command,
        returncode=completed.returncode,
        phase_durations_ms=tuple(phases.items()),
        total_duration_ms=total_duration_ms,
    )


_INIT_PHASE_PATTERN = re.compile(
    r"^UCLOUD_INIT_PHASE name=([a-z0-9-]+) duration_ms=([0-9]+) total_ms=([0-9]+)$"
)


def parse_vm_init_phases(output: str) -> tuple[dict[str, int], int | None]:
    phases: dict[str, int] = {}
    total_duration_ms: int | None = None
    for line in output.splitlines():
        match = _INIT_PHASE_PATTERN.fullmatch(line.strip())
        if match is None:
            continue
        phases[match.group(1)] = int(match.group(2))
        total_duration_ms = int(match.group(3))
    return phases, total_duration_ms


def local_package_spec_path(package_spec: str) -> Path:
    path = Path(package_spec).expanduser()
    if not path.is_file():
        raise ValueError("node package spec must be a local bundle path")
    return path


def local_package_sha256(path: Path) -> str:
    sidecar = Path(f"{path}.sha256")
    if (
        sidecar.is_file()
        and sidecar.stat().st_size <= 256
        and sidecar.stat().st_mtime_ns >= path.stat().st_mtime_ns
    ):
        candidate = sidecar.read_text(encoding="ascii").strip().split()[0]
        if len(candidate) == 64 and all(
            character in "0123456789abcdef" for character in candidate
        ):
            return candidate
    stat = path.stat()
    return _cached_file_sha256(str(path.resolve()), stat.st_size, stat.st_mtime_ns)


@lru_cache(maxsize=16)
def _cached_file_sha256(path: str, size: int, mtime_ns: int) -> str:
    del size, mtime_ns
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def remote_package_spec_for_local_path(
    options: VmInitOptions,
    local_path: Path,
    *,
    package_sha256: str = "",
    remote_package_dir: str = DEFAULT_REMOTE_PACKAGE_DIR,
) -> str:
    del options
    _reject_newline("remote package dir", remote_package_dir)
    remote_dir = _clean_posix_path(remote_package_dir)
    digest = package_sha256 or local_package_sha256(local_path)
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("package sha256 must be a lowercase SHA-256 digest.")
    return str(PurePosixPath(remote_dir) / digest / DEFAULT_REMOTE_PACKAGE_FILENAME)


def static_runtime_receipt_for_remote_package(
    remote_package: str,
    *,
    role: str,
    init_version: str = DEFAULT_INIT_VERSION,
) -> str:
    remote_path = _clean_posix_path(remote_package)
    if role not in {"sandbox", "builder", "store"}:
        raise ValueError("node role must be sandbox, builder or store")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", init_version):
        raise ValueError("init version is unsafe for a runtime receipt path")
    return str(
        PurePosixPath(remote_path).parent / f"runtime-ready-v{init_version}-{role}"
    )


def stage_vm_init_package_over_ssh(
    ssh_command: str,
    options: VmInitOptions,
    *,
    timeout_seconds: int | None = None,
    private_key_file: str | None = None,
    known_hosts_file: str | None = None,
    remote_package_dir: str = DEFAULT_REMOTE_PACKAGE_DIR,
    startup_probe_seconds: int = 0,
) -> VmInitPackageStageResult:
    local_path = local_package_spec_path(options.package_spec)
    package_size = local_path.stat().st_size
    package_sha256 = local_package_sha256(local_path)
    remote_path = remote_package_spec_for_local_path(
        options,
        local_path,
        package_sha256=package_sha256,
        remote_package_dir=remote_package_dir,
    )
    remote_parent = str(PurePosixPath(remote_path).parent)
    remote_marker = f"{remote_path}.sha256"
    remote_temporary = f"{remote_path}.tmp"
    remote_marker_temporary = f"{remote_marker}.tmp"
    runtime_receipt = static_runtime_receipt_for_remote_package(
        remote_path,
        role=options.role,
    )
    quoted_parent = shlex.quote(remote_parent)
    quoted_path = shlex.quote(remote_path)
    quoted_marker = shlex.quote(remote_marker)
    quoted_temporary = shlex.quote(remote_temporary)
    quoted_marker_temporary = shlex.quote(remote_marker_temporary)
    quoted_receipt = shlex.quote(runtime_receipt)
    receipt_lines = (
        f"schema={STATIC_RUNTIME_RECEIPT_SCHEMA}",
        f"bundle_sha256={package_sha256}",
        f"init_version={DEFAULT_INIT_VERSION}",
        f"role={options.role}",
    )
    receipt_probe = " && ".join(
        f"grep -Fx -- {shlex.quote(line)} {quoted_receipt} >/dev/null"
        for line in receipt_lines
    )
    probe_command = (
        f"(test -f {quoted_receipt} && "
        f'test "$(stat -c %u:%a {quoted_receipt})" = 0:444 && '
        f"{receipt_probe} && "
        f'test "$(awk -F= \'$1 == "kernel_release" {{print substr($0, 16); exit}}\' '
        f'{quoted_receipt})" = "$(uname -r)") || '
        f"(test -f {quoted_path} && "
        f'test "$(stat -c %u:%a {quoted_path})" = 0:444 && '
        f'test "$(stat -c %s {quoted_path})" = {package_size} && '
        f'test "$(cat {quoted_marker} 2>/dev/null)" = {package_sha256})'
    )
    probe_argv = ssh_remote_command(
        ssh_command,
        probe_command,
        private_key_file=private_key_file,
        known_hosts_file=known_hosts_file,
    )
    probe_deadline = time.monotonic() + max(0, startup_probe_seconds)
    while True:
        probe = subprocess.run(
            probe_argv,
            check=False,
            timeout=timeout_seconds,
        )
        if probe.returncode != 255:
            break
        retry_in = min(1.0, max(0.0, probe_deadline - time.monotonic()))
        if retry_in <= 0:
            break
        time.sleep(retry_in)
    if probe.returncode == 0:
        return VmInitPackageStageResult(
            local_path=local_path,
            remote_path=remote_path,
            command=probe_argv,
            returncode=0,
            package_sha256=package_sha256,
            reused=True,
        )
    if probe.returncode == 255:
        return VmInitPackageStageResult(
            local_path=local_path,
            remote_path=remote_path,
            command=probe_argv,
            returncode=255,
            package_sha256=package_sha256,
        )
    remote_command = (
        'if [ "$(id -u)" -eq 0 ]; then STAGE_SUDO=""; '
        "else STAGE_SUDO=sudo; fi; "
        f"$STAGE_SUDO install -d -m 0755 -o root -g root {quoted_parent} && "
        f"$STAGE_SUDO rm -f {quoted_temporary} {quoted_marker_temporary} && "
        f"$STAGE_SUDO tee {quoted_temporary} >/dev/null && "
        f'test "$($STAGE_SUDO stat -c %s {quoted_temporary})" = {package_size} && '
        f"$STAGE_SUDO chown root:root {quoted_temporary} && "
        f"$STAGE_SUDO chmod 0444 {quoted_temporary} && "
        f"$STAGE_SUDO mv {quoted_temporary} {quoted_path} && "
        f"printf '%s\\n' {package_sha256} | "
        f"$STAGE_SUDO tee {quoted_marker_temporary} >/dev/null && "
        f"$STAGE_SUDO chown root:root {quoted_marker_temporary} && "
        f"$STAGE_SUDO chmod 0444 {quoted_marker_temporary} && "
        f"$STAGE_SUDO mv {quoted_marker_temporary} {quoted_marker}"
    )
    command = ssh_remote_command(
        ssh_command,
        remote_command,
        private_key_file=private_key_file,
        known_hosts_file=known_hosts_file,
    )
    # Runtime bundles are large enough that concurrent bootstrap workers must
    # not each retain a complete copy in controller memory.
    with local_path.open("rb") as source:
        completed = subprocess.run(
            command,
            stdin=source,
            check=False,
            timeout=timeout_seconds,
        )
    return VmInitPackageStageResult(
        local_path=local_path,
        remote_path=remote_path,
        command=command,
        returncode=completed.returncode,
        package_sha256=package_sha256,
    )


def _clean_posix_path(value: str) -> str:
    if not value.startswith("/"):
        raise ValueError("work dir must be an absolute path.")
    normalized = str(PurePosixPath(value))
    if normalized == "/":
        raise ValueError("work dir cannot be '/'.")
    return normalized


def _reject_newline(name: str, value: str) -> None:
    if "\n" in value or "\r" in value:
        raise ValueError(f"{name} cannot contain newlines.")


def _validate_service_user(value: str) -> None:
    if not value:
        raise ValueError("service user is required.")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,31}", value):
        raise ValueError("service user must be a safe local account name.")
