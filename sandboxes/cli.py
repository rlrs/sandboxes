from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
import json
import os
from pathlib import Path, PurePosixPath
import socket
import ssl
import subprocess
import sys
import threading
from threading import Event, Lock, local
import time
from typing import Any, Callable
from urllib.error import HTTPError as HTTPError
from urllib.parse import quote, urlparse
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener
from uuid import uuid4

from opentelemetry.propagate import inject

from .gvisor_distribution import distribution_files

from .agent import default_node_id, detect_job_id, fetch_node_agent_heartbeat
from .autoscaler import (
    AutoscalerPorts,
    CREATE_QUOTA_BACKOFF as CREATE_QUOTA_BACKOFF,
    ProviderObservation as _ProviderObservation,
    apply_prepared_provider_operations as apply_prepared_provider_operations,
    apply_route_reservations_to_heartbeats as apply_route_reservations_to_heartbeats,
    apply_route_reservations_to_nodes as apply_route_reservations_to_nodes,
    apply_soft_drain as _autoscaler_apply_soft_drain,
    build_activity_sandbox_warm_resources as build_activity_sandbox_warm_resources,
    builder_pool_nodes as builder_pool_nodes,
    delete_stuck_starts as _autoscaler_delete_stuck_starts,
    demand_with_build_warm_resources as demand_with_build_warm_resources,
    is_managed_compute_instance as is_managed_compute_instance,
    observe_provider_nodes as _autoscaler_observe_provider_nodes,
    partition_storage_native_detachable_stop_job_ids as partition_storage_native_detachable_stop_job_ids,
    probe_nodes as _autoscaler_probe_nodes,
    probe_unreachable_node as _autoscaler_probe_unreachable_node,
    quarantine_unverified_guests as _autoscaler_quarantine_unverified_guests,
    quota_blocked_roles as quota_blocked_roles,
    replay_pending_deletes as _autoscaler_replay_pending_deletes,
    run_reconcile_cycle as _autoscaler_run_reconcile_cycle,
    sandbox_pool_nodes as sandbox_pool_nodes,
    sandbox_route_reservations as sandbox_route_reservations,
    should_include_job as should_include_job,
)
from .autoscaler_state import (
    AutoscalerStateError,
    AutoscalerProcessLock,
    AutoscalerStateStore,
)
from .bootstrap import (
    VmBootstrapIntent,
    VmBootstrapRecord,
    mark_bootstrap_attempt,
    mark_bootstrap_failure,
    mark_bootstrap_success,
)
from .config import DeploymentConfig
from .control_state import (
    ControlStateStore,
)
from .control_plane import build_server
from .heartbeat_sender import DEFAULT_HEARTBEAT_INTERVAL_SECONDS, HeartbeatSenderConfig
from .deployment import (
    AGENT_VERSION_LABEL,
    BUILDER_LABEL,
    DEFAULT_INIT_VERSION,
    DEPLOYMENT_LABEL,
    GATEWAY_LABEL,
    INIT_VERSION_LABEL,
    NODE_LABEL,
    package_version,
)
from .deploy import (
    AllInOneDeployPlan,
    DEFAULT_INSTALL_ROOT,
    read_remote_text_over_ssh,
    render_remote_deploy_script,
    run_remote_script_over_ssh,
    stage_file_over_ssh,
)
from .gateway.registry_refs import release_registry_route_references
from .images import DEFAULT_MAX_ACTIVE_IMAGE_BUILDS, DockerImageRuntime, ImageRecord, ImageStore
from .managed_registry import (
    RegistryClient,
    RegistryRequestError,
    RegistryUsageGenerationChanged,
    RegistryUsageStore,
    apply_registry_usage,
    execute_registry_prune,
    list_registry_tags,
    registry_host_from_image_ref,
    registry_repository_tag_from_image_ref,
    registry_prune_plan,
    select_prune_candidates,
    RegistryTag,
)
from .registry_disk import (
    RegistryDiskMonitor,
    RegistryDiskUsage,
    record_image_evictions,
    record_registry_prune,
    registry_disk_usage,
)
from .registry_retention import (
    ENVIRONMENT_REASON,
    SNAPSHOT_REASON,
    EnvironmentBlobIndex,
    ImageEnvironmentIndex,
    ManagedImage,
    ReferenceRetentionDecision,
    RegistryTagClock,
    environment_live_identities,
    hold_unrecorded_conversions,
    execute_reference_prune,
    image_is_referenced,
    list_repository_tags,
    managed_images,
    manifest_blob_sizes,
    manifest_layer_bytes,
    routing_image_identities,
    select_lru_evictions,
    select_unreferenced,
    snapshot_live_identities,
    still_unreferenced_environment,
)
from .metrics import (
    MetricsStore,
    record_autoscaler_cycle,
    record_vm_init_attempt,
    record_vm_observed,
    record_vm_submitted,
)
from .relay_lifecycle import RelayLifecycleDispatcher
from .model_relay import (
    RelayRequest,
    create_model_relay_app,
)
from .models import (
    NodeHeartbeat,
    ResourceQuantity,
    SandboxDemand,
    SandboxNode,
    ScalePolicy,
    ProviderInstance,
    utc_now,
)
from .providers.base import (
    ComputeProvider,
    InstanceCreateIntent,
    ProviderError,
)
from .providers.loader import load_external_provider
from .providers.ucloud import (
    UCloudSettings,
    bootstrap_access_from_payload,
    instance_from_payload,
)
from .providers.ucloud.composition import (
    provider_from_configuration as ucloud_provider_from_configuration,
)
from .networking import (
    stable_hostname,
)
from .registry import (
    heartbeat_to_dict,
)
from .routing import (
    open_routing_store,
    cold_offload_fence,
    ProgramRequestState,
    RoutingStore,
    SandboxRoute,
    sandbox_demand_from_routing_state,
)
from .stuck_starts import StuckStart
from .telemetry import Telemetry, TelemetrySettings
from .providers.ucloud.api import (
    SessionStore,
    UCloudClient,
    UCloudError,
)
from .vm_init import (
    DEFAULT_MAX_CONCURRENT_IMAGE_PULLS,
    DEFAULT_MANAGED_INIT,
    DEFAULT_STORAGE_NATIVE_MAX_UBLK_DEVICES,
    VmInitOptions,
    render_vm_init_script,
    run_init_over_ssh,
    stage_vm_init_package_over_ssh,
    vm_runtime_profile,
)
from .providers.ucloud.payloads import (
    DEFAULT_PUBLIC_LINK_PORT,
    DEFAULT_GATEWAY_VM_PRODUCT_ID,
    DEFAULT_VM_APPLICATION_NAME,
    DEFAULT_VM_APPLICATION_VERSION,
    DEFAULT_VM_DISK_GB,
    DEFAULT_VM_PRODUCT_CATEGORY,
    DEFAULT_VM_PRODUCT_ID,
    DEFAULT_VM_PRODUCT_PROVIDER,
    VmApplicationRef,
    VmFileMount,
    VmProductRef,
    VmSubmissionOptions,
    VmTimeAllocation,
    PrivateNetworkAttachment,
    PublicLinkAttachment,
    apply_private_network_attachment,
    apply_public_link_attachment,
)


_MAX_CONTROL_RESPONSE_BYTES = 1024 * 1024
_DISABLED_AUTOSCALER_TELEMETRY = Telemetry.disabled("autoscaler")


def ucloud_settings(
    config: DeploymentConfig,
    session_file: Path | None = None,
) -> UCloudSettings:
    settings = UCloudSettings.from_provider(config.provider)
    configured_session = (
        settings.session_file
        if "session_file" in config.provider.settings
        else str(config.session_file())
    )
    return replace(
        settings,
        session_file=str(session_file or configured_session),
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (
        OSError,
        ValueError,
        ProviderError,
        UCloudError,
        AutoscalerStateError,
    ) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sandboxes",
        description=(
            "Autoscale direct gVisor sandbox nodes through a compute provider."
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {package_version()}",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    sample = subparsers.add_parser("sample-config", help="Print a sample JSON config.")
    sample.set_defaults(func=cmd_sample_config)

    inspect_job = subparsers.add_parser(
        "inspect-job", help="Inspect one UCloud VM job."
    )
    add_config_args(inspect_job)
    add_session_arg(inspect_job)
    inspect_job.add_argument("job_id")
    inspect_job.add_argument(
        "--output", choices=("text", "json"), default="text", help="Output format."
    )
    inspect_job.set_defaults(func=cmd_inspect_job)

    from .environment_config import DEFAULT_DEVICE_BUDGET_PERCENT, add_environment_registry_args

    environment_key = subparsers.add_parser("provision-environment-key", help="Provision or recover an owned immutable image producer key.")
    environment_key.add_argument("--directory", type=Path, required=True)
    environment_key.set_defaults(func=cmd_provision_environment_key)

    environment_io = subparsers.add_parser(
        "serve-environment-io", help="Run the optional nodewide authenticated immutable image backend.",
    )
    environment_io.add_argument("--root", type=Path, required=True)
    environment_io.add_argument("--socket", type=Path, required=True)
    environment_io.add_argument("--cache-bytes", type=int, default=1024 ** 3)
    # Accepted and ignored for one release: units rendered by 0.10.0 may pass
    # them, and the backend now always loads on demand.
    environment_io.add_argument("--disable-prefetch", action="store_true", help=argparse.SUPPRESS)
    environment_io.add_argument("--shared-traces", action="store_true", help=argparse.SUPPRESS)
    environment_io.add_argument("--chunk-index-url", default="", help="ucloud-chunk-index, for RAFS components")
    environment_io.add_argument("--chunk-index-token-file", type=Path)
    environment_io.add_argument("--chunk-concurrent-misses", type=int, default=32)
    environment_io.add_argument("--attach-concurrency", type=int, default=1, help="concurrent component attaches")
    environment_io.add_argument("--chunk-store-url", default="",
                                help="read RAFS images only from this store node, with the index read token")
    environment_io.add_argument("--nydusd", default="", help="serve RAFS images with this nydusd (C2.1)")
    environment_io.add_argument("--nydusd-sha256", default="", help="the nydusd binary's pinned sha256")
    add_environment_registry_args(environment_io)
    environment_io.set_defaults(func=cmd_serve_environment_io)
    from .chunk_convert import add_commands as add_chunk_store_commands
    add_chunk_store_commands(subparsers)
    from .chunk_migrate import add_commands as add_chunk_migrate_commands
    add_chunk_migrate_commands(subparsers)
    from .sandbox_build import add_commands as add_sandbox_build_commands
    add_sandbox_build_commands(subparsers)
    from .image_index_cli import add_commands as add_image_index_commands
    add_image_index_commands(subparsers)

    toolkit_register = subparsers.add_parser(
        "toolkit-register",
        help="Point a toolkit name:tag at a published toolkit image's signed root (docs/images.md).",
    )
    add_config_args(toolkit_register)
    toolkit_register.add_argument("--name", required=True)
    toolkit_register.add_argument("--tag", required=True)
    toolkit_register.add_argument("--image-ref", required=True,
                                  help="The toolkit image, published with publish-environment "
                                       "--environment-allow-path opt/ucloud/toolkits/<name>.")
    toolkit_register.set_defaults(func=cmd_toolkit_register)
    toolkit_list = subparsers.add_parser("toolkit-list", help="List registered toolkits.")
    add_config_args(toolkit_list)
    toolkit_list.set_defaults(func=cmd_toolkit_list)

    publish_environment = subparsers.add_parser(
        "publish-environment", help="Publish a fresh allowlisted immutable artifact for an existing OCI image.",
    )
    publish_environment.add_argument("--image-ref", required=True)
    publish_environment.add_argument("--state-root", type=Path, required=True)
    publish_environment.add_argument("--docker-binary", default="docker")
    publish_environment.add_argument("--environment-signing-key", type=Path, required=True)
    publish_environment.add_argument("--environment-allow-path", action="append", default=[])
    publish_environment.add_argument("--environment-preserve-mtimes", action="store_true")
    add_environment_registry_args(publish_environment)
    publish_environment.set_defaults(func=cmd_publish_environment)

    serve = subparsers.add_parser(
        "serve-control-plane",
        help="Run the gateway/control-plane service.",
    )
    add_config_args(serve)
    serve.add_argument("--host", default="0.0.0.0", help="Bind host.")
    serve.add_argument("--placement-worker", action="store_true", help="Run the private durable placement executor.")
    serve.add_argument("--check-placement-enabled", action="store_true", help=argparse.SUPPRESS)
    add_environment_registry_args(serve)
    serve.set_defaults(func=cmd_serve_control_plane)

    direct_node_agent = subparsers.add_parser(
        "serve-direct-node-agent",
        help="Run the direct-runsc sandbox node daemon.",
    )
    direct_node_agent.add_argument("--deployment-id", required=True)
    direct_node_agent.add_argument("--host", default="127.0.0.1")
    direct_node_agent.add_argument("--port", type=int, default=8090)
    direct_node_agent.add_argument(
        "--unix-socket", type=Path,
        help="serve on this Unix socket behind runtime/noded, which owns the port, the registry, "
             "creates, execs and the pause tier (without it, serve --host/--port alone, for tests)",
    )
    direct_node_agent.add_argument(
        "--rust-admission", action="store_true",
        help="node admission moves to runtime/noded; for now, say hello on its internal socket "
             "and read its resident samples instead of sampling",
    )
    direct_node_agent.add_argument("--job-id")
    direct_node_agent.add_argument("--node-id")
    direct_node_agent.add_argument("--node-url")
    add_node_version_args(direct_node_agent)
    add_resource_args(direct_node_agent)
    direct_node_agent.add_argument("--state-root", type=Path, required=True)
    direct_node_agent.add_argument(
        "--image-cache-root",
        type=Path,
        help=(
            "Node-local directory for disposable materialized image rootfses. "
            "Defaults to <state-root>/image-cache."
        ),
    )
    direct_node_agent.add_argument("--image-file", type=Path, required=True)
    direct_node_agent.add_argument("--volume-mount-root", type=Path, required=True)
    direct_node_agent.add_argument(
        "--storage-native-socket",
        type=Path,
        required=True,
        help="Root-only storage-native node service socket.",
    )
    direct_node_agent.add_argument("--memory-backing-hard-capacity-bytes", type=int, required=True,
                                   help="The XFS project-quota memory backing's physical disk budget.")
    direct_node_agent.add_argument("--application-memory-root", type=Path,
                                   help="Qualified nodewide noswap tmpfs for active application memory.")
    direct_node_agent.add_argument(
        "--reflink-memory-restore", action="store_true",
        help="Use the qualified file-backed reflink restore capability with split checkpoints.",
    )
    direct_node_agent.add_argument(
        "--workspace-initial-grant-mb", type=int, default=0,
        help="Format split workspaces at this size and grow them online toward disk_mb (0: full size).",
    )
    direct_node_agent.add_argument("--checkpoint-registry-url", default="")
    direct_node_agent.add_argument("--checkpoint-registry-repository", default="")
    add_environment_registry_args(direct_node_agent)
    direct_node_agent.add_argument("--environment-backend-socket", type=Path)
    direct_node_agent.add_argument("--environment-rafs", action="store_true",
                                   help="the environment backend reads chunk-store (RAFS) components")
    direct_node_agent.add_argument("--environment-device-budget-percent", type=int,
                                   default=DEFAULT_DEVICE_BUDGET_PERCENT,
                                   help="collect idle environment images while attached components exceed "
                                        "this percentage of the block devices")
    direct_node_agent.add_argument("--runsc", type=Path, required=True)
    direct_node_agent.add_argument("--runsc-commit", required=True)
    direct_node_agent.add_argument(
        "--init-binary",
        type=Path,
        default=Path("/usr/libexec/docker-init"),
    )
    direct_node_agent.add_argument(
        "--managed-init-binary",
        type=Path,
        default=Path(DEFAULT_MANAGED_INIT),
    )
    direct_node_agent.add_argument(
        "--max-concurrent-image-pulls",
        type=int,
        default=DEFAULT_MAX_CONCURRENT_IMAGE_PULLS,
        help="Maximum distinct cold Docker pulls running concurrently on this node.",
    )
    direct_node_agent.add_argument(
        "--max-concurrent-restores",
        type=int,
        default=8,
    )
    direct_node_agent.add_argument(
        "--max-concurrent-startups",
        type=int,
        default=8,
        help="Shared limit for create, restore and file operations on this node.",
    )
    direct_node_agent.add_argument(
        "--idle-park-seconds",
        type=float,
        default=0.0,
        help=(
            "Optional host-API inactivity heuristic. Disabled by default because "
            "it cannot observe work executing inside the sandbox; production "
            "parking should be requested explicitly by the relay or client."
        ),
    )
    direct_node_agent.add_argument(
        "--network",
        choices=("none", "sandbox"),
        default="none",
        help=(
            "Node-wide gVisor network mode. sandbox uses node-owned isolated "
            "network namespaces, veth links, and NAT."
        ),
    )
    direct_node_agent.add_argument(
        "--direct-network-allow-tcp",
        action="append",
        default=[],
        metavar="IPV4:PORT",
        help=(
            "Allow sandbox egress to one exact private TCP service before the "
            "RFC1918 deny rules. Repeat for multiple infrastructure services."
        ),
    )
    direct_node_agent.add_argument(
        "--network-relays-json",
        default="{}",
        help='Trusted relay map, e.g. {"default":"relay.example.org:443"}. Requires nftables.',
    )
    direct_node_agent.add_argument(
        "--node-control-bearer-token-file",
        type=Path,
        required=True,
    )
    add_heartbeat_sender_args(direct_node_agent)
    add_telemetry_args(direct_node_agent)
    direct_node_agent.set_defaults(func=cmd_serve_direct_node_agent)

    builder_agent = subparsers.add_parser(
        "serve-builder-agent",
        help="Run an image-only builder node.",
    )
    builder_agent.add_argument("--deployment-id", required=True)
    builder_agent.add_argument("--host", default="127.0.0.1")
    builder_agent.add_argument("--port", type=int, default=8090)
    builder_agent.add_argument("--job-id")
    builder_agent.add_argument("--node-id")
    builder_agent.add_argument("--node-url")
    add_node_version_args(builder_agent)
    add_resource_args(builder_agent)
    builder_agent.add_argument("--state-file", type=Path, required=True)
    builder_agent.add_argument("--image-file", type=Path, required=True)
    builder_agent.add_argument("--docker-binary", default="docker")
    builder_agent.add_argument("--buildx-direct-push", action="store_true")
    builder_agent.add_argument("--buildx-cache-ref")
    builder_agent.add_argument("--buildx-builder", default="")
    builder_agent.add_argument("--buildx-cache-registry-url")
    add_environment_registry_args(builder_agent)
    builder_agent.add_argument("--environment-signing-key", type=Path)
    builder_agent.add_argument("--chunk-store-config", type=Path,
                               help="the chunk_store block (JSON); builds end in the chunk store")
    builder_agent.add_argument("--chunk-index-token-file", type=Path, help="the index's write token")
    builder_agent.add_argument("--max-active-image-builds", type=int, default=DEFAULT_MAX_ACTIVE_IMAGE_BUILDS)
    builder_agent.add_argument("--max-finishing-image-builds", type=int, default=0,
                               help="Additional bounded publication/cleanup slots; 0 disables pipelining.")
    builder_agent.add_argument("--build-execution-timeout-seconds", type=float, default=1800.0,
                               help="Total execution budget per accepted build, including image publication.")
    builder_agent.add_argument(
        "--max-concurrent-image-pulls",
        type=int,
        default=DEFAULT_MAX_CONCURRENT_IMAGE_PULLS,
    )
    builder_agent.add_argument(
        "--node-control-bearer-token-file", type=Path, required=True
    )
    add_heartbeat_sender_args(builder_agent)
    add_telemetry_args(builder_agent)
    builder_agent.set_defaults(func=cmd_serve_builder_agent)

    model_relay = subparsers.add_parser(
        "serve-model-relay",
        help="Run the deployment model relay.",
    )
    add_config_args(model_relay)
    model_relay.add_argument("--host", default="0.0.0.0", help="Bind host.")
    model_relay.set_defaults(func=cmd_serve_model_relay)

    init_vm = subparsers.add_parser(
        "init-vm",
        help="Plan or execute strict deployment init for one running VM.",
    )
    add_config_args(init_vm)
    add_session_arg(init_vm)
    init_vm.add_argument("job_id", help="UCloud VM job id.")
    init_vm.add_argument("--role", choices=("sandbox", "builder", "store"), required=True)
    init_vm.add_argument("--package-spec", type=Path, required=True)
    init_vm.add_argument("--execute", action="store_true")
    init_vm.add_argument("--timeout-seconds", type=int, default=1800)
    init_vm.add_argument("--ssh-private-key-file")
    init_vm.add_argument("--output", choices=("text", "json"), default="text")
    init_vm.set_defaults(func=cmd_init_vm)

    ensure_ssh_key = subparsers.add_parser(
        "ensure-ucloud-ssh-key",
        help="Create a UCloud account SSH key if the public key is not already registered.",
    )
    add_config_args(ensure_ssh_key)
    add_session_arg(ensure_ssh_key)
    ensure_ssh_key.add_argument(
        "--title",
        default="ucloud-sandboxes gateway init",
        help="Title used when creating the UCloud SSH key.",
    )
    ensure_ssh_key.add_argument(
        "--public-key-file",
        required=True,
        type=Path,
        help="OpenSSH public key file to register with UCloud.",
    )
    ensure_ssh_key.add_argument(
        "--output", choices=("text", "json"), default="text", help="Output format."
    )
    ensure_ssh_key.set_defaults(func=cmd_ensure_ucloud_ssh_key)

    network_attachment = subparsers.add_parser(
        "vm-network-attachment",
        help="Render the UCloud job fragment for private-network VM membership.",
    )
    add_config_args(network_attachment)
    network_attachment.add_argument(
        "--private-network-id",
        help="UCloud private network resource id.",
    )
    network_attachment.add_argument(
        "--hostname",
        help="Hostname used by this VM inside the private network.",
    )
    network_attachment.add_argument(
        "--hostname-seed",
        help="Seed for generating a stable hostname when --hostname is omitted.",
    )
    network_attachment.add_argument(
        "--hostname-prefix",
        help="Prefix used with --hostname-seed. Defaults to sandbox-node.",
    )
    network_attachment.add_argument(
        "--output", choices=("text", "json"), default="json", help="Output format."
    )
    network_attachment.set_defaults(func=cmd_vm_network_attachment)

    public_link_attachment = subparsers.add_parser(
        "vm-public-link-attachment",
        help="Render the UCloud job fragment for binding a public link to a VM port.",
    )
    add_config_args(public_link_attachment)
    public_link_attachment.add_argument(
        "--public-link-id",
        help="UCloud public link resource id. Defaults to provider.gateway_public_link_id.",
    )
    public_link_attachment.add_argument(
        "--port",
        type=int,
        help=(
            "VM-local port exposed through the public link. Defaults to "
            f"provider.gateway_public_link_port or {DEFAULT_PUBLIC_LINK_PORT}."
        ),
    )
    public_link_attachment.add_argument(
        "--output", choices=("text", "json"), default="json", help="Output format."
    )
    public_link_attachment.set_defaults(func=cmd_vm_public_link_attachment)

    registry_prune = subparsers.add_parser(
        "registry-prune",
        help="Plan or execute deployment registry retention.",
    )
    add_config_args(registry_prune)
    registry_prune.add_argument("--repository-prefix", default="")
    registry_prune.add_argument("--execute", action="store_true")
    registry_prune.add_argument(
        "--evict-lru",
        action="store_true",
        help=(
            "Above registry_disk_cleanup_percent, also evict least-recently-used "
            "managed images down to registry_disk_target_percent."
        ),
    )
    registry_prune.set_defaults(func=cmd_registry_prune)

    submit_vm = subparsers.add_parser(
        "submit-vm",
        help="Render or submit one UCloud VM job, including gateway VMs.",
    )
    add_config_args(submit_vm)
    add_session_arg(submit_vm)
    submit_vm.add_argument("--name", help="UCloud job name.")
    submit_vm.add_argument(
        "--role",
        choices=("node", "gateway", "builder"),
        default="node",
        help=(
            "VM role. Gateway and builder VMs are not labelled as autoscaled "
            "sandbox nodes."
        ),
    )
    submit_vm.add_argument(
        "--hostname",
        help="Hostname used by this VM inside the private network.",
    )
    submit_vm.add_argument(
        "--hostname-seed",
        help="Seed for job name and hostname generation. Defaults to a random suffix.",
    )
    submit_vm.add_argument(
        "--hostname-prefix",
        help="Hostname prefix. Defaults to the selected role.",
    )
    submit_vm.add_argument(
        "--private-network-id",
        help="UCloud private network id. Defaults to provider.private_network_id.",
    )
    submit_vm.add_argument(
        "--no-private-network",
        action="store_true",
        help="Submit without private-network attachment.",
    )
    submit_vm.add_argument(
        "--public-link-id",
        help="UCloud public link resource id to bind to this VM.",
    )
    submit_vm.add_argument(
        "--public-link-port",
        type=int,
        help=(
            "VM-local port exposed through --public-link-id. Defaults to "
            f"provider.gateway_public_link_port or {DEFAULT_PUBLIC_LINK_PORT}."
        ),
    )
    submit_vm.add_argument(
        "--no-public-link",
        action="store_true",
        help="Submit without public-link attachment even if config has one.",
    )
    submit_vm.add_argument(
        "--mount",
        action="append",
        default=[],
        help=(
            "Attach a read-write UCloud project file/folder path. The VM app "
            "mounts it under /work/<name>. Repeat for multiple mounts."
        ),
    )
    submit_vm.add_argument(
        "--mount-ro",
        action="append",
        default=[],
        help=(
            "Attach a read-only UCloud project file/folder path. The VM app "
            "mounts it under /work/<name>. Repeat for multiple mounts."
        ),
    )
    submit_vm.add_argument(
        "--app-name",
        default=DEFAULT_VM_APPLICATION_NAME,
        help="UCloud VM application name.",
    )
    submit_vm.add_argument(
        "--app-version",
        default=DEFAULT_VM_APPLICATION_VERSION,
        help="UCloud VM application version.",
    )
    submit_vm.add_argument(
        "--product-id",
        default=None,
        help=(
            "UCloud VM product id. Defaults to "
            f"{DEFAULT_GATEWAY_VM_PRODUCT_ID} for --role gateway and "
            f"{DEFAULT_VM_PRODUCT_ID} otherwise."
        ),
    )
    submit_vm.add_argument(
        "--product-category",
        default=DEFAULT_VM_PRODUCT_CATEGORY,
        help="UCloud VM product category.",
    )
    submit_vm.add_argument(
        "--product-provider",
        default=DEFAULT_VM_PRODUCT_PROVIDER,
        help="UCloud VM product provider.",
    )
    submit_vm.add_argument(
        "--disk-gb",
        type=int,
        default=DEFAULT_VM_DISK_GB,
        help="VM disk size parameter in GB.",
    )
    submit_vm.add_argument(
        "--time-hours",
        type=int,
        default=1,
        help="VM time allocation hours.",
    )
    submit_vm.add_argument(
        "--time-minutes",
        type=int,
        default=0,
        help="VM time allocation minutes.",
    )
    submit_vm.add_argument(
        "--time-seconds",
        type=int,
        default=0,
        help="VM time allocation seconds.",
    )
    submit_vm.add_argument(
        "--ssh",
        action="store_true",
        help=(
            "Request sshEnabled=true. The current vm-ubuntu:26.04 app rejects this "
            "on the live API."
        ),
    )
    submit_vm.add_argument(
        "--no-ssh",
        action="store_true",
        help="Submit without sshEnabled=true. This is the default.",
    )
    submit_vm.add_argument(
        "--allow-duplicate-job",
        action="store_true",
        help="Allow UCloud to submit even when it detects a duplicate job.",
    )
    submit_vm.add_argument(
        "--label",
        action="append",
        default=[],
        help="UCloud job label as key=value. Repeat for multiple labels.",
    )
    submit_vm.add_argument(
        "--execute",
        action="store_true",
        help="Actually submit the VM job. Default is dry-run.",
    )
    submit_vm.add_argument(
        "--output", choices=("text", "json"), default="text", help="Output format."
    )
    submit_vm.set_defaults(func=cmd_submit_vm)

    open_vm_web = subparsers.add_parser(
        "open-vm-web",
        help="Open/configure a UCloud VM web session for a public-link target port.",
    )
    add_config_args(open_vm_web)
    add_session_arg(open_vm_web)
    open_vm_web.add_argument("job_id", help="UCloud VM job id.")
    open_vm_web.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PUBLIC_LINK_PORT,
        help=f"VM-local web target port. Defaults to {DEFAULT_PUBLIC_LINK_PORT}.",
    )
    open_vm_web.add_argument(
        "--rank",
        type=int,
        default=0,
        help="Replica rank for the VM job. Defaults to 0.",
    )
    open_vm_web.add_argument(
        "--output", choices=("text", "json"), default="text", help="Output format."
    )
    open_vm_web.set_defaults(func=cmd_open_vm_web)

    deploy_all = subparsers.add_parser(
        "deploy-all-in-one",
        help="Install one strict deployment on a running gateway VM.",
    )
    add_config_args(deploy_all)
    add_session_arg(deploy_all)
    deploy_all.add_argument("job_id", help="Running gateway VM job id.")
    deploy_all.add_argument("--wheel", required=True, type=Path)
    deploy_all.add_argument("--direct-runsc", required=True, type=Path)
    deploy_all.add_argument("--managed-init", required=True, type=Path)
    deploy_all.add_argument("--storage-native-manifest", required=True, type=Path)
    deploy_all.add_argument("--ssh-command")
    deploy_all.add_argument("--ssh-private-key-file")
    deploy_all.add_argument("--ssh-key-title")
    deploy_all.add_argument("--no-copy-session", action="store_true")
    deploy_all.add_argument("--no-open-public-links", action="store_true")
    deploy_all.add_argument("--timeout-seconds", type=int, default=1800)
    deploy_all.add_argument("--execute", action="store_true")
    deploy_all.add_argument(
        "--output", choices=("text", "json", "script"), default="text"
    )
    deploy_all.set_defaults(func=cmd_deploy_all_in_one)

    heartbeats = subparsers.add_parser(
        "heartbeats",
        help="List stored node heartbeats.",
    )
    add_config_args(heartbeats)
    heartbeats.add_argument(
        "--output", choices=("text", "json"), default="text", help="Output format."
    )
    heartbeats.set_defaults(func=cmd_heartbeats)

    loop = subparsers.add_parser(
        "autoscaler",
        help="Plan or execute the deployment autoscaler.",
    )
    add_config_args(loop)
    loop.add_argument("--once", action="store_true")
    loop.add_argument("--jobs-file", type=Path)
    loop.add_argument("--include-job", action="append", default=[])
    loop.add_argument("--seed-prefix")
    loop.add_argument("--execute", action="store_true")
    loop.add_argument("--output", choices=("text", "json"), default="text")
    loop.set_defaults(func=cmd_autoscaler)
    return parser


def add_config_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--config",
        type=Path,
        required=True,
        help="Exact deployment JSON configuration.",
    )


def add_session_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--session-file",
        type=Path,
        help="Operational local UCloud credential override.",
    )


def add_node_version_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--agent-version",
        default=package_version(),
        help="Node agent version advertised in heartbeats.",
    )
    parser.add_argument(
        "--init-version",
        default=DEFAULT_INIT_VERSION,
        help="VM init script contract version advertised in heartbeats.",
    )


def add_resource_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--total-vcpu", type=float, default=0.0, help="Node physical vCPU."
    )
    parser.add_argument(
        "--total-memory-mb", type=int, default=0, help="Node physical RAM in MB."
    )
    parser.add_argument(
        "--total-disk-mb", type=int, default=0, help="Node usable sandbox disk in MB."
    )


def add_heartbeat_sender_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--heartbeat-url", default="", help="Gateway /v1/nodes/heartbeat URL to push "
                        "to; without it the node only serves GET /v1/heartbeat.")
    parser.add_argument("--heartbeat-bearer-token-file", type=Path)
    parser.add_argument("--heartbeat-interval-seconds", type=float,
                        help=f"Default {DEFAULT_HEARTBEAT_INTERVAL_SECONDS}.")
    parser.add_argument("--heartbeat-label", action="append", default=[], metavar="KEY=VALUE",
                        help="Merged over the node's own heartbeat labels; repeatable.")


def heartbeat_sender_config_from_args(args: argparse.Namespace) -> HeartbeatSenderConfig | None:
    interval = args.heartbeat_interval_seconds
    if not args.heartbeat_url:
        if args.heartbeat_bearer_token_file is not None or args.heartbeat_label or interval is not None:
            raise ValueError("heartbeat token, interval and labels require --heartbeat-url")
        return None
    if args.heartbeat_bearer_token_file is None:
        raise ValueError("--heartbeat-url requires --heartbeat-bearer-token-file")
    return HeartbeatSenderConfig(
        url=args.heartbeat_url,
        bearer_token=read_required_token_file(args.heartbeat_bearer_token_file, "heartbeat bearer token"),
        interval_seconds=DEFAULT_HEARTBEAT_INTERVAL_SECONDS if interval is None else interval,
        labels=parse_labels(args.heartbeat_label),
    )


def add_telemetry_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--telemetry-otlp-endpoint", default="")
    parser.add_argument("--telemetry-cloud-provider", default="")
    parser.add_argument("--telemetry-cloud-machine-type", default="")
    parser.add_argument("--telemetry-trace-sample-ratio", type=float, default=0.1)
    parser.add_argument("--telemetry-export-interval-ms", type=int, default=5_000)
    parser.add_argument("--telemetry-export-timeout-ms", type=int, default=3_000)
    parser.add_argument("--telemetry-max-queue-size", type=int, default=4_096)
    parser.add_argument("--telemetry-max-export-batch-size", type=int, default=512)


def load_config(args: argparse.Namespace) -> DeploymentConfig:
    config = DeploymentConfig.from_file(args.config)
    session_file = getattr(args, "session_file", None)
    if session_file is None:
        return config
    return replace(
        config,
        provider=config.provider.with_setting("session_file", str(session_file)),
    )


def telemetry_from_config(
    config: DeploymentConfig,
    service_name: str,
    *,
    attributes: dict[str, str | int | float | bool] | None = None,
) -> Telemetry:
    resource_attributes: dict[str, str | int | float | bool] = {
        "cloud.provider": config.provider.kind,
        **dict(attributes or {}),
    }
    return Telemetry.create(
        config.telemetry,
        service_name=service_name,
        service_version=package_version(),
        deployment_id=config.deployment_id,
        attributes=resource_attributes,
    )


def telemetry_from_args(
    args: argparse.Namespace,
    service_name: str,
    *,
    deployment_id: str,
    attributes: dict[str, str | int | float | bool] | None = None,
) -> Telemetry:
    resource_attributes: dict[str, str | int | float | bool] = {
        **dict(attributes or {}),
    }
    if args.telemetry_cloud_provider:
        resource_attributes["cloud.provider"] = args.telemetry_cloud_provider
    if args.telemetry_cloud_machine_type:
        resource_attributes["cloud.machine.type"] = args.telemetry_cloud_machine_type
    return Telemetry.create(
        TelemetrySettings(
            endpoint=args.telemetry_otlp_endpoint,
            trace_sample_ratio=args.telemetry_trace_sample_ratio,
            export_interval_ms=args.telemetry_export_interval_ms,
            export_timeout_ms=args.telemetry_export_timeout_ms,
            max_queue_size=args.telemetry_max_queue_size,
            max_export_batch_size=args.telemetry_max_export_batch_size,
        ),
        service_name=service_name,
        service_version=package_version(),
        deployment_id=deployment_id,
        attributes=resource_attributes,
    )


def cmd_sample_config(_args: argparse.Namespace) -> int:
    print(json.dumps(DeploymentConfig.default().to_dict(), indent=2, sort_keys=True))
    return 0


def cmd_inspect_job(args: argparse.Namespace) -> int:
    config = load_config(args)
    if not ucloud_settings(config).project_id:
        raise ValueError("provider.scope_id is required")
    client = UCloudClient(SessionStore(Path(ucloud_settings(config).session_file)))
    payload = client.retrieve_job(ucloud_settings(config).project_id, args.job_id)
    job = instance_from_payload(payload)
    if args.output == "json":
        print_json(vm_job_to_dict(job))
    else:
        print_vm_job(job)
    return 0


def cmd_toolkit_register(args: argparse.Namespace) -> int:
    from .environment_artifact import load_image_environment
    from .environment_config import environment_registry_from_deployment
    from .gateway.toolkits import ToolkitComposer, ToolkitStore, toolkits_path
    from .managed_registry import manifest_digest_from_image_ref, registry_repository_tag_from_image_ref
    config = load_config(args)
    registry = environment_registry_from_deployment(config)
    coordinates = registry_repository_tag_from_image_ref(args.image_ref)
    if registry is None or coordinates is None:
        raise ValueError("toolkits need immutable environments and a managed toolkit image")
    repository, tag = coordinates
    root, _environment = load_image_environment(
        registry, repository, manifest_digest_from_image_ref(args.image_ref) or tag)
    store = ToolkitStore(toolkits_path(config.image_file()))
    component = ToolkitComposer(registry, store, signing_key=None).validate_toolkit(args.name, root)
    store.register(args.name, args.tag, root)
    print(json.dumps({"name": args.name, "tag": args.tag, "root": root, "component": component}, sort_keys=True))
    return 0


def cmd_toolkit_list(args: argparse.Namespace) -> int:
    from .gateway.toolkits import ToolkitStore, toolkits_path
    print(json.dumps(ToolkitStore(toolkits_path(load_config(args).image_file())).listing(), indent=2))
    return 0


def cmd_publish_environment(args: argparse.Namespace) -> int:
    from .environment_builder import publish_from_args
    return publish_from_args(args)


def cmd_provision_environment_key(args: argparse.Namespace) -> int:
    from .environment_keys import provision
    print(json.dumps(provision(args.directory), sort_keys=True))
    return 0


def cmd_serve_environment_io(args: argparse.Namespace) -> int:
    from .environment_backend import serve_backend
    from .environment_config import environment_registry_from_args, read_token
    if bool(args.chunk_index_url) != bool(args.chunk_index_token_file) or (args.chunk_store_url
                                                                         and not args.chunk_index_url):
        raise ValueError("--chunk-index-url and --chunk-index-token-file go together; --chunk-store-url needs them")
    if bool(args.nydusd) != bool(args.nydusd_sha256) or (args.nydusd and not args.chunk_store_url):
        raise ValueError("--nydusd and --nydusd-sha256 go together and need --chunk-store-url")
    chunk_index = (args.chunk_index_url, read_token(args.chunk_index_token_file).decode()) \
        if args.chunk_index_url else None
    serve_backend(environment_registry_from_args(args), root=args.root, socket_path=args.socket,
                  cache_bytes=args.cache_bytes, chunk_index=chunk_index,
                  concurrent_misses=args.chunk_concurrent_misses, chunk_store_url=args.chunk_store_url or None,
                  attach_concurrency=args.attach_concurrency,
                  nydusd=(args.nydusd, args.nydusd_sha256) if args.nydusd else None)
    return 0


def _sandbox_builds(config: DeploymentConfig) -> dict | None:
    """The gateway's side of sandbox builds: their spool, and the apt cache steps use."""
    from .gateway.sandbox_builds import apt_proxy, spool_root
    selected = config.immutable_environments
    if selected is None or selected.sandbox_builds is None or not selected.sandbox_builds.enabled:
        return None
    return {"spool": spool_root(config), "apt_proxy": apt_proxy(config)}


def cmd_serve_control_plane(args: argparse.Namespace) -> int:
    from .environment_config import environment_registry_from_args, environment_registry_from_deployment
    from .gateway.base_regeneration import from_deployment as base_regeneration_from_deployment
    config = load_config(args)
    if getattr(args,'check_placement_enabled',False):
        # ucloud-sandbox-placement.service's ExecCondition: routing is always
        # PostgreSQL, so the worker runs once the routing authority opens.
        open_routing_store(config.routing_file())
        return 0
    placement_role=getattr(args,'placement_worker',False)
    if placement_role and (config.gateway_port>=65535 or config.gateway_port+1 in {config.registry_port,config.relay_port}):
        raise ValueError('private placement port conflicts with configured services')
    from .host_locks import HOST_LOCKS
    from .shared_control.database import GATEWAY_PROCESS_COUNT_ENV
    # Replicas and the placement worker share this host's state directory; the
    # multi-step sequences PostgreSQL does not fence serialize through it.
    HOST_LOCKS.configure(config.control_state_file().parent / "gateway-locks")
    processes = 1 if placement_role else config.gateway_processes
    replica = int(os.environ.get(_GATEWAY_REPLICA_ENV, "0") or 0)
    if processes > 1:
        os.environ[GATEWAY_PROCESS_COUNT_ENV] = str(processes)
    telemetry = telemetry_from_config(
        config,
        "ucloud-sandboxes-placement" if placement_role else "ucloud-sandboxes-gateway",
        attributes={"service.instance.id": f"{socket.gethostname()}-"
                    + ("placement" if placement_role else f"gateway-{replica}")},
    )
    server = build_server(
        '127.0.0.1' if placement_role else args.host,
        config.gateway_port+1 if placement_role else config.gateway_port,
        config.control_state_file(),
        routing_file=config.routing_file(),
        gateway_bearer_token=read_required_token_file(
            config.gateway_token_file(), "gateway bearer token"
        ),
        sandbox_api_token=read_required_token_file(
            config.sandbox_api_token_file(), "sandbox API token"
        ),
        heartbeat_bearer_token=read_required_token_file(
            config.heartbeat_token_file(), "heartbeat bearer token"
        ),
        node_control_bearer_token=read_required_token_file(
            config.node_control_token_file(), "node control bearer token"
        ),
        deployment_id=config.deployment_id,
        heartbeat_ttl_seconds=config.gateway_heartbeat_ttl_seconds,
        isolate_fleet_reads=True,
        queue_placement=not placement_role,
        placement_worker=placement_role,
        image_file=config.image_file(),
        metrics_file=config.metrics_path(),
        registry_url=config.registry_url,
        registry_worker_url=config.registry_worker_url,
        registry_usage_file=config.registry_usage_file(),
        environment_registry=environment_registry_from_args(args) or environment_registry_from_deployment(config),
        dispatch_environment_roots=bool(config.immutable_environments is not None
                                        and config.immutable_environments.dispatch_roots),
        environment_signing_key_file=(config.immutable_environments.signing_key_file
                                      if config.immutable_environments is not None else ""),
        base_regeneration=base_regeneration_from_deployment(config, args.config),
        sandbox_builds=_sandbox_builds(config),
        import_external_images=config.immutable_environments is not None,
        registry_disk_monitor=RegistryDiskMonitor.from_config(config),
        max_concurrent_sandbox_creates=(config.gateway_max_concurrent_sandbox_creates),
        create_target_concurrency_per_node=(
            config.policy.create_target_concurrency_per_node
        ),
        max_http_request_threads=max(64, config.gateway_max_http_request_threads // processes),
        max_sandbox_resources=config.sandbox.resources,
        wake_consolidation_policy=config.policy,
        telemetry=telemetry,
        process_count=processes,
        reuse_port=processes > 1,
    )
    host, port = server.server_address
    print(f"Serving gateway on http://{host}:{port} (process {replica + 1}/{processes})")
    replicas = _start_gateway_replicas(server, processes) if processes > 1 and replica == 0 else None
    if replica > 0:
        _exit_when_orphaned()
    placement_task=None
    placement_stop=None
    if placement_role:
        import asyncio
        from .node_http_async import node_http_pool
        from .shared_control.placement_queue import PlacementQueue,PlacementQueueWorker
        routing=server.RequestHandlerClass.routing_store
        placement_store=PlacementQueue(routing.pool.conninfo,config.deployment_id,schema=routing.schema)
        placement_stop=asyncio.Event()
        # API processes claim creates and groups themselves; this one, wakes.
        worker=PlacementQueueWorker(placement_store,origin=f'http://127.0.0.1:{port}',
            token=server.RequestHandlerClass.gateway_bearer_token,kinds=("wake",))
        placement_task=node_http_pool.submit(worker.run(placement_stop))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Stopping gateway.")
    finally:
        if placement_task is not None:
            node_http_pool.call_soon(placement_stop.set)
            placement_task.result(timeout=15)
        server.server_close()
        if replicas is not None:
            replicas.stop()
        telemetry.shutdown()
    return 1 if replicas is not None and replicas.failed else 0


_GATEWAY_REPLICA_ENV = "UCLOUD_GATEWAY_REPLICA"
# Repeat an unchanged registry disk warning about once per minute at 5 s.
REGISTRY_DISK_WARNING_CYCLES = 12


class _GatewayReplicas:
    """Replica gateway processes; any exit stops the parent for a clean restart."""

    def __init__(self, server, processes):
        self.failed = False
        self._children = [
            subprocess.Popen(
                [sys.executable, *sys.argv],
                env={**os.environ, _GATEWAY_REPLICA_ENV: str(index)},
            )
            for index in range(1, processes)
        ]
        self._stopping = threading.Event()
        threading.Thread(
            target=self._watch, args=(server,), name="gateway-replicas", daemon=True
        ).start()

    def _watch(self, server):
        while not self._stopping.wait(1):
            if any(child.poll() is not None for child in self._children):
                self.failed = True
                print("A gateway replica exited; stopping so the service restarts.")
                server.shutdown()
                return

    def stop(self):
        self._stopping.set()
        for child in self._children:
            if child.poll() is None:
                child.terminate()
        for child in self._children:
            try:
                child.wait(timeout=20)
            except subprocess.TimeoutExpired:
                child.kill()


def _start_gateway_replicas(server, processes):
    return _GatewayReplicas(server, processes)


def _exit_when_orphaned():
    parent = os.getppid()

    def watch():
        while True:
            time.sleep(1)
            if os.getppid() != parent:
                os._exit(1)  # the parent gateway is gone; systemd restarts the set

    threading.Thread(target=watch, name="gateway-orphan-watch", daemon=True).start()


def cmd_serve_builder_agent(args: argparse.Namespace) -> int:
    from .environment_config import environment_publisher_from_args
    from .node_agent import build_builder_node_agent_server

    job_id = args.job_id or detect_job_id()
    if not job_id:
        raise ValueError("job id is required via --job-id or UCLOUD_JOB_ID.")
    node_id = args.node_id or default_node_id(job_id)
    heartbeat = heartbeat_sender_config_from_args(args)
    telemetry = telemetry_from_args(
        args,
        "ucloud-sandboxes-builder",
        deployment_id=args.deployment_id,
        attributes={"service.instance.id": node_id, "cloud.instance.id": job_id},
    )
    server = build_builder_node_agent_server(
        args.host,
        args.port,
        state_file=args.state_file.absolute(),
        image_file=args.image_file.absolute(),
        job_id=job_id,
        node_id=node_id,
        node_url=args.node_url,
        agent_version=args.agent_version,
        deployment_id=args.deployment_id,
        init_version=args.init_version,
        total_resources=resource_quantity_from_args(args),
        image_runtime=DockerImageRuntime(
            docker_binary=args.docker_binary,
            dry_run=False,
            buildx_direct_push=args.buildx_direct_push,
            buildx_cache_ref=args.buildx_cache_ref,
            buildx_builder=args.buildx_builder,
            buildx_cache_registry_url=args.buildx_cache_registry_url,
        ),
        max_active_image_builds=args.max_active_image_builds,
        max_finishing_image_builds=args.max_finishing_image_builds,
        build_execution_timeout_seconds=args.build_execution_timeout_seconds,
        max_concurrent_image_pulls=args.max_concurrent_image_pulls,
        node_control_bearer_token=read_required_token_file(
            args.node_control_bearer_token_file,
            "node control bearer token",
        ),
        telemetry=telemetry,
        environment_publisher=environment_publisher_from_args(args),
        heartbeat=heartbeat,
    )
    host, port = server.server_address
    print(f"Serving builder node agent on http://{host}:{port}")
    print(f"Heartbeat push: {heartbeat.url if heartbeat else 'off (GET /v1/heartbeat only)'}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Stopping builder node agent.")
    finally:
        server.server_close()
        telemetry.shutdown()
    return 0


# Descriptors the node agent needs at density: three pipes per running
# exec, pooled SQLite handles and one read connection per request thread.
NODE_AGENT_OPEN_FILES = 65536


def raise_open_file_limit(target: int = NODE_AGENT_OPEN_FILES) -> int:
    """Raise the soft descriptor limit toward ``target``; return the result.

    Service managers commonly start processes at a soft limit of 1024.
    """
    import resource

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    wanted = target if hard == resource.RLIM_INFINITY else min(target, hard)
    if soft != resource.RLIM_INFINITY and soft < wanted:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (wanted, hard))
        except (OSError, ValueError):
            return soft
        return wanted
    return soft


def cmd_serve_direct_node_agent(args: argparse.Namespace) -> int:
    from .environment_config import environment_registry_from_args
    from .direct_runtime import build_direct_runtime_service
    from .node_agent import build_direct_node_agent_server

    raise_open_file_limit()
    job_id = args.job_id or detect_job_id()
    if not job_id:
        raise ValueError("job id is required via --job-id or UCLOUD_JOB_ID.")
    node_id = args.node_id or default_node_id(job_id)
    heartbeat = heartbeat_sender_config_from_args(args)
    telemetry = telemetry_from_args(
        args,
        "ucloud-sandboxes-worker",
        deployment_id=args.deployment_id,
        attributes={"service.instance.id": node_id, "cloud.instance.id": job_id},
    )
    state_root = args.state_root
    image_file = args.image_file
    service = build_direct_runtime_service(
        state_root=state_root.absolute(),
        image_cache_root=(
            args.image_cache_root.absolute()
            if args.image_cache_root is not None
            else None
        ),
        volume_mount_root=args.volume_mount_root.absolute(),
        runsc=args.runsc.absolute(),
        runsc_commit=args.runsc_commit,
        init_binary=args.init_binary.absolute(),
        managed_init_binary=args.managed_init_binary.absolute(),
        network=args.network,
        network_allow_tcp=tuple(args.direct_network_allow_tcp or ()),
        network_relays=json.loads(args.network_relays_json),
        max_concurrent_restores=args.max_concurrent_restores,
        max_concurrent_startups=args.max_concurrent_startups,
        idle_park_seconds=float(args.idle_park_seconds),
        storage_native_socket=args.storage_native_socket.absolute(),
        reflink_memory_restore=args.reflink_memory_restore,
        workspace_initial_grant_mb=args.workspace_initial_grant_mb,
        application_memory_root=(args.application_memory_root.absolute()
                                 if args.application_memory_root is not None else None),
        memory_backing_hard_capacity_bytes=args.memory_backing_hard_capacity_bytes,
        checkpoint_registry_url=args.checkpoint_registry_url,
        checkpoint_registry_repository=args.checkpoint_registry_repository,
        environment_registry=environment_registry_from_args(args),
        environment_backend_socket=getattr(args, "environment_backend_socket", None),
        environment_rafs=getattr(args, "environment_rafs", False),
        environment_device_budget_percent=args.environment_device_budget_percent,
        telemetry=telemetry,
    )
    server = build_direct_node_agent_server(
        args.host,
        args.port,
        service=service,
        image_file=image_file,
        job_id=job_id,
        node_id=node_id,
        node_url=args.node_url,
        agent_version=args.agent_version,
        deployment_id=args.deployment_id,
        init_version=args.init_version,
        total_resources=resource_quantity_from_args(args),
        max_concurrent_image_pulls=args.max_concurrent_image_pulls,
        node_control_bearer_token=read_required_token_file(
            args.node_control_bearer_token_file,
            "node control bearer token",
        ),
        telemetry=telemetry,
        heartbeat=heartbeat,
        unix_socket=args.unix_socket,
        rust_admission=args.rust_admission,
    )
    if args.unix_socket is not None:
        print(f"Serving direct-runsc node agent on unix:{args.unix_socket}")
    else:
        host, port = server.server_address
        print(f"Serving direct-runsc node agent on http://{host}:{port}")
    print(f"Heartbeat push: {heartbeat.url if heartbeat else 'off (GET /v1/heartbeat only)'}")
    print(f"Direct state root: {state_root}")
    print(f"noded admission handshake: {'on' if args.rust_admission else 'off'}")
    print(
        "Direct image cache root: "
        f"{args.image_cache_root or state_root / 'image-cache'}"
    )
    print(f"Storage-native mount root: {args.volume_mount_root}")
    print(f"Storage-native service: {args.storage_native_socket}")
    print(f"Runtime compatibility: {service.provisioner.runtime_compatibility_sha256}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Stopping direct-runsc node agent.")
    finally:
        server.server_close()
        service.stop()
        telemetry.shutdown()
    return 0


def cmd_serve_model_relay(args: argparse.Namespace) -> int:
    from aiohttp import web

    config = load_config(args)
    if config.relay_postgres is None:
        from .model_relay import RELAY_POSTGRES_REQUIRED
        raise ValueError(RELAY_POSTGRES_REQUIRED)
    telemetry = telemetry_from_config(config, "ucloud-sandboxes-model-relay")
    gateway_url = f"http://127.0.0.1:{config.gateway_port}"
    gateway_token = read_required_token_file(
        config.gateway_token_file(), "gateway bearer token"
    )
    lifecycle = RelayLifecycleDispatcher(gateway_url, gateway_token)
    routes = open_routing_store(config.routing_file())

    async def unavailable_callers(candidates: set[tuple[str, int]]) -> dict[tuple[str, int], str]:
        return await asyncio.to_thread(routes.terminal_sandbox_incarnations, candidates)

    async def accepted_notifier(relay_request: RelayRequest) -> str | None:
        return await lifecycle.notify(relay_request, action="park")

    async def result_notifier(relay_request: RelayRequest) -> str | None:
        return await lifecycle.notify(relay_request, action="wake")

    from .shared_control.database import PostgresDatabase
    from .shared_control.credentials import read_private_dsn
    postgres_store = PostgresDatabase(
        read_private_dsn(Path(config.relay_postgres.dsn_file)), config.deployment_id,
        schema=config.relay_postgres.schema,
        max_connections=config.relay_postgres.max_connections,
    )
    from .shared_control.database import postgres_transaction_observer
    postgres_store.observe = postgres_transaction_observer(telemetry)
    app = create_model_relay_app(
        sandbox_bearer_token=read_required_token_file(
            config.relay_sandbox_token_file(), "sandbox bearer token"
        ),
        worker_bearer_token=read_required_token_file(
            config.relay_worker_token_file(), "worker bearer token"
        ),
        request_timeout_seconds=config.relay_request_timeout_seconds,
        worker_poll_timeout_seconds=30.0,
        worker_lease_seconds=config.relay_worker_lease_seconds,
        completed_request_retention_seconds=(
            config.relay_completed_request_retention_seconds
        ),
        postgres_store=postgres_store,
        postgres_storage_budget_bytes=(
            config.relay_postgres.storage_budget_bytes
        ),
        accepted_notifier=accepted_notifier,
        result_notifier=result_notifier,
        unavailable_callers=unavailable_callers,
        telemetry=telemetry,
        # Workers always pause on a private relay call themselves
        # (sandbox.direct_local_model_waits is retired true).
        local_model_waits=True,
    )

    async def shutdown_telemetry(_app: object) -> None:
        await lifecycle.close()
        await asyncio.to_thread(telemetry.shutdown)

    async def observe_loop_lag(_app: object) -> None:
        if telemetry.enabled:
            telemetry.observe_event_loop_lag(asyncio.get_running_loop(), "relay")

    app.on_startup.append(observe_loop_lag)
    app.on_cleanup.append(shutdown_telemetry)
    print(f"Serving model relay on http://{args.host}:{config.relay_port}")
    web.run_app(app, host=args.host, port=config.relay_port, print=None)
    return 0


class _RejectControlRedirects(HTTPRedirectHandler):
    def redirect_request(self, *_args: object, **_kwargs: object) -> None:
        return None


_CONTROL_HTTP = local()
_CONTROL_TLS_LOCK = Lock()
_CONTROL_TLS_CONTEXT: ssl.SSLContext | None = None


def _control_opener():
    # urllib handlers reference their opener, forming cycles. Constructing a
    # fresh HTTPSHandler for every retry retains native certificate stores
    # until cyclic GC runs; Python's object counts miss their large native cost.
    # The immutable TLS configuration is shared, the mutable opener is per thread.
    global _CONTROL_TLS_CONTEXT
    opener = getattr(_CONTROL_HTTP, "opener", None)
    if opener is None:
        with _CONTROL_TLS_LOCK:
            if _CONTROL_TLS_CONTEXT is None:
                _CONTROL_TLS_CONTEXT = ssl.create_default_context()
                _CONTROL_TLS_CONTEXT.set_alpn_protocols(["http/1.1"])
            context = _CONTROL_TLS_CONTEXT
        opener = build_opener(_RejectControlRedirects(), HTTPSHandler(context=context))
        _CONTROL_HTTP.opener = opener
    return opener


def _post_bounded_json(
    base_url: str,
    path: str,
    payload: dict[str, Any],
    *,
    bearer_token: str | None,
    invalid_url_error: str,
    empty_token_error: str,
    timeout_seconds: float,
    response_name: str,
) -> tuple[dict[str, Any], Any]:
    base_url = str(base_url).strip().rstrip("/")
    parsed = urlparse(base_url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(invalid_url_error)
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    if bearer_token is not None:
        bearer_token = bearer_token.strip()
        if not bearer_token:
            raise ValueError(empty_token_error)
        headers["Authorization"] = f"Bearer {bearer_token}"
    inject(headers)
    req = Request(
        f"{base_url}{path}",
        data=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    with _control_opener().open(
        req,
        timeout=timeout_seconds,
    ) as response:
        body = response.read(_MAX_CONTROL_RESPONSE_BYTES + 1)
        if len(body) > _MAX_CONTROL_RESPONSE_BYTES:
            raise ValueError(f"{response_name} response exceeds 1 MiB")
        decoded = json.loads(body.decode("utf-8")) if body else {}
        if not isinstance(decoded, dict):
            raise ValueError(f"{response_name} response must be a JSON object")
        return decoded, response.headers


def _delete_bounded_json(
    base_url: str,
    path: str,
    *,
    bearer_token: str | None,
    invalid_url_error: str,
    empty_token_error: str,
    timeout_seconds: float,
    response_name: str,
    extra_headers: dict[str, str] | None = None,
) -> tuple[dict[str, Any], Any]:
    base_url = str(base_url).strip().rstrip("/")
    parsed = urlparse(base_url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(invalid_url_error)
    headers = {"Accept": "application/json", **(extra_headers or {})}
    if bearer_token is not None:
        bearer_token = bearer_token.strip()
        if not bearer_token:
            raise ValueError(empty_token_error)
        headers["Authorization"] = f"Bearer {bearer_token}"
    inject(headers)
    req = Request(
        f"{base_url}{path}",
        headers=headers,
        method="DELETE",
    )
    with _control_opener().open(
        req,
        timeout=timeout_seconds,
    ) as response:
        body = response.read(_MAX_CONTROL_RESPONSE_BYTES + 1)
        if len(body) > _MAX_CONTROL_RESPONSE_BYTES:
            raise ValueError(f"{response_name} response exceeds 1 MiB")
        decoded = json.loads(body.decode("utf-8")) if body else {}
        if not isinstance(decoded, dict):
            raise ValueError(f"{response_name} response must be a JSON object")
        return decoded, response.headers


def cmd_init_vm(args: argparse.Namespace) -> int:
    config = load_config(args)
    provider = compute_provider_from_args(args, config)
    if not provider.scope_id:
        raise ValueError("provider.scope_id is required")
    instance = provider.retrieve_instance(args.job_id, include_updates=True)
    plan = provider.bootstrap_access(instance)
    options = vm_init_options_for_job(
        config,
        plan.instance,
        args.role,
        package_spec=str(args.package_spec.expanduser().resolve()),
    )

    result: dict[str, Any] = {
        "projectId": provider.scope_id,
        "provider": {"kind": provider.kind, "scopeId": provider.scope_id},
        "job": vm_job_to_dict(plan.instance),
        "sshCommand": plan.command,
        "runnable": plan.runnable,
        "reason": plan.reason,
        "options": vm_init_options_to_dict(options),
        "execute": args.execute,
    }

    if args.execute:
        if not plan.runnable or not plan.command:
            raise ValueError(plan.reason)
        effective_options = options
        stage_result = stage_vm_init_package_over_ssh(
            plan.command,
            options,
            timeout_seconds=max(1, args.timeout_seconds),
            private_key_file=args.ssh_private_key_file,
        )
        result["packageStage"] = {
            "localPath": str(stage_result.local_path),
            "remotePath": stage_result.remote_path,
            "command": list(stage_result.command),
            "returncode": stage_result.returncode,
            "reused": stage_result.reused,
        }
        if stage_result.returncode != 0:
            raise ValueError(
                f"remote package staging failed with exit code {stage_result.returncode}"
            )
        effective_options = replace(
            options,
            package_spec=stage_result.remote_path,
            package_sha256=stage_result.package_sha256,
        )
        run_result = run_init_over_ssh(
            plan.command,
            render_vm_init_script(effective_options),
            timeout_seconds=max(1, args.timeout_seconds),
            private_key_file=args.ssh_private_key_file,
        )
        result["run"] = {
            "command": list(run_result.command),
            "returncode": run_result.returncode,
            "initPhasesMs": dict(run_result.phase_durations_ms),
            "initTotalMs": run_result.total_duration_ms,
        }
        if run_result.returncode != 0:
            raise ValueError(
                f"remote init failed with exit code {run_result.returncode}"
            )

    if args.output == "json":
        print_json(result)
    else:
        print(f"Provider: {provider.kind} ({provider.scope_id})")
        print(f"Job: {plan.instance.id}")
        print(f"State: {plan.instance.state}")
        print(f"SSH enabled: {plan.instance.ssh_enabled}")
        print(f"SSH command: {plan.command or ''}")
        print(f"Deployment: {options.deployment_id}")
        print(f"Runnable: {plan.runnable}")
        print(f"Reason: {plan.reason}")
        print(f"Mode: {'execute' if args.execute else 'dry-run'}")
        if args.execute and "run" in result:
            print(f"Remote init exit code: {result['run']['returncode']}")
        if not args.execute:
            print(
                "Dry-run only. Re-run with --execute to run the init script over SSH."
            )
    return 0


def cmd_ensure_ucloud_ssh_key(args: argparse.Namespace) -> int:
    config = load_config(args)
    public_key = read_public_ssh_key_file(args.public_key_file)
    client = UCloudClient(SessionStore(Path(ucloud_settings(config).session_file)))

    existing = find_ucloud_ssh_key(client.browse_ssh_keys(), public_key)
    response: dict[str, Any] | None = None
    create_timeout = False
    if existing is None:
        try:
            response = client.create_ssh_key(title=args.title, key=public_key)
        except TimeoutError:
            create_timeout = True
        existing = find_ucloud_ssh_key(client.browse_ssh_keys(), public_key)
        if existing is None and create_timeout:
            raise UCloudError(
                "Timed out while creating the UCloud SSH key, and a follow-up browse "
                "did not find it."
            )

    result = {
        "present": existing is not None,
        "created": response is not None or create_timeout,
        "timedOutAfterCreate": create_timeout,
        "id": existing.get("id") if isinstance(existing, dict) else None,
        "title": (
            existing.get("specification", {}).get("title")
            if isinstance(existing.get("specification"), dict)
            else None
        )
        if isinstance(existing, dict)
        else None,
        "response": response or {},
    }
    if args.output == "json":
        print_json(result)
    else:
        status = "created" if result["created"] else "already present"
        print(
            f"UCloud SSH key {status}: {result['id'] or ''} {result['title'] or ''}".rstrip()
        )
        if create_timeout:
            print("Create request timed out, but follow-up browse found the key.")
    return 0


def cmd_vm_network_attachment(args: argparse.Namespace) -> int:
    config = load_config(args)
    private_network_id = (
        args.private_network_id or ucloud_settings(config).private_network_id
    )
    if not private_network_id:
        raise ValueError(
            "private network id is required via --private-network-id or config."
        )
    hostname_prefix = args.hostname_prefix or "sandbox-node"
    hostname = args.hostname
    if not hostname:
        seed = args.hostname_seed or private_network_id
        hostname = stable_hostname(seed, prefix=hostname_prefix)
    attachment = PrivateNetworkAttachment(
        network_id=private_network_id,
        hostname=hostname,
    )
    fragment = apply_private_network_attachment({}, attachment)
    result = {
        "privateNetworkId": attachment.network_id,
        "hostname": attachment.hostname,
        "resource": attachment.to_resource(),
        "jobFragment": fragment,
    }
    if args.output == "json":
        print_json(result)
    else:
        print(f"Private network: {attachment.network_id}")
        print(f"Hostname: {attachment.hostname}")
        print_json(fragment)
    return 0


def cmd_vm_public_link_attachment(args: argparse.Namespace) -> int:
    config = load_config(args)
    public_link_id = (
        args.public_link_id or ucloud_settings(config).gateway_public_link_id
    )
    if not public_link_id:
        raise ValueError(
            "public link id is required via --public-link-id or "
            "provider.gateway_public_link_id."
        )
    port = (
        args.port
        if args.port is not None
        else ucloud_settings(config).gateway_public_link_port
        or DEFAULT_PUBLIC_LINK_PORT
    )
    attachment = PublicLinkAttachment(
        link_id=public_link_id,
        port=port,
    )
    fragment = apply_public_link_attachment({}, attachment)
    result = {
        "publicLinkId": attachment.link_id,
        "port": attachment.port,
        "resource": attachment.to_resource(),
        "jobFragment": fragment,
    }
    if args.output == "json":
        print_json(result)
    else:
        print(f"Public link: {attachment.link_id}")
        print(f"Port: {attachment.port}")
        print_json(fragment)
    return 0


def cmd_registry_prune(args: argparse.Namespace) -> int:
    config = load_config(args)
    print_json(
        run_registry_prune(
            config,
            execute=bool(args.execute),
            repository_prefix=args.repository_prefix,
            evict_lru=bool(args.evict_lru),
        )
    )
    return 0


def run_registry_prune(
    config: DeploymentConfig,
    *,
    execute: bool,
    repository_prefix: str = "",
    evict_lru: bool = False,
) -> dict[str, Any]:
    """Age retention for image repositories, reference retention for the rest.

    The snapshot and environment repositories are excluded from the age rules
    and pruned by reference (docs/images.md). With ``evict_lru`` and
    the registry volume above its cleanup threshold, least-recently-used
    managed images are evicted down to the target first, so their
    environments are pruned in the same run. Callers hold the registry
    maintenance lock; this function never garbage collects.
    """

    client = RegistryClient(config.registry_url)
    usage_store = RegistryUsageStore(config.registry_usage_file())
    usage_snapshot = usage_store.snapshot()
    usage_records = usage_snapshot.records
    reference_repositories = _reference_retained_repositories(config)
    cache_policy = None
    excluded_repositories = list(reference_repositories.values())
    if config.builder.buildx_cache_ref:
        from .build_cache import RegistryBuildCache
        cache_policy = RegistryBuildCache(
            config.builder.buildx_cache_ref, registry_url=config.registry_url,
            max_bytes=config.builder.buildx_cache_max_bytes,
            max_entries=config.builder.buildx_cache_max_entries,
            max_age_seconds=config.builder.buildx_cache_max_age_seconds,
        )
        excluded_repositories.append(cache_policy.repository)
    plan = registry_prune_plan(
        client,
        keep_per_repository=config.registry_keep_per_repository,
        repository_prefix=repository_prefix,
        max_age_days=config.registry_retention_days,
        usage_records=usage_records,
        active_leases=usage_snapshot.leases,
        usage_generation=usage_snapshot.generation,
        exclude_repositories=excluded_repositories,
    )
    plan["execute"] = bool(execute)
    plan["usage_file"] = str(config.registry_usage_file())
    plan["image_file"] = str(config.image_file())
    image_records = [RegistryTag(**item) for item in plan["tags"]]
    removed_images = {(item["repository"], item["tag"]) for item in plan["delete"]}
    deleted: list[RegistryTag] = []
    if execute:
        for attempt in range(3):
            usage_snapshot = usage_store.snapshot()
            usage_records = usage_snapshot.records
            records = list_registry_tags(
                client,
                repository_prefix=repository_prefix,
                exclude_repositories=excluded_repositories,
            )
            records = apply_registry_usage(records, usage_records)
            candidates = select_prune_candidates(
                records,
                keep_per_repository=config.registry_keep_per_repository,
                max_age_days=config.registry_retention_days,
                use_last_used_at=True,
                active_leases=usage_snapshot.leases,
            )
            try:
                deleted = execute_registry_prune(
                    client,
                    candidates,
                    usage_store=usage_store,
                    expected_usage_generation=usage_snapshot.generation,
                    all_records=records,
                )
                break
            except RegistryUsageGenerationChanged:
                if attempt == 2:
                    raise
                continue
        image_records = records
        removed_images = {(item.repository, item.tag) for item in deleted}
        plan["deleted"] = [item.to_dict() for item in deleted]
        plan["usage_generation"] = usage_snapshot.generation
        plan["active_lease_count"] = len(usage_snapshot.leases)
        removed = _remove_image_records_for_registry_tags(
            config.image_file(),
            {(record.repository, record.tag) for record in deleted},
        )
        removed.extend(
            _remove_stale_private_build_image_records(
                config.image_file(),
                client,
            )
        )
        plan["removed_image_records"] = [
            item.to_dict() for item in _dedupe_image_records(removed)
        ]
    evicted: list[RegistryTag] = []
    usage = registry_disk_usage(config) if evict_lru else None
    if usage is not None and usage.cleanup_needed and not repository_prefix:
        eviction, evicted, evicted_records = _run_lru_eviction(
            config,
            client,
            usage_store,
            images=[
                record
                for record in image_records
                if (record.repository, record.tag) not in removed_images
            ],
            usage=usage,
            execute=execute,
        )
        plan["lru_eviction"] = eviction
        if execute:
            removed_images |= {(item.repository, item.tag) for item in evicted}
            plan.setdefault("removed_image_records", []).extend(
                item.to_dict() for item in evicted_records
            )
        else:
            removed_images |= {
                (item["repository"], tag)
                for item in eviction["evict_sample_all"]
                for tag in item["tags"]
            }
        eviction.pop("evict_sample_all", None)
    reference = _run_reference_retention(
        config,
        client,
        usage_store,
        repositories=reference_repositories,
        # A dry run treats its planned deletions as already gone.
        remaining_images=[
            record
            for record in image_records
            if (record.repository, record.tag) not in removed_images
        ],
        repository_prefix=repository_prefix,
        execute=execute,
    )
    plan["reference_retention"] = reference
    cache_deleted = 0
    if cache_policy is not None and (
        not repository_prefix or cache_policy.repository.startswith(repository_prefix)
    ):
        try:
            plan["build_cache"] = cache_policy.prune(execute=execute)
            cache_deleted = plan["build_cache"].get("deleted_manifests", 0)
        except (OSError, ValueError, RuntimeError) as exc:
            # A disposable cache must not prevent image/reference maintenance.
            plan["build_cache"] = {"error": type(exc).__name__, "deleted_manifests": 0}
    if execute:
        deleted_manifests = len(
            {(item.repository, item.digest) for item in (*deleted, *evicted)}
        )
        deleted_manifests += sum(
            item["deleted_manifests"] for item in reference["decisions"]
        )
        deleted_manifests += cache_deleted
        plan["deleted_manifest_count"] = deleted_manifests
        try:
            state = record_registry_prune(
                config.registry_maintenance_state_file(), deleted=deleted_manifests
            )
            state.pop("evicted_images", None)
            plan["maintenance_state"] = state
        except OSError as exc:
            plan["maintenance_state_error"] = str(exc)
    usage = registry_disk_usage(config)
    plan["registry_disk"] = usage.to_dict() if usage is not None else None
    return plan


def _run_lru_eviction(
    config: DeploymentConfig,
    client: RegistryClient,
    usage_store: RegistryUsageStore,
    *,
    images: list[RegistryTag],
    usage: RegistryDiskUsage,
    execute: bool,
) -> tuple[dict[str, Any], list[RegistryTag], list[ImageRecord]]:
    """Evict managed images, oldest use first, down to the target usage."""

    grace = config.registry_reference_grace_seconds
    usage_snapshot = usage_store.snapshot()
    data_dir = (
        config.registry_data_dir()
        if config.registry_store.kind == "filesystem"
        and config.registry_data_dir().is_dir()
        else None
    )
    routing_store = open_routing_store(config.routing_file())
    environments = (
        (ImageEnvironmentIndex(client),
         EnvironmentBlobIndex(client, config.immutable_environments.repository))
        if config.immutable_environments is not None
        else None
    )

    def blobs(repository: str, digest: str) -> dict[str, int]:
        result = manifest_blob_sizes(client, repository, digest)
        if environments is not None:
            roots, environment_blobs = environments
            try:
                result.update(environment_blobs.blobs(roots.root(repository, digest)))
            except (RegistryRequestError, ValueError):
                # An unreadable environment only makes the projection
                # undercount what evicting this image frees.
                pass
        return result

    # Chunk store M2: a dispatched image's bytes are in the chunk store; its
    # OCI goes by OCI release, which remembers its tags (plan §3.3, §5.4).
    from .gateway.image_roots import retention_view
    _mapped_roots, dispatched = retention_view(config.image_file())
    now = utc_now()
    plan = select_lru_evictions(
        managed_images(
            [record for record in images if (record.repository, record.digest) not in dispatched],
            tag_time=RegistryTagClock(data_dir, usage_snapshot.records),
            blobs=blobs,
        ),
        used_bytes=usage.used_bytes,
        target_used_bytes=usage.target_used_bytes,
        grace_seconds=grace,
        live=routing_image_identities(routing_store),
        leased_digests=usage_snapshot.active_lease_digests(),
        now=now,
    )
    summary = plan.to_dict()
    summary["evict_sample_all"] = [
        {"repository": image.repository, "tags": [tag.tag for tag in image.tags]}
        for image in plan.evict
    ]
    if not execute or not plan.evict:
        return summary, [], []
    fresh = routing_image_identities(routing_store)
    evicted = execute_reference_prune(
        client,
        plan.records,
        usage_store=usage_store,
        still_unreferenced=lambda record: not image_is_referenced(
            ManagedImage(record.repository, record.digest, (record,), None), fresh,
        ),
        unused_since=now - timedelta(seconds=grace),
    )
    # A later create must rebuild or re-import the image, never resolve a
    # gateway record to the deleted manifest.
    removed = _remove_image_records_for_registry_tags(
        config.image_file(),
        {(record.repository, record.tag) for record in evicted},
    )
    if evicted:
        try:
            record_image_evictions(
                config.registry_maintenance_state_file(),
                [{"image_id": item.id, "tag": item.tag} for item in removed],
            )
        except OSError as exc:
            summary["tombstone_error"] = str(exc)
    summary["evicted_images"] = len({(item.repository, item.digest) for item in evicted})
    summary["evicted_tags"] = len(evicted)
    print(
        "registry disk pressure evicted "
        f"{summary['evicted_images']} least-recently-used managed images",
        file=sys.stderr,
    )
    return summary, evicted, removed


def _reference_retained_repositories(config: DeploymentConfig) -> dict[str, str]:
    repositories: dict[str, str] = {}
    if config.snapshot_store.kind == "registry":
        repositories[SNAPSHOT_REASON] = config.sandbox.storage_native_repository
    if config.immutable_environments is not None:
        repositories[ENVIRONMENT_REASON] = config.immutable_environments.repository
    return repositories


def _run_reference_retention(
    config: DeploymentConfig,
    client: RegistryClient,
    usage_store: RegistryUsageStore,
    *,
    repositories: dict[str, str],
    remaining_images: list[RegistryTag],
    repository_prefix: str,
    execute: bool,
) -> dict[str, Any]:
    grace = config.registry_reference_grace_seconds
    result: dict[str, Any] = {"grace_seconds": grace, "decisions": []}
    if not repositories:
        return result
    catalog = set(client.catalog())
    usage_snapshot = usage_store.snapshot()
    leased = usage_snapshot.active_lease_digests()
    data_dir = (
        config.registry_data_dir()
        if config.registry_store.kind == "filesystem"
        and config.registry_data_dir().is_dir()
        else None
    )
    tag_time = RegistryTagClock(data_dir, usage_snapshot.records)
    now = utc_now()

    def present(reason: str) -> bool:
        repository = repositories.get(reason, "")
        return repository in catalog and repository.startswith(repository_prefix)

    def decide(reason: str, live: set[str]) -> ReferenceRetentionDecision:
        return select_unreferenced(
            list_repository_tags(client, repositories[reason]),
            reason=reason,
            repository=repositories[reason],
            live=live,
            grace_seconds=grace,
            tag_time=tag_time,
            leased_digests=leased,
            now=now,
        )

    def skip(reason: str, message: str) -> ReferenceRetentionDecision:
        return ReferenceRetentionDecision(
            reason=reason, repository=repositories[reason], skipped=message,
        )

    outcomes: list[tuple[ReferenceRetentionDecision, list[RegistryTag]]] = []
    if present(SNAPSHOT_REASON):
        routing_store = open_routing_store(config.routing_file())
        try:
            decision = decide(SNAPSHOT_REASON, snapshot_live_identities(routing_store))
        except ValueError as exc:
            decision = skip(SNAPSHOT_REASON, f"snapshot liveness unknown: {exc}")
        deleted_snapshots: list[RegistryTag] = []
        if execute and decision.delete:
            # Revalidate against references committed while the repository
            # was listed; a route adopting an old snapshot also leases it.
            fresh = snapshot_live_identities(routing_store)
            deleted_snapshots = execute_reference_prune(
                client, decision, usage_store=usage_store,
                still_unreferenced=lambda record: (
                    record.digest not in fresh and record.tag not in fresh
                ),
            )
        outcomes.append((decision, deleted_snapshots))
    if present(ENVIRONMENT_REASON):
        environment_repository = repositories[ENVIRONMENT_REASON]
        excluded = set(repositories.values())
        index = ImageEnvironmentIndex(client)
        # Chunk store M2 (plan §3.3): converted and dispatched roots stay live on
        # their image_roots rows; a dispatched image's annotation no longer counts.
        from .gateway.image_roots import retention_view
        mapped_roots, dispatched = retention_view(config.image_file())
        if repository_prefix:
            decision = skip(
                ENVIRONMENT_REASON, "a repository prefix limits the managed image scan",
            )
        else:
            try:
                live = environment_live_identities(
                    client,
                    environment_repository,
                    index.roots(
                        record
                        for record in remaining_images
                        if record.repository not in excluded
                        and (record.repository, record.digest) not in dispatched
                    ) | mapped_roots,
                )
                decision = hold_unrecorded_conversions(decide(ENVIRONMENT_REASON, live), tag_time, now)
                if decision.delete:
                    decision = replace(
                        decision,
                        delete_layer_bytes=manifest_layer_bytes(
                            client,
                            environment_repository,
                            (record.digest for record in decision.delete),
                        ),
                    )
            except (RegistryRequestError, ValueError) as exc:
                decision = skip(
                    ENVIRONMENT_REASON, f"environment liveness unknown: {exc}",
                )
        deleted_environments: list[RegistryTag] = []
        if execute and decision.delete:
            # An image pushed since the scan may annotate an old root, and a
            # row may have been recorded or switched since.
            mapped_roots, dispatched = retention_view(config.image_file())
            fresh = environment_live_identities(
                client,
                environment_repository,
                index.roots(
                    record
                    for repository in client.catalog()
                    if repository not in excluded
                    for record in list_repository_tags(client, repository)
                    if (record.repository, record.digest) not in dispatched
                ) | mapped_roots,
            )
            deleted_environments = execute_reference_prune(
                client, decision, usage_store=usage_store,
                still_unreferenced=still_unreferenced_environment(
                    fresh, tag_time, now - timedelta(seconds=grace),
                ),
            )
        outcomes.append((decision, deleted_environments))
    for decision, deleted in outcomes:
        item = decision.to_dict()
        if execute:
            item["deleted_manifests"] = len({record.digest for record in deleted})
            item["deleted_tags"] = len(deleted)
        result["decisions"].append(item)
    return result


def _remove_image_records_for_registry_tags(
    image_file: Path,
    registry_tags: set[tuple[str, str]],
) -> list[ImageRecord]:
    if not registry_tags:
        return []
    store = ImageStore(image_file)
    records = store.load()
    tags_to_remove = [
        record.tag
        for record in records.values()
        if registry_repository_tag_from_image_ref(record.tag) in registry_tags
    ]
    return store.delete_by_tags(tags_to_remove)


def _remove_stale_private_build_image_records(
    image_file: Path,
    client: RegistryClient,
) -> list[ImageRecord]:
    from .gateway.image_roots import released_lookup
    store = ImageStore(image_file)
    records = store.load()
    tags_to_remove: list[str] = []
    released = released_lookup(image_file)
    for record in records.values():
        if not _image_record_is_pushed_private_build(record, client.base_url):
            continue
        parsed = registry_repository_tag_from_image_ref(record.tag)
        if parsed is None:
            continue
        try:
            exists = client.tag_exists(*parsed)
        except (OSError, ValueError, RegistryRequestError):
            continue
        # Chunk store M2: OCI release deleted a released image's tags, not the image.
        if not exists and not released(parsed[0], parsed[1], record.manifest_digest):
            tags_to_remove.append(record.tag)
    return store.delete_by_tags(tags_to_remove)


def _image_record_is_pushed_private_build(
    record: ImageRecord,
    registry_url: str,
) -> bool:
    return bool(
        record.pushed
        and record.source.startswith("build:")
        and _image_ref_uses_private_registry(record.tag, registry_url)
    )


def _image_ref_uses_private_registry(image_ref: str, registry_url: str) -> bool:
    host = registry_host_from_image_ref(image_ref)
    if not host:
        return False
    registry_host = urlparse(registry_url).netloc
    allowed = {
        "ucloud-sandbox-registry:5000",
        "localhost:5000",
        "127.0.0.1:5000",
    }
    if registry_host:
        allowed.add(registry_host)
    return host in allowed


def _dedupe_image_records(records: list[ImageRecord]) -> list[ImageRecord]:
    deduped: dict[str, ImageRecord] = {}
    for record in records:
        deduped[record.id] = record
    return [deduped[key] for key in sorted(deduped)]


def cmd_submit_vm(args: argparse.Namespace) -> int:
    config = load_config(args)
    if not ucloud_settings(config).project_id:
        raise ValueError("provider.scope_id is required")

    options, seed = vm_submission_options_from_args(args, config)
    payload = options.bulk_payload()
    result: dict[str, Any] = {
        "projectId": ucloud_settings(config).project_id,
        "execute": args.execute,
        "role": args.role,
        "seed": seed,
        "hostname": options.hostname,
        "privateUrl": f"http://{options.hostname}:8090",
        "nodeId": options.hostname,
        "nodeUrl": f"http://{options.hostname}:8090",
        "publicLinkId": options.public_link_id,
        "publicLinkPort": (
            options.public_link_port if options.public_link_id else None
        ),
        "fileMounts": [
            {"path": mount.path, "readOnly": mount.read_only}
            for mount in options.file_mounts
        ],
        "payload": payload,
    }

    if args.execute:
        client = UCloudClient(SessionStore(Path(ucloud_settings(config).session_file)))
        response = client.submit_jobs(ucloud_settings(config).project_id, payload)
        result["response"] = response
        job_ids = submitted_job_ids(response)
        result["jobIds"] = job_ids

    if args.output == "json":
        print_json(result)
    else:
        print(f"Project: {ucloud_settings(config).project_id}")
        print(f"Role: {args.role}")
        print(f"Name: {options.name}")
        print(f"Hostname: {options.hostname}")
        print(f"Private network: {options.private_network_id or ''}")
        print(f"Public link: {options.public_link_id or ''}")
        if options.public_link_id:
            print(f"Public link port: {options.public_link_port}")
        if options.file_mounts:
            print("File mounts:")
            for mount in options.file_mounts:
                mode = "ro" if mount.read_only else "rw"
                print(f"- {mount.path} ({mode})")
        print(f"Application: {options.application.name}:{options.application.version}")
        print(
            "Product: "
            f"{options.product.provider}/{options.product.category}/{options.product.id}"
        )
        print(f"Disk: {options.disk_gb} GB")
        print(f"SSH enabled: {options.ssh_enabled}")
        print(f"Mode: {'execute' if args.execute else 'dry-run'}")
        if args.execute:
            job_ids = result.get("jobIds", [])
            print(
                f"Submitted job ids: {', '.join(job_ids) if job_ids else '(none returned)'}"
            )
            if job_ids:
                if options.ssh_enabled:
                    init_role = "builder" if args.role == "builder" else "sandbox"
                    print(
                        "Next: "
                        "sandboxes init-vm "
                        f"--config {args.config} {job_ids[0]} "
                        f"--role {init_role} --package-spec <node-bundle>"
                    )
                else:
                    print(
                        "Next: wait for the VM to start, then use the supported "
                        "UCloud VM access channel for post-boot init."
                    )
        else:
            print_json(payload)
            print("Dry-run only. Re-run with --execute to submit the VM job.")
    return 0


def cmd_open_vm_web(args: argparse.Namespace) -> int:
    config = load_config(args)
    if not ucloud_settings(config).project_id:
        raise ValueError("provider.scope_id is required")
    if args.port < 1 or args.port > 65535:
        raise ValueError("port must be in [1, 65535].")
    if args.rank < 0:
        raise ValueError("rank cannot be negative.")

    client = UCloudClient(SessionStore(Path(ucloud_settings(config).session_file)))
    response = client.open_interactive_session(
        ucloud_settings(config).project_id,
        args.job_id,
        session_type="WEB",
        rank=args.rank,
        port=args.port,
    )
    if args.output == "json":
        print_json(response)
    else:
        print(
            f"Opened VM web session for job {args.job_id} rank {args.rank} port {args.port}."
        )
        for item in response.get("responses", []):
            session = item.get("session") if isinstance(item, dict) else None
            if isinstance(session, dict) and session.get("redirectClientTo"):
                print(f"URL: {session['redirectClientTo']}")
    return 0


def cmd_deploy_all_in_one(args: argparse.Namespace) -> int:
    config = load_config(args)
    settings = ucloud_settings(config)
    if not settings.project_id:
        raise ValueError("provider.scope_id is required")
    if not settings.private_network_id:
        raise ValueError("provider.private_network_id is required")

    client: UCloudClient | None = None

    def get_client() -> UCloudClient:
        nonlocal client
        if client is None:
            client = UCloudClient(SessionStore(Path(settings.session_file)))
        return client

    payload: dict[str, Any] | None = None

    def get_payload() -> dict[str, Any]:
        nonlocal payload
        if payload is None:
            payload = get_client().retrieve_job(
                settings.project_id,
                args.job_id,
                include_updates=True,
            )
        return payload

    ssh_command = args.ssh_command
    if not ssh_command and args.execute:
        init_plan = bootstrap_access_from_payload(get_payload())
        if not init_plan.runnable or not init_plan.command:
            raise ValueError(init_plan.reason)
        ssh_command = init_plan.command

    plan = AllInOneDeployPlan(
        job_id=args.job_id,
        config=config,
        local_wheel=args.wheel.expanduser().resolve(),
        local_direct_runsc=args.direct_runsc.expanduser().resolve(),
        local_managed_init=args.managed_init.expanduser().resolve(),
        local_storage_native_manifest=(
            args.storage_native_manifest.expanduser().resolve()
        ),
    )
    script = render_remote_deploy_script(plan)

    result: dict[str, Any] = {
        "plan": plan.to_dict(),
        "sshCommand": ssh_command,
        "copySession": not args.no_copy_session,
        "openPublicLinks": not args.no_open_public_links,
        "execute": args.execute,
        "stagedFiles": [],
        "registeredSshKey": None,
        "openWeb": [],
    }

    if args.output == "script":
        print(script, end="" if script.endswith("\n") else "\n")
        return 0

    if args.execute:
        if not ssh_command:
            raise ValueError(
                "--ssh-command is required when UCloud job updates do not expose SSH."
            )
        timeout = max(1, int(args.timeout_seconds))
        staged_wheel = stage_file_over_ssh(
            ssh_command,
            plan.local_wheel,
            plan.remote_wheel_path,
            timeout_seconds=timeout,
            private_key_file=args.ssh_private_key_file,
        )
        result["stagedFiles"].append(
            {
                "localPath": str(plan.local_wheel),
                "remotePath": plan.remote_wheel_path,
                "result": staged_wheel.to_dict(),
            }
        )
        if plan.local_direct_runsc is not None:
            staged_direct_runsc = stage_file_over_ssh(
                ssh_command,
                plan.local_direct_runsc,
                plan.remote_direct_runsc_path,
                mode="0755",
                timeout_seconds=timeout,
                private_key_file=args.ssh_private_key_file,
            )
            result["stagedFiles"].append(
                {
                    "localPath": str(plan.local_direct_runsc),
                    "remotePath": plan.remote_direct_runsc_path,
                    "result": staged_direct_runsc.to_dict(),
                }
            )
        if plan.local_direct_runsc is not None:
            companions = distribution_files(
                plan.local_direct_runsc, plan.direct_runsc_commit
            )
            companions.append(
                (
                    plan.local_direct_runsc.parent / "build-manifest.json",
                    "build-manifest.json",
                )
            )
            for local_path, relative in companions:
                remote_path = str(
                    PurePosixPath(plan.remote_direct_runsc_path).parent / relative
                )
                staged = stage_file_over_ssh(
                    ssh_command,
                    local_path,
                    remote_path,
                    mode="0644" if relative == "build-manifest.json" else "0755",
                    timeout_seconds=timeout,
                    private_key_file=args.ssh_private_key_file,
                )
                result["stagedFiles"].append(
                    {
                        "localPath": str(local_path),
                        "remotePath": remote_path,
                        "result": staged.to_dict(),
                    }
                )
        if plan.local_managed_init is not None:
            staged_managed_init = stage_file_over_ssh(
                ssh_command,
                plan.local_managed_init,
                plan.remote_managed_init_path,
                mode="0755",
                timeout_seconds=timeout,
                private_key_file=args.ssh_private_key_file,
            )
            result["stagedFiles"].append(
                {
                    "localPath": str(plan.local_managed_init),
                    "remotePath": plan.remote_managed_init_path,
                    "result": staged_managed_init.to_dict(),
                }
            )
        if plan.local_storage_native_manifest is not None:
            from .deploy import storage_native_build_artifacts

            storage_artifacts = storage_native_build_artifacts(
                plan.local_storage_native_manifest
            )
            for local_path, remote_path, mode in (
                (
                    storage_artifacts.backend,
                    plan.remote_storage_native_backend_path,
                    "0755",
                ),
                (
                    storage_artifacts.manifest,
                    plan.remote_storage_native_manifest_path,
                    "0644",
                ),
                (
                    storage_artifacts.license,
                    plan.remote_storage_native_license_path,
                    "0644",
                ),
            ):
                staged_storage_file = stage_file_over_ssh(
                    ssh_command,
                    local_path,
                    remote_path,
                    mode=mode,
                    timeout_seconds=timeout,
                    private_key_file=args.ssh_private_key_file,
                )
                result["stagedFiles"].append(
                    {
                        "localPath": str(local_path),
                        "remotePath": remote_path,
                        "result": staged_storage_file.to_dict(),
                    }
                )
        if not args.no_copy_session:
            local_session = Path(settings.session_file).expanduser()
            staged_session = stage_file_over_ssh(
                ssh_command,
                local_session,
                plan.staged_session_file,
                mode="0600",
                timeout_seconds=timeout,
                private_key_file=args.ssh_private_key_file,
            )
            result["stagedFiles"].append(
                {
                    "localPath": str(local_session),
                    "remotePath": plan.staged_session_file,
                    "result": staged_session.to_dict(),
                }
            )
        remote_run = run_remote_script_over_ssh(
            ssh_command,
            script,
            timeout_seconds=timeout,
            private_key_file=args.ssh_private_key_file,
        )
        result["remoteRun"] = remote_run.to_dict()

        public_key = read_remote_text_over_ssh(
            ssh_command,
            plan.init_authorized_key_file,
            timeout_seconds=timeout,
            private_key_file=args.ssh_private_key_file,
        ).strip()
        existing = find_ucloud_ssh_key(get_client().browse_ssh_keys(), public_key)
        response: dict[str, Any] | None = None
        create_timeout = False
        if existing is None:
            try:
                response = get_client().create_ssh_key(
                    title=args.ssh_key_title
                    or f"ucloud-sandboxes gateway init {config.deployment_id}",
                    key=public_key,
                )
            except TimeoutError:
                create_timeout = True
            existing = find_ucloud_ssh_key(get_client().browse_ssh_keys(), public_key)
            if existing is None and create_timeout:
                raise UCloudError(
                    "Timed out while creating the UCloud SSH key, and a follow-up "
                    "browse did not find it."
                )
        result["registeredSshKey"] = {
            "present": existing is not None,
            "created": response is not None or create_timeout,
            "timedOutAfterCreate": create_timeout,
            "id": existing.get("id") if isinstance(existing, dict) else None,
            "title": (
                existing.get("specification", {}).get("title")
                if isinstance(existing.get("specification"), dict)
                else None
            )
            if isinstance(existing, dict)
            else None,
        }

        if not args.no_open_public_links:
            for port in (config.gateway_port, config.relay_port):
                response = get_client().open_interactive_session(
                    settings.project_id,
                    args.job_id,
                    session_type="WEB",
                    rank=0,
                    port=port,
                )
                result["openWeb"].append({"port": port, "response": response})

    if args.output == "json":
        print_json(result)
    else:
        print(f"Project: {settings.project_id}")
        print(f"Job: {args.job_id}")
        print(f"Deployment: {config.deployment_id}")
        print(f"Version: {plan.package_version}")
        print(f"Wheel: {plan.local_wheel}")
        print(f"Remote wheel: {plan.remote_wheel_path}")
        print(f"Private gateway host: {config.gateway_private_host}")
        print(f"Worker registry: {config.registry_worker_url}")
        print(f"Mode: {'execute' if args.execute else 'dry-run'}")
        if args.execute:
            print(
                "Services converged: gateway, relay, registry, registry prune, registry GC, autoscaler"
            )
            if result["registeredSshKey"]:
                key = result["registeredSshKey"]
                print(f"Gateway init SSH key: {key.get('id') or '(present)'}")
            opened = [str(item["port"]) for item in result["openWeb"]]
            if opened:
                print(f"Opened VM web ports: {', '.join(opened)}")
        else:
            print(
                "Dry-run only. Re-run with --execute to stage files and restart services."
            )
            print("Use --output script to inspect the exact remote install script.")
    return 0


def cmd_heartbeats(args: argparse.Namespace) -> int:
    config = load_config(args)
    control_state_file = config.control_state_file()
    heartbeats = ControlStateStore(control_state_file).load_heartbeats()
    nodes = [heartbeat_to_dict(heartbeats[job_id]) for job_id in sorted(heartbeats)]
    if args.output == "json":
        print_json({"controlStateFile": str(control_state_file), "nodes": nodes})
    else:
        print(f"Control state: {control_state_file}")
        if not nodes:
            print("No heartbeats found.")
        for node in nodes:
            total = node.get("total_resources", {})
            used = node.get("used_resources", {})
            print(
                f"- node={node['node_id']} job={node['job_id']} "
                f"active={node['active_sandboxes']} "
                f"url={node.get('node_url') or ''} "
                f"capabilities={','.join(node.get('capabilities', []))} "
                f"used={resource_summary(used)} "
                f"total={resource_summary(total)} "
                f"updated={node['updated_at']}"
            )
    return 0


def reject_mutating_jobs_fixture(
    args: argparse.Namespace,
    *,
    execution_requested: bool,
) -> None:
    if execution_requested and getattr(args, "jobs_file", None) is not None:
        raise ValueError(
            "--jobs-file is dry-run only and cannot be combined with --execute"
        )


def cmd_autoscaler(args: argparse.Namespace) -> int:
    config = load_config(args)
    telemetry = telemetry_from_config(config, "ucloud-sandboxes-autoscaler")
    provider = compute_provider_from_args(args, config)
    if not provider.scope_id:
        raise ValueError("provider.scope_id is required")
    route_file = config.routing_file()
    metrics_file = config.metrics_path()
    metrics_store = MetricsStore(metrics_file)
    interval = config.autoscaler_interval_seconds
    cycle = 0
    last_registry_disk_state = "ok"
    observed_vm_keys: dict[str, tuple[object, ...]] = {}
    execution_requested = bool(args.execute)
    reject_mutating_jobs_fixture(args, execution_requested=execution_requested)
    provider_state = (
        AutoscalerStateStore(config.autoscaler_state_file())
        if execution_requested
        else None
    )
    registry_usage_store = (
        RegistryUsageStore(config.registry_usage_file())
        if execution_requested
        else None
    )
    process_lock: AutoscalerProcessLock | None = (
        provider_state.process_lock() if provider_state is not None else None
    )
    bootstrap_coordinator = (
        _VmBootstrapCoordinator(
            max(1, config.autoscaler_max_init_per_cycle),
            metrics_store,
            telemetry=telemetry,
        )
        if (args.execute and not args.once and config.autoscaler_max_init_per_cycle > 0)
        else None
    )

    def assert_process_fence() -> None:
        if process_lock is None or not process_lock.held:
            raise AutoscalerStateError("autoscaler controller lock is not held")

    try:
        while True:
            cycle += 1
            if process_lock is not None and not process_lock.held:
                process_lock.acquire(blocking=False)
            if (
                args.once
                and execution_requested
                and process_lock is not None
                and not process_lock.held
            ):
                raise AutoscalerStateError(
                    "another local autoscaler process holds the controller lock"
                )
            controller_active = bool(process_lock is not None and process_lock.held)
            routing_store = open_routing_store(route_file)
            orphaned_migrations_terminalized = []
            if controller_active and execution_requested:
                assert_process_fence()
                orphaned_migrations_terminalized = (
                    routing_store.terminalize_orphaned_sandbox_migrations(
                        max_count=(
                            config.autoscaler_max_orphaned_migration_reconciles_per_cycle
                        )
                    )
                )
            routing_state = routing_store.load()
            pending_snapshot = list(routing_state.pending.values())
            capacity_pending_snapshot = [
                item for item in pending_snapshot if item.is_capacity_demand
            ]
            pending_image_build_snapshot = list(routing_state.image_builds.values())
            prepared_builder_snapshot = list(routing_state.prepared_builders.values())
            program_request_snapshot = routing_store.program_requests_readonly()
            demand = sandbox_demand_from_routing_state(routing_state)
            route_reservations = sandbox_route_reservations(
                routing_state.sandboxes.values()
            )
            pending_image_builds = len(pending_image_build_snapshot)
            prepared_builder_count = sum(
                item.count for item in prepared_builder_snapshot
            )
            with telemetry.span(
                "autoscaler.reconcile",
                attributes={
                    "autoscaler.cycle": cycle,
                    "autoscaler.controller_active": controller_active,
                    "autoscaler.execute": execution_requested,
                    "autoscaler.pending_sandboxes": len(pending_snapshot),
                    "autoscaler.pending_image_builds": pending_image_builds,
                },
            ) as reconcile_span:
                result = run_reconcile_cycle(
                    config,
                    args,
                    provider=provider,
                    demand=demand,
                    pending_image_builds=pending_image_builds,
                    prepared_builder_count=prepared_builder_count,
                    metrics_store=metrics_store,
                    provider_state=provider_state,
                    provider_mutations_allowed=controller_active,
                    route_reservations=route_reservations,
                    sandbox_routes=tuple(routing_state.sandboxes.values()),
                    program_requests=tuple(program_request_snapshot),
                    pending_wake_sandbox_ids={
                        item.sandbox_id.removeprefix("__wake__:")
                        for item in pending_snapshot
                        if item.sandbox_id.startswith("__wake__:")
                    },
                    bootstrap_coordinator=bootstrap_coordinator,
                    provider_fence=assert_process_fence,
                    telemetry=telemetry,
                    routing_store=routing_store,
                )
                reconcile_span.set_attributes(
                    {
                        "autoscaler.create_count": len(
                            result.get("submittedJobIds", [])
                        ),
                        "autoscaler.stop_count": len(result.get("stopJobIds", [])),
                    }
                )
            removed_routes = []
            consumed_pending_demand = []
            consumed_pending_image_builds = []
            consumed_prepared_builders = []
            if controller_active:
                removed_routes = _delete_lost_routes(
                    routing_store, result, config.policy, stale=bool(args.execute),
                )
                if registry_usage_store is not None:
                    for removed_route in removed_routes:
                        release_registry_route_references(
                            registry_usage_store,
                            removed_route,
                            deployment_id=config.deployment_id,
                        )
                if controller_active and result.get(
                    "sandboxCapacityOperationSucceeded"
                ):
                    consumed_pending_demand = routing_store.consume_pending_demand(
                        capacity_pending_snapshot
                    )
                if controller_active and result.get(
                    "builderCapacityOperationSucceeded"
                ):
                    consumed_pending_image_builds = (
                        routing_store.consume_pending_image_builds(
                            pending_image_build_snapshot
                        )
                    )
                    consumed_prepared_builders = (
                        routing_store.consume_prepared_builders(
                            prepared_builder_snapshot
                        )
                    )
            result["cycle"] = cycle
            result["routeFile"] = str(route_file)
            result["metricsFile"] = str(metrics_file)
            result["autoscalerStateFile"] = (
                str(provider_state.path) if provider_state is not None else ""
            )
            result["controllerLockHeld"] = controller_active
            result["consumedPendingDemand"] = [
                item.to_dict() for item in consumed_pending_demand
            ]
            result["consumedPendingImageBuilds"] = [
                item.to_dict() for item in consumed_pending_image_builds
            ]
            result["consumedPreparedBuilders"] = [
                item.to_dict() for item in consumed_prepared_builders
            ]
            result["orphanedMigrationReconciles"] = [
                item.to_dict() for item in orphaned_migrations_terminalized
            ]
            result["removedRoutes"] = [route.to_dict() for route in removed_routes]
            # The gateway host's registry volume; the pressure unit acts on it.
            registry_disk = registry_disk_usage(config)
            result["registryDisk"] = (
                registry_disk.to_dict() if registry_disk is not None else None
            )
            registry_disk_state = registry_disk.state if registry_disk else "ok"
            if registry_disk is not None and registry_disk_state != "ok" and (
                registry_disk_state != last_registry_disk_state
                or cycle % REGISTRY_DISK_WARNING_CYCLES == 0
            ):
                print(
                    f"WARNING: registry disk {registry_disk.path} is "
                    f"{registry_disk.used_percent:.1f}% full (cleanup at "
                    f"{registry_disk.cleanup_percent:g}%, builds refused at "
                    f"{registry_disk.refuse_percent:g}%)",
                    file=sys.stderr,
                )
            last_registry_disk_state = registry_disk_state
            record_autoscaler_cycle(metrics_store, cycle=cycle, result=result)
            record_submitted_vm_metrics(metrics_store, cycle, result)
            record_observed_vm_metrics(metrics_store, cycle, result, observed_vm_keys)
            if args.output == "json":
                printable = dict(result)
                for key in (
                    "rawNodes",
                    "rawRetiredRoutes",
                    "rawSandboxNodes",
                    "rawBuilderNodes",
                    "rawDecision",
                    "rawBuilderDecision",
                    "rawCreateIntents",
                    "rawBootstrapIntents",
                ):
                    printable.pop(key, None)
                print_json(printable)
            else:
                print(
                    f"Autoscaler cycle {cycle}: "
                    f"pending_resources={resource_summary(demand.pending_resources.to_dict())} "
                    f"prepared_resources={resource_summary(demand.prepared_resources.to_dict())} "
                    f"prepared_builders={prepared_builder_count}"
                )
                print_reconcile(
                    result["rawSandboxNodes"],
                    result["rawDecision"],
                    Path(result["controlStateFile"]),
                    result["rawCreateIntents"],
                    tuple(result["stopJobIds"]),
                    result,
                )
            sys.stdout.flush()
            if args.once:
                return 0
            if bootstrap_coordinator is not None:
                bootstrap_coordinator.wait_for_activity(interval)
            else:
                time.sleep(interval)
    finally:
        if bootstrap_coordinator is not None:
            # The provider fence must remain held until every submitted SSH
            # init attempt has returned. Otherwise a replacement controller
            # can retry the same durable attempt while this process still runs.
            bootstrap_coordinator.shutdown(wait=True)
        if process_lock is not None:
            process_lock.release()
        telemetry.shutdown()


def _delete_lost_routes(
    routing_store: RoutingStore, result: dict[str, Any], policy: ScalePolicy, *, stale: bool,
) -> list[SandboxRoute]:
    """Delete the routes of workers known gone, as node_lost.

    Provider-confirmed termination, a probe-proven absent route and a vanished
    stale job end the guest's processes exactly as a proven reboot does: never
    a bare 404.
    """
    keys = ("prunedFinalHeartbeats", "definitelyTerminatedJobIds")
    removed = [*result.get("rawRetiredRoutes", ())]
    removed.extend(routing_store.delete_sandboxes_for_jobs_with_error(
        {str(job_id) for key in keys for job_id in result.get(key, [])}, terminal_error="node_lost",
    ))
    if stale:
        ttl = policy.heartbeat_ttl_seconds
        removed.extend(routing_store.delete_stale_sandboxes(
            active_job_ids={node.job_id for node in result["rawNodes"] if not node.job.is_final},
            active_node_ids={
                node.heartbeat.node_id for node in result["rawNodes"]
                if node.heartbeat is not None and node.heartbeat_fresh
            },
            older_than=utc_now() - timedelta(seconds=max(ttl * 3, ttl + 60)),
        ))
    return removed


def _post_node_drain(
    node_url: str,
    token: str,
    *,
    draining: bool = True,
    bearer_token: str | None = None,
    timeout_seconds: float = 10.0,
) -> dict[str, Any]:
    return _post_bounded_json(
        node_url,
        "/v1/drain",
        {"token": token, "draining": draining},
        bearer_token=bearer_token,
        invalid_url_error="node heartbeat has an invalid node URL",
        empty_token_error="node control bearer token cannot be empty",
        timeout_seconds=timeout_seconds,
        response_name="node drain",
    )[0]


def _post_gateway_sandbox_migration(
    gateway_url: str,
    sandbox_id: str,
    *,
    bearer_token: str | None = None,
    timeout_seconds: float = 3600.0,
    migration_id: str = "",
    soft_drain: bool = False,
) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    if migration_id:
        payload["migration_id"] = migration_id
    if soft_drain:
        payload["soft_drain"] = True
    return _post_bounded_json(
        gateway_url,
        f"/v1/sandboxes/{quote(sandbox_id, safe='')}/migration",
        payload,
        bearer_token=bearer_token,
        invalid_url_error="gateway control URL is invalid",
        empty_token_error="gateway control bearer token cannot be empty",
        timeout_seconds=timeout_seconds,
        response_name="gateway migration",
    )[0]


def _apply_soft_drain(
    decision: Any,
    nodes: list[SandboxNode],
    *,
    control_state: ControlStateStore,
    policy: ScalePolicy,
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    blocked_job_ids: set[str],
    pending_wake_sandbox_ids: set[str],
    gateway_url: str,
    bearer_token: str | None,
    execute: bool,
    assert_provider_fence: Callable[[], None],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    return _autoscaler_apply_soft_drain(
        decision,
        nodes,
        control_state=control_state,
        policy=policy,
        route_reservations=route_reservations,
        blocked_job_ids=blocked_job_ids,
        pending_wake_sandbox_ids=pending_wake_sandbox_ids,
        gateway_url=gateway_url,
        bearer_token=bearer_token,
        execute=execute,
        assert_provider_fence=assert_provider_fence,
        post_migration=_post_gateway_sandbox_migration,
    )


def _post_gateway_sandbox_detach(
    gateway_url: str,
    sandbox_id: str,
    *,
    bearer_token: str | None = None,
    timeout_seconds: float = 3600.0,
    if_cold: SandboxRoute | None = None,
) -> dict[str, Any]:
    return _post_bounded_json(
        gateway_url,
        f"/v1/sandboxes/{quote(sandbox_id, safe='')}/detach",
        {"if_cold": cold_offload_fence(if_cold)} if if_cold is not None else {},
        bearer_token=bearer_token,
        invalid_url_error="gateway control URL is invalid",
        empty_token_error="gateway control bearer token cannot be empty",
        timeout_seconds=timeout_seconds,
        response_name="gateway worker detach",
    )[0]


def _delete_gateway_sandbox(
    gateway_url: str,
    sandbox_id: str,
    *,
    bearer_token: str | None = None,
    timeout_seconds: float,
) -> dict[str, Any]:
    return _delete_bounded_json(
        gateway_url,
        f"/v1/sandboxes/{quote(sandbox_id, safe='')}",
        bearer_token=bearer_token,
        invalid_url_error="gateway control URL is invalid",
        empty_token_error="gateway control bearer token cannot be empty",
        timeout_seconds=timeout_seconds,
        response_name="gateway sandbox delete replay",
    )[0]


# A hung worker holds one bounded slot, never the cycle; the durable delete
# operation id makes an abandoned attempt safe to repeat.
_PENDING_DELETE_REPLAY_TIMEOUT_SECONDS = 30.0


def _delete_stuck_starts(
    items: list[StuckStart], *, bearer_token: str,
) -> list[dict[str, Any]]:
    return _autoscaler_delete_stuck_starts(
        items,
        bearer_token=bearer_token,
        delete_node_sandbox=_delete_bounded_json,
        timeout_seconds=_PENDING_DELETE_REPLAY_TIMEOUT_SECONDS,
    )


def _replay_pending_deletes(
    routes: list[SandboxRoute], *, skip_job_ids: set[str], provider_state: AutoscalerStateStore,
    deployment_id: str, budget: int, gateway_url: str, bearer_token: str | None,
) -> list[dict[str, Any]]:
    return _autoscaler_replay_pending_deletes(
        routes,
        skip_job_ids=skip_job_ids,
        provider_state=provider_state,
        deployment_id=deployment_id,
        budget=budget,
        gateway_url=gateway_url,
        bearer_token=bearer_token,
        delete_gateway_sandbox=_delete_gateway_sandbox,
        timeout_seconds=_PENDING_DELETE_REPLAY_TIMEOUT_SECONDS,
    )


def _probe_unreachable_node(
    heartbeat: NodeHeartbeat,
    bearer_token: str | None,
    heartbeat_ttl_seconds: int = 60,
) -> tuple[NodeHeartbeat | None, bool]:
    return _autoscaler_probe_unreachable_node(
        heartbeat,
        bearer_token,
        heartbeat_ttl_seconds,
        fetch_heartbeat=fetch_node_agent_heartbeat,
    )


def _probe_nodes(
    heartbeats: dict[str, NodeHeartbeat], bearer_token: str | None, ttl_seconds: int,
) -> dict[str, tuple[NodeHeartbeat | None, bool]]:
    return _autoscaler_probe_nodes(
        heartbeats,
        bearer_token,
        ttl_seconds,
        probe_one=_probe_unreachable_node,
    )


def _quarantine_unverified_guests(
    jobs: list[ProviderInstance],
    heartbeats: dict[str, NodeHeartbeat],
    *,
    control_state: ControlStateStore,
    policy: ScalePolicy,
    deployment_id: str,
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    execution_authorized: bool,
    bearer_token: str | None,
    routing_store: RoutingStore | None = None,
    retired_routes: list[SandboxRoute] | None = None,
) -> tuple[list[ProviderInstance], dict[str, NodeHeartbeat]]:
    return _autoscaler_quarantine_unverified_guests(
        jobs,
        heartbeats,
        control_state=control_state,
        policy=policy,
        deployment_id=deployment_id,
        route_reservations=route_reservations,
        execution_authorized=execution_authorized,
        bearer_token=bearer_token,
        routing_store=routing_store,
        retired_routes=retired_routes,
        probe_nodes_fn=_probe_nodes,
    )


def _observe_provider_nodes(
    *,
    jobs: list[ProviderInstance],
    provider: ComputeProvider,
    provider_state: AutoscalerStateStore | None,
    control_state: ControlStateStore,
    policy: ScalePolicy,
    deployment_id: str,
    route_reservations: dict[str, tuple[SandboxRoute, ...]],
    execution_authorized: bool,
    retrieve_history: bool,
    node_control_bearer_token: str | None = None,
    routing_store: RoutingStore | None = None,
) -> _ProviderObservation:
    return _autoscaler_observe_provider_nodes(
        jobs=jobs,
        provider=provider,
        provider_state=provider_state,
        control_state=control_state,
        policy=policy,
        deployment_id=deployment_id,
        route_reservations=route_reservations,
        execution_authorized=execution_authorized,
        retrieve_history=retrieve_history,
        node_control_bearer_token=node_control_bearer_token,
        routing_store=routing_store,
        probe_nodes_fn=_probe_nodes,
        quarantine_fn=_quarantine_unverified_guests,
    )


def _autoscaler_ports() -> AutoscalerPorts:
    return AutoscalerPorts(
        load_instances=load_instances_for_plan,
        read_required_token_file=read_required_token_file,
        post_node_drain=_post_node_drain,
        post_gateway_migration=_post_gateway_sandbox_migration,
        post_gateway_detach=_post_gateway_sandbox_detach,
        delete_gateway_sandbox=_delete_gateway_sandbox,
        delete_node_sandbox=_delete_bounded_json,
        probe_nodes=_probe_nodes,
        vm_init_options_for_node=vm_init_options_for_autoscaled_node,
        apply_bootstrap_requirements=apply_bootstrap_requirements,
        execute_bootstrap_phase=_execute_bootstrap_phase,
        compute_provider_from_args=compute_provider_from_args,
        node_to_dict=node_to_dict,
        scale_decision_to_dict=scale_decision_to_dict,
        dashboard_scale_policy_to_dict=dashboard_scale_policy_to_dict,
        vm_bootstrap_intent_to_dict=vm_bootstrap_intent_to_dict,
        apply_soft_drain=_apply_soft_drain,
        replay_pending_deletes=_replay_pending_deletes,
        delete_stuck_starts=_delete_stuck_starts,
        quarantine_unverified_guests=_quarantine_unverified_guests,
        pending_delete_timeout_seconds=_PENDING_DELETE_REPLAY_TIMEOUT_SECONDS,
    )


def run_reconcile_cycle(
    config: DeploymentConfig,
    args: argparse.Namespace,
    *,
    provider: ComputeProvider | None = None,
    demand: SandboxDemand,
    pending_image_builds: int | None = None,
    prepared_builder_count: int | None = None,
    metrics_store: MetricsStore | None = None,
    provider_state: AutoscalerStateStore | None = None,
    provider_mutations_allowed: bool = False,
    route_reservations: dict[str, tuple[SandboxRoute, ...]] | None = None,
    sandbox_routes: tuple[SandboxRoute, ...] = (),
    program_requests: tuple[ProgramRequestState, ...] = (),
    pending_wake_sandbox_ids: set[str] | None = None,
    bootstrap_coordinator: _VmBootstrapCoordinator | None = None,
    provider_fence: Callable[[], None] | None = None,
    telemetry: Telemetry | None = None,
    routing_store: RoutingStore | None = None,
) -> dict[str, Any]:
    return _autoscaler_run_reconcile_cycle(
        config,
        args,
        ports=_autoscaler_ports(),
        provider=provider,
        demand=demand,
        pending_image_builds=pending_image_builds,
        prepared_builder_count=prepared_builder_count,
        metrics_store=metrics_store,
        provider_state=provider_state,
        provider_mutations_allowed=provider_mutations_allowed,
        route_reservations=route_reservations,
        sandbox_routes=sandbox_routes,
        program_requests=program_requests,
        pending_wake_sandbox_ids=pending_wake_sandbox_ids,
        bootstrap_coordinator=bootstrap_coordinator,
        provider_fence=provider_fence,
        telemetry=telemetry,
        routing_store=routing_store,
    )


def _execute_bootstrap_phase(
    *,
    coordinator: _VmBootstrapCoordinator | None,
    intents: list[VmBootstrapIntent],
    records: dict[str, VmBootstrapRecord],
    completed_results: list[dict[str, Any]],
    config: DeploymentConfig,
    control_state: ControlStateStore,
    assert_provider_fence: Callable[[], None],
    metrics_store: MetricsStore | None,
    telemetry: Telemetry,
) -> tuple[dict[str, VmBootstrapRecord], list[dict[str, Any]]]:
    """Execute the VM-init phase while keeping reconcile planning declarative.

    Without a long-lived coordinator (``autoscaler --once``), this cycle's
    attempts run on a coordinator of their own and are waited for, so the
    results report each attempt's outcome rather than ``attempting``.
    """

    owned = coordinator is None
    if coordinator is None:
        coordinator = _VmBootstrapCoordinator(
            max(1, config.autoscaler_max_init_per_cycle),
            metrics_store,
            telemetry=telemetry,
        )
    try:
        results = list(completed_results)
        for intent in intents:
            if not intent.runnable or not intent.access.command:
                results.append(_skipped_bootstrap_result(intent))
                continue
            records, scheduled = coordinator.submit(
                intent,
                config,
                records,
                control_state,
                assert_provider_fence=assert_provider_fence,
            )
            results.append(scheduled)
        control_state.save_bootstrap_records(records)
        if owned:
            coordinator.shutdown(wait=True)
            records, finished = coordinator.collect_completed(
                records,
                control_state,
                active_job_ids={intent.job_id for intent in intents},
            )
            by_job_id = {item["jobId"]: item for item in finished}
            results = [
                by_job_id.get(item["jobId"], item)
                if item.get("status") == "attempting"
                else item
                for item in results
            ]
        return records, results
    finally:
        if owned:
            coordinator.shutdown(wait=True)


def _skipped_bootstrap_result(intent: VmBootstrapIntent) -> dict[str, Any]:
    return {
        "jobId": intent.job_id,
        "nodeId": intent.node_id,
        "role": intent.role,
        "skipped": True,
        "reason": intent.reason,
    }


def record_submitted_vm_metrics(
    metrics_store: MetricsStore,
    cycle: int,
    result: dict[str, Any],
) -> None:
    job_ids = list(result.get("createdJobIds") or [])
    intents = list(result.get("rawCreateIntents") or [])
    for job_id, intent in zip(job_ids, intents):
        record_vm_submitted(
            metrics_store, cycle=cycle, job_id=str(job_id), intent=intent
        )


def record_observed_vm_metrics(
    metrics_store: MetricsStore,
    cycle: int,
    result: dict[str, Any],
    observed_vm_keys: dict[str, tuple[object, ...]],
) -> None:
    nodes = [
        *list(result.get("rawSandboxNodes") or []),
        *list(result.get("rawBuilderNodes") or []),
    ]
    for node in nodes:
        job = getattr(node, "job", None)
        if job is None or not getattr(job, "id", ""):
            continue
        job_id = str(job.id)
        if getattr(job, "is_final", False) and job_id not in observed_vm_keys:
            continue
        key = (
            getattr(job, "state", ""),
            getattr(job, "started_at", None),
            getattr(job, "expires_at", None),
            getattr(job, "latest_note", None),
            bool(getattr(node, "heartbeat_fresh", False)),
            bool(getattr(node, "is_ready", False)),
            getattr(job, "interrupted_at", None),
        )
        if observed_vm_keys.get(job_id) == key:
            continue
        observed_vm_keys[job_id] = key
        record_vm_observed(metrics_store, cycle=cycle, node=node)


@dataclass(frozen=True)
class _VmBootstrapAttemptResult:
    result: dict[str, Any]
    status: str
    returncode: int | None
    error: str = ""
    stage_duration_ms: int | None = None
    run_duration_ms: int | None = None
    retry_delay_seconds: int | None = None
    init_phases_ms: dict[str, int] | None = None
    init_total_ms: int | None = None


@dataclass(frozen=True)
class _InFlightVmBootstrap:
    intent: VmBootstrapIntent
    attempt_count: int
    started_at: datetime
    started_perf: float
    future: Future[_VmBootstrapAttemptResult]


class _VmBootstrapCoordinator:
    """Run VM init attempts across reconcile cycles without worker state writes."""

    def __init__(
        self,
        max_workers: int,
        metrics_store: MetricsStore | None,
        *,
        telemetry: Telemetry | None = None,
    ) -> None:
        if max_workers < 1:
            raise ValueError("VM bootstrap concurrency must be positive")
        self.max_workers = max_workers
        self.metrics_store = metrics_store
        self.telemetry = telemetry or _DISABLED_AUTOSCALER_TELEMETRY
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="vm-bootstrap",
        )
        self._in_flight: dict[str, _InFlightVmBootstrap] = {}
        self._activity = Event()
        self._next_retry_deadline: float | None = None

    @property
    def in_flight_job_ids(self) -> frozenset[str]:
        return frozenset(self._in_flight)

    @property
    def available_slots(self) -> int:
        return max(0, self.max_workers - len(self._in_flight))

    def submit(
        self,
        intent: VmBootstrapIntent,
        config: DeploymentConfig,
        records: dict[str, VmBootstrapRecord],
        store: ControlStateStore,
        *,
        assert_provider_fence: Callable[[], None],
    ) -> tuple[dict[str, VmBootstrapRecord], dict[str, Any]]:
        if intent.job_id in self._in_flight:
            raise AutoscalerStateError(
                f"VM init is already in flight for {intent.job_id}"
            )
        if self.available_slots <= 0:
            raise AutoscalerStateError("VM init concurrency is exhausted")
        assert_provider_fence()
        started_at = utc_now()
        started_perf = time.perf_counter()
        records = mark_bootstrap_attempt(records, intent, now=started_at)
        store.save_bootstrap_records(records)
        record = records.get(intent.job_id)
        attempt_count = (
            record.attempts if record is not None else intent.previous_attempts + 1
        )
        try:
            trace_context = self.telemetry.current_trace_headers()
            future = self._executor.submit(
                _execute_vm_bootstrap_attempt,
                intent,
                config,
                attempt_count=attempt_count,
                assert_provider_fence=assert_provider_fence,
                attempt_started_perf=started_perf,
                telemetry=self.telemetry,
                trace_context=trace_context,
            )
            future.add_done_callback(lambda _future: self._activity.set())
        except Exception as exc:
            future = Future()
            future.set_result(
                _failed_vm_bootstrap_attempt(intent, started_perf, str(exc))
            )
        self._in_flight[intent.job_id] = _InFlightVmBootstrap(
            intent=intent,
            attempt_count=attempt_count,
            started_at=started_at,
            started_perf=started_perf,
            future=future,
        )
        return records, {
            "jobId": intent.job_id,
            "nodeId": intent.node_id,
            "role": intent.role,
            "status": "attempting",
            "attempts": attempt_count,
        }

    def collect_completed(
        self,
        records: dict[str, VmBootstrapRecord],
        store: ControlStateStore,
        *,
        active_job_ids: set[str],
    ) -> tuple[dict[str, VmBootstrapRecord], list[dict[str, Any]]]:
        results: list[dict[str, Any]] = []
        for job_id, prepared in tuple(self._in_flight.items()):
            if not prepared.future.done():
                continue
            del self._in_flight[job_id]
            try:
                attempt_result = prepared.future.result()
            except Exception as exc:
                attempt_result = _failed_vm_bootstrap_attempt(
                    prepared.intent,
                    prepared.started_perf,
                    str(exc),
                )
            if job_id in active_job_ids:
                if attempt_result.status == "succeeded":
                    records = mark_bootstrap_success(records, prepared.intent)
                else:
                    records = mark_bootstrap_failure(
                        records,
                        prepared.intent,
                        attempt_result.error,
                        retry_delay_seconds=attempt_result.retry_delay_seconds,
                    )
                    if attempt_result.retry_delay_seconds is not None:
                        retry_deadline = time.monotonic() + max(
                            0,
                            attempt_result.retry_delay_seconds,
                        )
                        self._next_retry_deadline = (
                            retry_deadline
                            if self._next_retry_deadline is None
                            else min(self._next_retry_deadline, retry_deadline)
                        )
                store.save_bootstrap_records(records)
            duration_ms = _bootstrap_result_duration_ms(attempt_result)
            record_vm_init_attempt_result(
                self.metrics_store,
                prepared.intent,
                status=attempt_result.status,
                attempts=prepared.attempt_count,
                started_at=prepared.started_at,
                attempt_started_perf=prepared.started_perf,
                stage_duration_ms=attempt_result.stage_duration_ms,
                run_duration_ms=attempt_result.run_duration_ms,
                returncode=attempt_result.returncode,
                error=attempt_result.error,
                retry_delay_seconds=attempt_result.retry_delay_seconds,
                init_phases_ms=attempt_result.init_phases_ms,
                init_total_ms=attempt_result.init_total_ms,
                duration_ms=duration_ms,
                finished_at=(prepared.started_at + timedelta(milliseconds=duration_ms)),
            )
            results.append(attempt_result.result)
        return records, results

    def wait_for_activity(self, timeout_seconds: float) -> None:
        timeout = max(0.0, timeout_seconds)
        retry_deadline = self._next_retry_deadline
        if retry_deadline is not None:
            retry_remaining = retry_deadline - time.monotonic()
            if retry_remaining <= 0:
                self._next_retry_deadline = None
                return
            timeout = min(timeout, retry_remaining)
        # Clear before checking futures so a completion cannot be lost between
        # the predicate and the blocking wait.
        self._activity.clear()
        if any(item.future.done() for item in self._in_flight.values()):
            return
        self._activity.wait(timeout)
        if (
            self._next_retry_deadline is not None
            and self._next_retry_deadline <= time.monotonic()
        ):
            self._next_retry_deadline = None

    def shutdown(self, *, wait: bool = True) -> None:
        self._executor.shutdown(wait=wait, cancel_futures=not wait)


def _execute_vm_bootstrap_attempt(
    intent: VmBootstrapIntent,
    config: DeploymentConfig,
    *,
    attempt_count: int,
    assert_provider_fence: Callable[[], None],
    attempt_started_perf: float,
    telemetry: Telemetry | None = None,
    trace_context: dict[str, str] | None = None,
) -> _VmBootstrapAttemptResult:
    telemetry = telemetry or _DISABLED_AUTOSCALER_TELEMETRY
    with telemetry.span(
        "vm.bootstrap",
        attributes={
            "cloud.instance.id": intent.job_id,
            "service.instance.id": intent.node_id,
            "vm.role": intent.role,
            "vm.bootstrap.attempt": attempt_count,
        },
        parent_context=telemetry.extracted_context(trace_context or {}),
    ) as span:
        result = _execute_vm_bootstrap_attempt_unobserved(
            intent,
            config,
            attempt_count=attempt_count,
            assert_provider_fence=assert_provider_fence,
            attempt_started_perf=attempt_started_perf,
        )
        span.set_attribute("vm.bootstrap.status", result.status)
        if result.status != "succeeded":
            span.status = "error"
            if result.error:
                span.set_attribute("error.message", result.error)
        if result.stage_duration_ms is not None:
            span.set_attribute(
                "vm.bootstrap.stage_duration_ms", result.stage_duration_ms
            )
        if result.run_duration_ms is not None:
            span.set_attribute("vm.bootstrap.run_duration_ms", result.run_duration_ms)
        return result


def _execute_vm_bootstrap_attempt_unobserved(
    intent: VmBootstrapIntent,
    config: DeploymentConfig,
    *,
    attempt_count: int,
    assert_provider_fence: Callable[[], None],
    attempt_started_perf: float,
) -> _VmBootstrapAttemptResult:
    stage_duration_ms: int | None = None
    run_duration_ms: int | None = None
    stage_payload: dict[str, Any] | None = None
    try:
        assert_provider_fence()
        effective_options = intent.options
        known_hosts_file = _bootstrap_known_hosts_file(intent, config)
        stage_started_perf = time.perf_counter()
        stage_result = stage_vm_init_package_over_ssh(
            intent.access.command,
            intent.options,
            timeout_seconds=config.autoscaler_init_timeout_seconds,
            private_key_file=str(config.init_ssh_private_key_file()),
            known_hosts_file=known_hosts_file,
            startup_probe_seconds=intent.access.startup_probe_seconds,
        )
        stage_elapsed_ms = int((time.perf_counter() - stage_started_perf) * 1000)
        stage_duration_ms = stage_elapsed_ms
        stage_payload = {
            "localPath": str(stage_result.local_path),
            "remotePath": stage_result.remote_path,
            "command": list(stage_result.command),
            "returncode": stage_result.returncode,
            "durationMs": stage_duration_ms,
            "reused": stage_result.reused,
        }
        if stage_result.returncode != 0:
            error = f"package staging exited with status {stage_result.returncode}"
            retry_delay_seconds = _bootstrap_retry_delay_seconds(
                stage_result.returncode,
                attempt_count=attempt_count,
                configured_retry_seconds=config.autoscaler_init_retry_seconds,
            )
            return _VmBootstrapAttemptResult(
                result={
                    "jobId": intent.job_id,
                    "nodeId": intent.node_id,
                    "role": intent.role,
                    "returncode": stage_result.returncode,
                    "status": "failed",
                    "error": error,
                    "packageStage": stage_payload,
                    "durationMs": _elapsed_ms(attempt_started_perf),
                    "retryDelaySeconds": retry_delay_seconds,
                },
                status="failed",
                returncode=stage_result.returncode,
                error=error,
                stage_duration_ms=stage_duration_ms,
                retry_delay_seconds=retry_delay_seconds,
            )
        effective_options = replace(
            intent.options,
            package_spec=stage_result.remote_path,
            package_sha256=stage_result.package_sha256,
        )

        assert_provider_fence()
        run_started_perf = time.perf_counter()
        run_result = run_init_over_ssh(
            intent.access.command,
            render_vm_init_script(effective_options),
            timeout_seconds=config.autoscaler_init_timeout_seconds,
            private_key_file=str(config.init_ssh_private_key_file()),
            known_hosts_file=known_hosts_file,
        )
        run_duration_ms = int((time.perf_counter() - run_started_perf) * 1000)
        init_phases_ms = dict(getattr(run_result, "phase_durations_ms", ()))
        init_total_ms = getattr(run_result, "total_duration_ms", None)
        if run_result.returncode == 0:
            return _VmBootstrapAttemptResult(
                result={
                    "jobId": intent.job_id,
                    "nodeId": intent.node_id,
                    "role": intent.role,
                    "returncode": 0,
                    "status": "succeeded",
                    "packageStage": stage_payload,
                    "durationMs": _elapsed_ms(attempt_started_perf),
                    "runDurationMs": run_duration_ms,
                    "initPhasesMs": init_phases_ms,
                    "initTotalMs": init_total_ms,
                },
                status="succeeded",
                returncode=0,
                stage_duration_ms=stage_duration_ms,
                run_duration_ms=run_duration_ms,
                init_phases_ms=init_phases_ms,
                init_total_ms=init_total_ms,
            )

        error = f"init command exited with status {run_result.returncode}"
        retry_delay_seconds = _bootstrap_retry_delay_seconds(
            run_result.returncode,
            attempt_count=attempt_count,
            configured_retry_seconds=config.autoscaler_init_retry_seconds,
        )
        return _VmBootstrapAttemptResult(
            result={
                "jobId": intent.job_id,
                "nodeId": intent.node_id,
                "role": intent.role,
                "returncode": run_result.returncode,
                "status": "failed",
                "error": error,
                "packageStage": stage_payload,
                "durationMs": _elapsed_ms(attempt_started_perf),
                "runDurationMs": run_duration_ms,
                "retryDelaySeconds": retry_delay_seconds,
                "initPhasesMs": init_phases_ms,
                "initTotalMs": init_total_ms,
            },
            status="failed",
            returncode=run_result.returncode,
            error=error,
            stage_duration_ms=stage_duration_ms,
            run_duration_ms=run_duration_ms,
            retry_delay_seconds=retry_delay_seconds,
            init_phases_ms=init_phases_ms,
            init_total_ms=init_total_ms,
        )
    except Exception as exc:
        return _failed_vm_bootstrap_attempt(
            intent,
            attempt_started_perf,
            str(exc),
            stage_duration_ms=stage_duration_ms,
            run_duration_ms=run_duration_ms,
        )


def _bootstrap_known_hosts_file(
    intent: VmBootstrapIntent,
    config: DeploymentConfig,
) -> str | None:
    directory = config.control_state_file().parent / "ssh-known-hosts"
    safe_job_id = "".join(
        character if character.isalnum() or character in {"-", "_"} else "_"
        for character in intent.job_id
    ).strip("_")
    if not safe_job_id:
        raise ValueError("job id cannot produce an SSH known-hosts filename")
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(directory, 0o700)
    return str(directory / safe_job_id[:128])


def _failed_vm_bootstrap_attempt(
    intent: VmBootstrapIntent,
    attempt_started_perf: float,
    error: str,
    *,
    stage_duration_ms: int | None = None,
    run_duration_ms: int | None = None,
    retry_delay_seconds: int | None = None,
) -> _VmBootstrapAttemptResult:
    return _VmBootstrapAttemptResult(
        result={
            "jobId": intent.job_id,
            "nodeId": intent.node_id,
            "role": intent.role,
            "returncode": None,
            "status": "failed",
            "error": error,
            "durationMs": _elapsed_ms(attempt_started_perf),
        },
        status="failed",
        returncode=None,
        error=error,
        stage_duration_ms=stage_duration_ms,
        run_duration_ms=run_duration_ms,
        retry_delay_seconds=retry_delay_seconds,
    )


def _bootstrap_retry_delay_seconds(
    returncode: int | None,
    *,
    attempt_count: int,
    configured_retry_seconds: int,
) -> int | None:
    if returncode != 255:
        return None
    maximum = max(0, int(configured_retry_seconds))
    transient_delay = 1 << min(max(0, int(attempt_count) - 1), 5)
    return min(maximum, transient_delay)


def record_vm_init_attempt_result(
    metrics_store: MetricsStore | None,
    intent: VmBootstrapIntent,
    *,
    status: str,
    attempts: int,
    started_at: Any,
    attempt_started_perf: float,
    stage_duration_ms: int | None,
    run_duration_ms: int | None,
    returncode: int | None,
    error: str = "",
    retry_delay_seconds: int | None = None,
    init_phases_ms: dict[str, int] | None = None,
    init_total_ms: int | None = None,
    duration_ms: int | None = None,
    finished_at: datetime | None = None,
) -> None:
    effective_duration_ms = (
        _elapsed_ms(attempt_started_perf)
        if duration_ms is None
        else max(0, int(duration_ms))
    )
    effective_finished_at = finished_at or utc_now()
    record_vm_init_attempt(
        metrics_store,
        job_id=intent.job_id,
        node_id=intent.node_id,
        role=intent.role,
        status=status,
        attempts=attempts,
        started_at=started_at.isoformat(),
        finished_at=effective_finished_at.isoformat(),
        duration_ms=effective_duration_ms,
        stage_duration_ms=stage_duration_ms,
        run_duration_ms=run_duration_ms,
        returncode=returncode,
        error=error,
        retry_delay_seconds=retry_delay_seconds,
        init_phases_ms=init_phases_ms,
        init_total_ms=init_total_ms,
    )


def _elapsed_ms(started_perf: float) -> int:
    return max(0, int((time.perf_counter() - started_perf) * 1000))


def _bootstrap_result_duration_ms(result: _VmBootstrapAttemptResult) -> int:
    value = result.result.get("durationMs")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0
    return max(0, int(value))


def load_instances_for_plan(
    config: DeploymentConfig,
    provider: ComputeProvider,
    args: argparse.Namespace,
    *,
    telemetry: Telemetry | None = None,
) -> list[ProviderInstance]:
    if args.jobs_file:
        payload = json.loads(args.jobs_file.read_text(encoding="utf-8"))
        raw_items = payload.get("items") if isinstance(payload, dict) else payload
        if not isinstance(raw_items, list):
            raise ValueError(
                "Jobs payload must be a list or an object with an items list."
            )
        instances = [
            provider.decode_instance(item)
            for item in raw_items
            if isinstance(item, dict)
        ]
    else:
        with (telemetry or _DISABLED_AUTOSCALER_TELEMETRY).span(
            "provider.list_instances"
        ) as span:
            instances = provider.list_instances()
            span.set_attribute("provider.instance_count", len(instances))

    include_ids = {str(job_id) for job_id in args.include_job}
    jobs: list[ProviderInstance] = []
    for job in instances:
        if should_include_job(
            job,
            config,
            provider,
            include_ids,
        ):
            jobs.append(job)
    return jobs


def vm_init_options_for_autoscaled_node(
    node: SandboxNode,
    role: str,
    args: argparse.Namespace,
    config: DeploymentConfig,
) -> VmInitOptions:
    del args
    labels = dict(node.job.labels)
    if role == "builder":
        labels.pop(NODE_LABEL, None)
        labels.setdefault(BUILDER_LABEL, "true")
        package_spec = str(config.builder_node_package_bundle())
    else:
        labels.setdefault(NODE_LABEL, "true")
        package_spec = str(config.sandbox_node_package_bundle())
    labels.setdefault(DEPLOYMENT_LABEL, config.deployment_id)
    return vm_init_options_for_job(
        config,
        node.job,
        role,
        package_spec=package_spec,
        node_id=(
            node.job.hostname
            or (node.heartbeat.node_id if node.heartbeat is not None else "")
        ),
        labels=labels,
    )


def apply_bootstrap_requirements(intent: VmBootstrapIntent) -> VmBootstrapIntent:
    if not intent.runnable:
        return intent
    if not intent.options.heartbeat_url:
        return replace(
            intent,
            runnable=False,
            reason="deployment gateway_private_host is required",
        )
    if (
        intent.options.heartbeat_bearer_token_file
        and not intent.options.heartbeat_bearer_token
    ):
        return replace(
            intent,
            runnable=False,
            reason="deployment heartbeat token is required",
        )
    if (
        intent.options.node_control_bearer_token_file
        and not intent.options.node_control_bearer_token
    ):
        return replace(
            intent,
            runnable=False,
            reason="deployment node-control token is required",
        )
    return intent


def vm_bootstrap_intent_to_dict(intent: VmBootstrapIntent) -> dict[str, Any]:
    return {
        "jobId": intent.job_id,
        "nodeId": intent.node_id,
        "role": intent.role,
        "runnable": intent.runnable,
        "reason": intent.reason,
        "sshCommand": intent.access.command,
        "previousAttempts": intent.previous_attempts,
        "options": vm_init_options_to_dict(intent.options),
    }


def resources_from_vm_job(
    job: ProviderInstance, default: ResourceQuantity
) -> ResourceQuantity:
    return ResourceQuantity(
        vcpu=float(job.cpu) if job.cpu is not None else default.vcpu,
        memory_mb=(job.memory_gb * 1024)
        if job.memory_gb is not None
        else default.memory_mb,
        disk_mb=(job.disk_gb * 1024) if job.disk_gb is not None else default.disk_mb,
    )


def print_vm_job(job: ProviderInstance) -> None:
    print(f"Job: {job.id}")
    print(f"State: {job.state}")
    print(f"Application: {job.application_name}:{job.application_version}")
    print(f"Product: {job.product_id} ({job.product_category})")
    print(f"Machine: {job.cpu or '?'} vCPU, {job.memory_gb or '?'} GB RAM")
    print(f"Disk: {job.disk_gb or '?'} GB")
    print(f"Hostname: {job.hostname or ''}")
    print(f"SSH enabled: {job.ssh_enabled}")
    print(f"Private networks: {', '.join(job.private_network_ids)}")
    print(f"Queue status: {job.queue_status or ''}")
    if job.latest_note:
        print(f"Latest note: {job.latest_note}")


def print_plan(
    nodes: list[Any],
    decision: Any,
    control_state_file: Path,
    *,
    provider_kind: str,
    provider_scope_id: str,
    footer: str | None = "Dry-run only. Mutation commands are not implemented yet.",
) -> None:
    unreachable = getattr(decision, "unreachable_nodes", 0)
    unreachable_suffix = f", {unreachable} unreachable" if unreachable else ""
    print(f"Provider: {provider_kind} ({provider_scope_id})")
    print(f"Control state: {control_state_file}")
    print(
        "Nodes: "
        f"{decision.ready_nodes} ready, "
        f"{decision.provisioning_nodes} provisioning"
        f"{unreachable_suffix}, "
        f"{decision.total_nodes} total"
    )
    print(
        "Resources: "
        f"pending={resource_summary(decision.pending_resources.to_dict())}, "
        f"prepared={resource_summary(decision.prepared_resources.to_dict())}, "
        f"desired={resource_summary(decision.desired_resources.to_dict())}, "
        f"projected_free={resource_summary(decision.projected_free_resources.to_dict())}, "
        f"deficit={resource_summary(decision.resource_deficit.to_dict())}"
    )
    visible_nodes = [node for node in nodes if not node.job.is_final]
    if not visible_nodes:
        print("No pool nodes matched the configured selection.")
    for node in visible_nodes:
        heartbeat = "fresh" if node.heartbeat_fresh else "missing/stale"
        resource_suffix = ""
        if node.heartbeat is not None:
            resource_suffix = (
                f" used={resource_summary(node.heartbeat.used_resources.to_dict())}"
                f" free={resource_summary(node.heartbeat.free_resources.to_dict())}"
                f" total={resource_summary(node.heartbeat.total_resources.to_dict())}"
            )
        print(
            f"- job={node.job_id} state={node.state} "
            f"active_sandboxes={node.active_sandboxes} "
            f"heartbeat={heartbeat}{resource_suffix}"
        )
    print("Decision:")
    for action in decision.actions:
        if action.kind == "create":
            print(f"- create {action.count}: {action.reason}")
        elif action.kind == "stop":
            print(f"- stop {', '.join(action.job_ids)}: {action.reason}")
        else:
            print(f"- {action.kind}: {action.reason}")
    for reason in decision.reasons:
        print(f"Reason: {reason}")
    if footer:
        print(footer)


def print_reconcile(
    nodes: list[Any],
    decision: Any,
    control_state_file: Path,
    create_intents: list[InstanceCreateIntent],
    stop_job_ids: tuple[str, ...],
    result: dict[str, Any],
) -> None:
    provider = result["provider"]
    print_plan(
        nodes,
        decision,
        control_state_file,
        provider_kind=str(provider["kind"]),
        provider_scope_id=str(provider["scopeId"]),
        footer=None,
    )
    builder_decision = result.get("rawBuilderDecision")
    if builder_decision is not None:
        print("Builder decision:")
        for action in builder_decision.actions:
            if action.kind == "create":
                print(f"- create {action.count}: {action.reason}")
            elif action.kind == "stop":
                print(f"- stop {', '.join(action.job_ids)}: {action.reason}")
            else:
                print(f"- {action.kind}: {action.reason}")
        for reason in builder_decision.reasons:
            print(f"Builder reason: {reason}")
    print("Create intents:")
    if not create_intents:
        print("- none")
    for intent in create_intents:
        print(
            f"- {intent.name} ({intent.role}): host={intent.node_id} "
            f"url={intent.node_url}"
        )
    print("Stop intents:")
    requested_stop_job_ids = tuple(result.get("requestedStopJobIds", []))
    blocked_stop_job_ids = tuple(result.get("blockedStopJobIds", []))
    blocked_detach_job_ids = set(
        result.get("blocked_storage_native_detach_stop_job_ids", [])
    )
    if not requested_stop_job_ids:
        print("- none")
    for job_id in stop_job_ids:
        print(f"- {job_id}")
    for job_id in blocked_stop_job_ids:
        if job_id in blocked_detach_job_ids:
            print(f"- {job_id} (blocked: worker storage cannot detach safely)")
        else:
            print(f"- {job_id} (blocked: missing matching deployment label)")
    soft_drain = result.get("softDrain") or {}
    if soft_drain.get("jobId") or soft_drain.get("clearedJobIds"):
        print("Soft-drain:")
        if soft_drain.get("jobId"):
            state = "selected" if soft_drain.get("selected") else "draining"
            print(f"- {soft_drain['jobId']} ({state})")
        for job_id in soft_drain.get("clearedJobIds", []):
            print(f"- {job_id} (cleared)")
        for move in result.get("softDrainMoveResults", []):
            outcome = (
                f"moved to {move['destinationJobId']}"
                if move.get("requestSucceeded")
                else "skipped" if move.get("skipped")
                else f"failed: {move.get('error')}"
            )
            print(f"- move {move['sandboxId']}: {outcome}")
    for item in result.get("stuck_start_results", []):
        outcome = "deleted" if item.get("deleted") else f"failed: {item.get('error')}"
        print(
            f"Stuck start {item['sandbox_id']} (generation {item['generation']}) "
            f"on {item['job_id']}: {outcome}"
        )
    print("Bootstrap intents:")
    bootstrap_intents = result.get("rawBootstrapIntents", [])
    if not bootstrap_intents:
        print("- none")
    for intent in bootstrap_intents:
        status = "runnable" if intent.runnable else "blocked"
        print(
            f"- {intent.job_id} ({intent.role}, {status}): "
            f"node={intent.node_id} reason={intent.reason}"
        )
    bootstrap_results = result.get("bootstrapResults", [])
    for item in bootstrap_results:
        if item.get("skipped"):
            print(f"Skipped init for {item.get('jobId')}: {item.get('reason')}")
        else:
            print(
                f"Init {item.get('status')} for {item.get('jobId')}: "
                f"returncode={item.get('returncode')}"
            )
    submitted_operations = [
        item
        for item in result.get("providerOperationResults", [])
        if item.get("source") == "planned"
    ]
    if any(item.get("kind") == "create" for item in submitted_operations):
        created = result.get("createdJobIds", [])
        created_label = ", ".join(created) if created else "(none returned)"
        print(f"Submitted create jobs: {created_label}")
        for error in dict.fromkeys(
            item["error"] for item in submitted_operations
            if item.get("kind") == "create" and item.get("state") == "failed" and item.get("error")
        ):
            print(f"Create failed: {error}")
    elif create_intents:
        print("Create dry-run only. Re-run with --execute to submit planned VMs.")
    if any(item.get("kind") == "stop" for item in submitted_operations):
        print(f"Executed stop requests: {', '.join(stop_job_ids)}")
        if blocked_stop_job_ids:
            print(f"Skipped blocked stop requests: {', '.join(blocked_stop_job_ids)}")
    elif requested_stop_job_ids:
        if blocked_stop_job_ids:
            if result.get("execute"):
                if set(blocked_stop_job_ids) == blocked_detach_job_ids:
                    print(
                        "No stop requests executed. Parked storage-native state "
                        "cannot detach from its worker safely."
                    )
                else:
                    print(
                        "No stop requests executed. Some jobs lack a matching "
                        "deployment label or detachable published storage."
                    )
            else:
                print(
                    "Stop blocked: jobs require matching deployment and ownership "
                    "labels."
                )
        else:
            if result.get("execute"):
                print(
                    "Stop request is waiting for drain proof; no provider stop "
                    "was submitted this cycle."
                )
            else:
                print(
                    "Stop dry-run only. Re-run with --execute to terminate "
                    "planned jobs."
                )


def vm_job_to_dict(job: ProviderInstance) -> dict[str, Any]:
    raw = asdict(job)
    raw.pop("raw", None)
    for key in ("created_at", "started_at", "expires_at", "interrupted_at"):
        if raw[key] is not None:
            raw[key] = raw[key].isoformat()
    return raw


def node_to_dict(node: Any) -> dict[str, Any]:
    raw = {
        "job": vm_job_to_dict(node.job),
        "activeSandboxes": node.active_sandboxes,
        "heartbeatFresh": node.heartbeat_fresh,
        "ready": node.is_ready,
        "provisioning": node.is_provisioning,
        "unreachable": node.is_unreachable,
    }
    if node.heartbeat is not None:
        raw["heartbeat"] = heartbeat_to_dict(node.heartbeat)
    return raw


def scale_decision_to_dict(decision: Any) -> dict[str, Any]:
    return {
        "actions": [asdict(action) for action in decision.actions],
        "readyNodes": decision.ready_nodes,
        "provisioningNodes": decision.provisioning_nodes,
        "unreachableNodes": decision.unreachable_nodes,
        "totalNodes": decision.total_nodes,
        "pendingResources": decision.pending_resources.to_dict(),
        "suppressedPendingResources": (decision.suppressed_pending_resources.to_dict()),
        "pendingCount": decision.pending_count,
        "suppressedPendingCount": decision.suppressed_pending_count,
        "preparedResources": decision.prepared_resources.to_dict(),
        "desiredResources": decision.desired_resources.to_dict(),
        "projectedFreeResources": decision.projected_free_resources.to_dict(),
        "resourceDeficit": decision.resource_deficit.to_dict(),
        "liveSignals": (
            decision.live_signals.to_dict()
            if decision.live_signals is not None
            else None
        ),
        "pressureScaleUp": decision.pressure_scale_up,
        "createPressureScaleUp": decision.create_pressure_scale_up,
        "effectiveScaleDownIdleSeconds": (decision.effective_scale_down_idle_seconds),
        "softDrainJobId": decision.soft_drain_job_id,
        "softDrainSelected": decision.soft_drain_selected,
        "softDrainClearJobIds": list(decision.soft_drain_clear_job_ids),
        "reasons": list(decision.reasons),
    }


def dashboard_scale_policy_to_dict(policy: ScalePolicy) -> dict[str, Any]:
    """Expose non-secret effective knobs needed to explain scale decisions."""

    return {
        "min_nodes": policy.min_nodes,
        "max_nodes": policy.max_nodes,
        "warm_resources": policy.warm_resources.to_dict(),
        "max_create_per_cycle": policy.max_create_per_cycle,
        "max_stop_per_cycle": policy.max_stop_per_cycle,
        "max_provisioning_nodes": policy.max_provisioning_nodes,
        "provisioning_capacity_weight": policy.provisioning_capacity_weight,
        "stale_provisioning_after_seconds": (policy.stale_provisioning_after_seconds),
        "max_cpu_check_ms": policy.max_cpu_check_ms,
        "stale_provisioning_capacity_weight": (
            policy.stale_provisioning_capacity_weight
        ),
        "unreachable_stop_after_seconds": policy.unreachable_stop_after_seconds,
        "scale_down_idle_seconds": policy.scale_down_idle_seconds,
        "builder_scale_down_idle_seconds": policy.builder_scale_down_idle_seconds,
        "heartbeat_ttl_seconds": policy.heartbeat_ttl_seconds,
        "live_pressure_enabled": policy.live_pressure_enabled,
        "live_pressure_window_seconds": policy.live_pressure_window_seconds,
        "live_pressure_min_samples": policy.live_pressure_min_samples,
        "live_pressure_fresh_seconds": policy.live_pressure_fresh_seconds,
        "target_cpu_utilization": policy.target_cpu_utilization,
        "target_memory_utilization": policy.target_memory_utilization,
        "max_memory_psi_full_avg10": policy.max_memory_psi_full_avg10,
        "max_io_psi_full_avg10": policy.max_io_psi_full_avg10,
        "target_storage_queue_utilization": (policy.target_storage_queue_utilization),
        "create_pressure_enabled": policy.create_pressure_enabled,
        "create_pressure_window_seconds": policy.create_pressure_window_seconds,
        "create_pressure_min_samples": policy.create_pressure_min_samples,
        "create_pressure_fresh_seconds": policy.create_pressure_fresh_seconds,
        "create_target_concurrency_per_node": (
            policy.create_target_concurrency_per_node
        ),
        "create_pressure_max_headroom_nodes": (
            policy.create_pressure_max_headroom_nodes
        ),
        "pressure_scale_down_cooldown_seconds": (
            policy.pressure_scale_down_cooldown_seconds
        ),
        "provisioning_latency_lookback_seconds": (
            policy.provisioning_latency_lookback_seconds
        ),
        "provisioning_scale_down_multiplier": (
            policy.provisioning_scale_down_multiplier
        ),
        "drain_on_park_enabled": policy.drain_on_park_enabled,
        "drain_on_park_moves_per_cycle": policy.drain_on_park_moves_per_cycle,
        "drain_on_park_with_pending_enabled": policy.drain_on_park_with_pending_enabled,
        "default_node_resources": policy.default_node_resources.to_dict(),
    }


def print_json(value: object) -> None:
    print(json.dumps(value, indent=2, sort_keys=True))


def parse_labels(raw_labels: list[str]) -> dict[str, str]:
    labels: dict[str, str] = {}
    for raw in raw_labels:
        if "=" not in raw:
            raise ValueError(f"Invalid label {raw!r}. Use key=value.")
        key, value = raw.split("=", 1)
        key = key.strip()
        if not key:
            raise ValueError(f"Invalid label {raw!r}. Label key cannot be empty.")
        labels[key] = value.strip()
    return labels


def compute_provider_from_args(
    args: argparse.Namespace,
    config: DeploymentConfig,
) -> ComputeProvider:
    """Compose the selected adapter at the CLI boundary.

    Built-in adapters are composed directly. Other providers are discovered by
    their tagged configuration kind through an entry point.
    """

    if config.provider.kind == "hetzner":
        from .providers.hetzner.composition import (
            provider_from_configuration as hetzner_provider_from_configuration,
        )

        return hetzner_provider_from_configuration(config.provider)
    if config.provider.kind != "ucloud":
        return load_external_provider(config.provider, args)
    return ucloud_provider_from_configuration(
        config.provider,
        session_file=ucloud_settings(config).session_file,
        sandbox_product_id=config.sandbox.product_id,
        sandbox_disk_gb=config.sandbox.disk_gb,
        builder_product_id=config.builder.product_id,
        builder_disk_gb=config.builder.disk_gb,
        deployment_id=config.deployment_id,
        client_factory=UCloudClient,
    )


def vm_submission_options_from_args(
    args: argparse.Namespace,
    config: DeploymentConfig,
) -> tuple[VmSubmissionOptions, str]:
    role = getattr(args, "role", "node")
    private_network_id: str | None
    if args.no_private_network:
        private_network_id = None
    else:
        private_network_id = (
            args.private_network_id or ucloud_settings(config).private_network_id
        )
        if not private_network_id:
            raise ValueError(
                "private network id is required via --private-network-id or config; "
                "use --no-private-network to submit without one."
            )

    if getattr(args, "no_public_link", False):
        public_link_id = None
    else:
        explicit_public_link_id = getattr(args, "public_link_id", None)
        public_link_id = explicit_public_link_id or (
            ucloud_settings(config).gateway_public_link_id
            if role == "gateway"
            else None
        )
    public_link_port = (
        getattr(args, "public_link_port", None)
        if getattr(args, "public_link_port", None) is not None
        else ucloud_settings(config).gateway_public_link_port
        or DEFAULT_PUBLIC_LINK_PORT
    )

    seed = args.hostname_seed or uuid4().hex[:8]
    hostname_prefix = args.hostname_prefix or (
        "sandbox-gateway"
        if role == "gateway"
        else "sandbox-builder"
        if role == "builder"
        else "sandbox-node"
    )
    hostname = args.hostname or stable_hostname(seed, prefix=hostname_prefix)
    if role == "gateway":
        default_name_prefix = "ucloud-sandbox-gateway"
    elif role == "builder":
        default_name_prefix = "ucloud-sandbox-builder"
    else:
        default_name_prefix = "ucloud-sandbox-node"
    name = args.name or stable_hostname(seed, prefix=default_name_prefix)
    labels = parse_labels(args.label)
    if role == "gateway":
        labels.setdefault(GATEWAY_LABEL, "true")
    elif role == "builder":
        labels.setdefault(BUILDER_LABEL, "true")
    else:
        labels.setdefault(NODE_LABEL, "true")
    if config.deployment_id:
        labels.setdefault(DEPLOYMENT_LABEL, config.deployment_id)
    labels.setdefault(AGENT_VERSION_LABEL, package_version())
    labels.setdefault(INIT_VERSION_LABEL, DEFAULT_INIT_VERSION)
    ssh_requested = bool(getattr(args, "ssh", False))
    ssh_disabled = bool(getattr(args, "no_ssh", False))
    if ssh_requested and ssh_disabled:
        raise ValueError("--ssh and --no-ssh cannot be used together.")
    file_mounts = tuple(file_mounts_from_args(args))
    product_id = args.product_id or (
        DEFAULT_GATEWAY_VM_PRODUCT_ID if role == "gateway" else DEFAULT_VM_PRODUCT_ID
    )

    return (
        VmSubmissionOptions(
            name=name,
            hostname=hostname,
            private_network_id=private_network_id,
            public_link_id=public_link_id,
            public_link_port=public_link_port,
            product=VmProductRef(
                id=product_id,
                category=args.product_category,
                provider=args.product_provider,
            ),
            application=VmApplicationRef(
                name=args.app_name,
                version=args.app_version,
            ),
            disk_gb=args.disk_gb,
            time_allocation=VmTimeAllocation(
                hours=args.time_hours,
                minutes=args.time_minutes,
                seconds=args.time_seconds,
            ),
            ssh_enabled=ssh_requested,
            allow_duplicate_job=args.allow_duplicate_job,
            labels=labels,
            file_mounts=file_mounts,
        ),
        seed,
    )


def file_mounts_from_args(args: argparse.Namespace) -> list[VmFileMount]:
    mounts = [
        VmFileMount(path=str(path), read_only=False)
        for path in getattr(args, "mount", []) or []
    ]
    mounts.extend(
        VmFileMount(path=str(path), read_only=True)
        for path in getattr(args, "mount_ro", []) or []
    )
    return mounts


def submitted_job_ids(response: dict[str, Any]) -> list[str]:
    responses = response.get("responses")
    if not isinstance(responses, list):
        return []
    ids: list[str] = []
    for item in responses:
        if not isinstance(item, dict):
            continue
        job_id = item.get("id")
        if isinstance(job_id, str) and job_id:
            ids.append(job_id)
    return ids


def read_bearer_token_source(
    *,
    token_file: str,
    source_file: Path | None,
) -> str:
    path = source_file
    if path is None and token_file:
        candidate = Path(token_file).expanduser()
        if candidate.is_file():
            path = candidate
    if path is None:
        return ""
    return path.read_text(encoding="utf-8").strip()


def read_required_token_file(path: Path | None, label: str) -> str | None:
    if path is None:
        return None
    token = path.read_text(encoding="utf-8").strip()
    if not token:
        raise ValueError(f"{label} file is empty: {path}")
    return token


PUBLIC_SSH_KEY_PREFIXES = (
    "ecdsa-sha2-nistp256",
    "ecdsa-sha2-nistp384",
    "ecdsa-sha2-nistp521",
    "sk-ecdsa-sha2-nistp256@openssh.com",
    "sk-ssh-ed25519@openssh.com",
    "ssh-ed25519",
    "ssh-rsa",
)


def read_public_ssh_key_file(path: Path) -> str:
    public_key = path.read_text(encoding="utf-8").strip()
    if not public_key:
        raise ValueError("public key file is empty.")
    if "\n" in public_key or "\r" in public_key:
        raise ValueError("public key file must contain exactly one public key.")
    if not any(
        public_key.startswith(prefix + " ") for prefix in PUBLIC_SSH_KEY_PREFIXES
    ):
        raise ValueError("public key file does not look like an OpenSSH public key.")
    return public_key


def find_ucloud_ssh_key(
    items: list[dict[str, Any]], public_key: str
) -> dict[str, Any] | None:
    for item in items:
        specification = item.get("specification")
        if isinstance(specification, dict) and specification.get("key") == public_key:
            return item
    return None


def vm_init_options_for_job(
    config: DeploymentConfig,
    job: ProviderInstance,
    role: str,
    *,
    package_spec: str,
    package_sha256: str = "",
    node_id: str = "",
    labels: dict[str, str] | None = None,
) -> VmInitOptions:
    if role not in {"sandbox", "builder", "store"}:
        raise ValueError("VM init role must be sandbox, builder or store")
    heartbeat_token_file = config.heartbeat_token_file()
    node_control_token_file = config.node_control_token_file()
    resolved_node_id = node_id or job.hostname or f"ucloud-vm-{job.id}"
    resources = resources_from_vm_job(job, config.sandbox.resources)
    if role == "builder" and resources.disk_mb > 0:
        resources = replace(
            resources,
            disk_mb=min(
                resources.disk_mb,
                config.builder.docker_quota_image_gb * 1024,
            ),
        )
    authorized_key_file = config.init_authorized_key_file()
    authorized_keys = (
        (read_public_ssh_key_file(authorized_key_file),)
        if authorized_key_file.is_file()
        else ()
    )
    host_alias = config.registry_host_alias
    snapshot_store = config.snapshot_store
    runtime_profile = vm_runtime_profile(config.provider.kind)
    environment_options = {}
    selected_environment = config.immutable_environments
    if selected_environment is not None and (
        role == "sandbox" or (role == "builder" and selected_environment.builder_enabled)
    ):
        from .environment_config import load_trusted_keys
        import base64
        import stat
        trusted_keys = load_trusted_keys(selected_environment.trusted_keys_file)
        environment_options = {
            "environment_registry_url": config.registry_worker_url,
            "environment_repository": selected_environment.repository,
            "environment_trusted_keys_json": json.dumps({key: base64.b64encode(value).decode("ascii") for key, value in trusted_keys.items()}),
            "environment_cache_bytes": selected_environment.cache_bytes,
            "environment_attach_concurrency": selected_environment.attach_concurrency,
            "environment_device_budget_percent": selected_environment.device_budget_percent,
        }
        chunk_store = selected_environment.chunk_store
        if chunk_store is not None and role == "sandbox":
            from .environment_config import read_token
            environment_options["environment_chunk_index_url"] = chunk_store.index_url
            environment_options["environment_chunk_index_token"] = read_token(chunk_store.read_token_file).decode()
            environment_options["environment_chunk_concurrent_misses"] = chunk_store.concurrent_misses
            if chunk_store.store_node is not None:
                environment_options["environment_chunk_store_url"] = chunk_store.store_node.url
            if chunk_store.nydusd is not None:
                environment_options["environment_chunk_nydusd"] = chunk_store.nydusd.path
                environment_options["environment_chunk_nydusd_sha256"] = chunk_store.nydusd.sha256
        if role == "builder":
            # Only the owned builder receives private material; workers get public trust alone.
            descriptor = os.open(selected_environment.signing_key_file, os.O_RDONLY | os.O_NOFOLLOW)
            with os.fdopen(descriptor, "rb") as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                    raise ValueError("environment signing key must be a private owned file")
                payload = stream.read(16385)
            if len(payload) > 16384:
                raise ValueError("environment signing key is too large")
            environment_options["environment_signing_key_pem"] = payload.decode("ascii")
            # Builds end in the chunk store: the block, the write token and the S3 key.
            from .environment_config import read_token
            key, secret = chunk_store.credentials()
            environment_options.update(
                chunk_store_config_json=json.dumps(chunk_store.to_dict(), sort_keys=True),
                chunk_store_write_token=read_token(chunk_store.write_token_file).decode(),
                chunk_store_s3_access_key_id=key, chunk_store_s3_secret_access_key=secret)
    if role == "store":
        # A chunk store node: the block, both index tokens (the gateway makes
        # them) and the S3 key from this process's environment.
        from .environment_config import read_token
        store = selected_environment.chunk_store if selected_environment is not None else None
        if store is None or store.store_node is None:
            raise ValueError("the store role needs immutable_environments.chunk_store.store_node")
        key, secret = store.credentials()
        try:  # The gateway's ucloud-sandbox-chunk-index unit makes them as the service user.
            tokens = [read_token(path).decode() for path in (store.read_token_file, store.write_token_file)]
        except FileNotFoundError:
            raise ValueError("chunk index tokens are missing: start ucloud-sandbox-chunk-index on the gateway "
                             "first") from None
        environment_options = {
            "chunk_store_config_json": json.dumps(store.to_dict(), sort_keys=True),
            "chunk_store_read_token": tokens[0], "chunk_store_write_token": tokens[1],
            "chunk_store_s3_access_key_id": key, "chunk_store_s3_secret_access_key": secret}
    s3_access_key_id = ""
    s3_secret_access_key = ""
    s3_security_token = ""
    if role == "sandbox" and snapshot_store.kind == "s3":
        s3_access_key_id = os.environ.get(snapshot_store.access_key_id_env, "").strip()
        s3_secret_access_key = os.environ.get(
            snapshot_store.secret_access_key_env, ""
        ).strip()
        s3_security_token = os.environ.get(
            snapshot_store.security_token_env, ""
        ).strip()
        if not s3_access_key_id or not s3_secret_access_key:
            raise ValueError(
                "S3 snapshot credentials are missing from "
                f"{snapshot_store.access_key_id_env} and "
                f"{snapshot_store.secret_access_key_env}"
            )
    return VmInitOptions(
        **environment_options,
        job_id=job.id,
        heartbeat_url=config.heartbeat_url,
        role=role,
        heartbeat_bearer_token_file=str(heartbeat_token_file),
        heartbeat_bearer_token=read_bearer_token_source(
            token_file=str(heartbeat_token_file),
            source_file=heartbeat_token_file,
        ),
        node_control_bearer_token_file=str(node_control_token_file),
        node_control_bearer_token=read_bearer_token_source(
            token_file=str(node_control_token_file),
            source_file=node_control_token_file,
        ),
        service_user="ucloud",
        init_authorized_keys=authorized_keys,
        node_id=resolved_node_id,
        work_dir=DEFAULT_INSTALL_ROOT,
        state_dir=runtime_profile.state_dir,
        package_spec=package_spec,
        package_sha256=package_sha256,
        node_agent_host="0.0.0.0",
        node_agent_port=8090,
        deployment_id=config.deployment_id,
        telemetry_otlp_endpoint=config.telemetry.endpoint,
        telemetry_cloud_provider=config.provider.kind,
        telemetry_cloud_machine_type=job.product_id,
        telemetry_trace_sample_ratio=config.telemetry.trace_sample_ratio,
        telemetry_export_interval_ms=config.telemetry.export_interval_ms,
        telemetry_export_timeout_ms=config.telemetry.export_timeout_ms,
        telemetry_max_queue_size=config.telemetry.max_queue_size,
        telemetry_max_export_batch_size=config.telemetry.max_export_batch_size,
        ssh_port_start=22000,
        ssh_port_end=22999,
        total_resources=resources,
        docker_quota_image_gb=(
            config.builder.docker_quota_image_gb
            if role == "builder"
            else config.sandbox.docker_quota_image_gb
        ),
        swap_gb=0 if role == "builder" else config.sandbox.swap_gb,
        docker_insecure_registries=(
            f"{config.registry_endpoint_host}:{config.registry_port}",
        ),
        registry_mirrors=tuple(f"{r}={a}" for r, a in config.upstream_mirror_authorities().items()),
        host_aliases=(host_alias,) if host_alias else (),
        buildx_cache_ref=(config.builder.buildx_cache_ref if role == "builder" else ""),
        build_execution_timeout_seconds=config.builder.build_execution_timeout_seconds,
        max_finishing_image_builds=config.builder.max_finishing_builds if role == "builder" else 0,
        buildx_cache_registry_url=(
            config.registry_worker_url if role == "builder" and config.builder.buildx_cache_ref else ""
        ),
        direct_runsc_commit=(
            config.sandbox.direct_runsc_commit if role == "sandbox" else ""
        ),
        direct_network="sandbox" if role == "sandbox" else "none",
        direct_network_allow_tcp=(
            config.sandbox.direct_network_allow_tcp if role == "sandbox" else ()
        ),
        network_relays=(config.sandbox.network_relays if role == "sandbox" else {}),
        storage_native_registry_url=(
            config.registry_worker_url if role == "sandbox" else ""
        ),
        storage_native_repository=config.sandbox.storage_native_repository,
        storage_native_snapshot_backend=(
            snapshot_store.kind if role == "sandbox" else "registry"
        ),
        storage_native_s3_endpoint=(
            snapshot_store.endpoint if role == "sandbox" else ""
        ),
        storage_native_s3_bucket=(snapshot_store.bucket if role == "sandbox" else ""),
        storage_native_s3_region=(snapshot_store.region if role == "sandbox" else ""),
        storage_native_s3_prefix=(snapshot_store.prefix if role == "sandbox" else ""),
        storage_native_s3_access_key_id=s3_access_key_id,
        storage_native_s3_secret_access_key=s3_secret_access_key,
        storage_native_s3_security_token=s3_security_token,
        storage_native_cache_gb=config.sandbox.storage_native_cache_gb,
        storage_native_pool_low_watermark=(
            config.sandbox.storage_native_pool_low_watermark
        ),
        storage_native_pool_high_watermark=(
            config.sandbox.storage_native_pool_high_watermark
        ),
        storage_native_max_ublk_devices=(
            config.sandbox.storage_native_max_ublk_devices
            if role == "sandbox"
            else DEFAULT_STORAGE_NATIVE_MAX_UBLK_DEVICES
        ),
        storage_native_max_concurrent_publications=(
            config.sandbox.storage_native_max_concurrent_publications
        ),
        storage_native_max_concurrent_prepares=(
            config.sandbox.storage_native_max_concurrent_prepares
        ),
        direct_disk_headroom_mb=config.sandbox.direct_disk_headroom_mb,
        direct_max_concurrent_restores=(config.sandbox.direct_max_concurrent_restores),
        direct_max_concurrent_startups=config.policy.create_target_concurrency_per_node,
        direct_idle_park_seconds=config.sandbox.direct_idle_park_seconds,
        direct_ram_memory_backing=(
            role == "sandbox" and config.sandbox.direct_ram_memory_backing
        ),
        direct_reflink_memory_restore=(
            role == "sandbox" and config.sandbox.direct_reflink_memory_restore
        ),
        direct_pause_tier_zswap=role == "sandbox" and config.sandbox.direct_pause_tier_zswap,
        direct_node_rust_admission=role == "sandbox" and config.sandbox.direct_node_rust_admission,
        direct_workspace_initial_grant_mb=(
            config.sandbox.direct_workspace_initial_grant_mb if role == "sandbox" else 0
        ),
        max_concurrent_image_pulls=(
            config.builder.max_concurrent_image_pulls
            if role == "builder"
            else config.sandbox.max_concurrent_image_pulls
        ),
        heartbeat_interval_seconds=config.heartbeat_interval_seconds,
        labels=dict(labels if labels is not None else job.labels),
    )


def vm_init_options_to_dict(options: VmInitOptions) -> dict[str, Any]:
    return {
        "jobId": options.job_id,
        "nodeId": options.normalized_node_id(),
        "heartbeatUrl": options.heartbeat_url,
        "heartbeatBearerTokenFile": options.heartbeat_bearer_token_file,
        "nodeControlBearerTokenFile": options.node_control_bearer_token_file,
        "serviceUser": options.service_user,
        "initAuthorizedKeys": list(options.init_authorized_keys),
        "workDir": options.work_dir,
        "stateDir": options.state_dir,
        "packageSpec": options.package_spec,
        "packageSha256": options.package_sha256,
        "nodeAgentHost": options.node_agent_host,
        "nodeAgentPort": options.node_agent_port,
        "nodeUrl": options.advertised_node_url(),
        "deploymentId": options.deployment_id,
        "telemetryOtlpEndpoint": options.telemetry_otlp_endpoint,
        "telemetryCloudProvider": options.telemetry_cloud_provider,
        "telemetryCloudMachineType": options.telemetry_cloud_machine_type,
        "telemetryTraceSampleRatio": options.telemetry_trace_sample_ratio,
        "telemetryExportIntervalMs": options.telemetry_export_interval_ms,
        "telemetryExportTimeoutMs": options.telemetry_export_timeout_ms,
        "telemetryMaxQueueSize": options.telemetry_max_queue_size,
        "telemetryMaxExportBatchSize": options.telemetry_max_export_batch_size,
        "sshPortStart": options.ssh_port_start,
        "sshPortEnd": options.ssh_port_end,
        "totalResources": options.total_resources.to_dict(),
        "dockerQuotaImageGb": options.docker_quota_image_gb,
        "swapGb": options.swap_gb,
        "dockerInsecureRegistries": list(options.docker_insecure_registries),
        "registryMirrors": list(options.registry_mirrors),
        "hostAliases": list(options.host_aliases),
        "role": options.role,
        "directRunscCommit": options.direct_runsc_commit,
        "directNetwork": options.direct_network,
        "directNetworkAllowTcp": list(options.direct_network_allow_tcp),
        "networkRelays": dict(options.network_relays or {}),
        "directRamMemoryBacking": options.direct_ram_memory_backing,
        "directReflinkMemoryRestore": options.direct_reflink_memory_restore,
        "directPauseTierZswap": options.direct_pause_tier_zswap,
        "directNodeRustAdmission": options.direct_node_rust_admission,
        "directWorkspaceInitialGrantMb": options.direct_workspace_initial_grant_mb,
        "storageNativeRegistryUrl": options.storage_native_registry_url,
        "storageNativeRepository": options.storage_native_repository,
        "storageNativeSnapshotBackend": options.storage_native_snapshot_backend,
        "storageNativeS3Endpoint": options.storage_native_s3_endpoint,
        "storageNativeS3Bucket": options.storage_native_s3_bucket,
        "storageNativeS3Region": options.storage_native_s3_region,
        "storageNativeS3Prefix": options.storage_native_s3_prefix,
        "storageNativeCacheGb": options.storage_native_cache_gb,
        "storageNativePoolLowWatermark": (options.storage_native_pool_low_watermark),
        "storageNativePoolHighWatermark": (options.storage_native_pool_high_watermark),
        "storageNativeMaxUblkDevices": options.storage_native_max_ublk_devices,
        "storageNativeMaxConcurrentPublications": (
            options.storage_native_max_concurrent_publications
        ),
        "storageNativeMaxConcurrentPrepares": (
            options.storage_native_prepare_concurrency()
        ),
        "directDiskHeadroomMb": options.direct_disk_headroom_mb,
        "directMaxConcurrentRestores": options.direct_max_concurrent_restores,
        "directMaxConcurrentStartups": options.direct_max_concurrent_startups,
        "directIdleParkSeconds": options.direct_idle_park_seconds,
        "maxConcurrentImagePulls": options.max_concurrent_image_pulls,
        "heartbeatIntervalSeconds": options.heartbeat_interval_seconds,
        "capabilities": list(options.capabilities()),
        "labels": dict(options.labels or {}),
    }


def resource_quantity_from_args(args: argparse.Namespace) -> ResourceQuantity:
    return ResourceQuantity(
        vcpu=max(0.0, float(getattr(args, "total_vcpu", 0.0))),
        memory_mb=max(0, int(getattr(args, "total_memory_mb", 0))),
        disk_mb=max(0, int(getattr(args, "total_disk_mb", 0))),
    )


def resource_summary(raw: dict[str, Any]) -> str:
    return (
        f"{raw.get('vcpu', 0)}vcpu/"
        f"{raw.get('memory_mb', 0)}MB/"
        f"{raw.get('disk_mb', 0)}MB"
    )


if __name__ == "__main__":
    raise SystemExit(main())
