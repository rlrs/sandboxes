"""Render the JSON configuration consumed by standalone Rust `ucloud-noded`
(`ucloud-noded --standalone-config /etc/ucloud-sandboxes/noded-standalone.json`).

Matches `runtime/noded/src/standalone.rs::StandaloneConfig`,
`runtime/noded/src/pipeline.rs::CreateConfig`, and
`runtime/noded/src/heartbeat.rs::HeartbeatConfig` field-for-field.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import hashlib
import json
import os
import sys
from pathlib import Path
from typing import Any, get_type_hints
from uuid import UUID, uuid4

from .capabilities import (
    ARCHIVE_UPLOAD_CAPABILITY,
    DEDICATED_ONLY_CAPABILITY,
    DEDICATED_RESOURCES_CAPABILITY,
    DISK_QUOTA_CAPABILITY,
    ENVIRONMENT_CONTRACT_CAPABILITY,
    ENVIRONMENT_RAFS_CAPABILITY,
    ENVIRONMENT_ROOT_CAPABILITY,
    HIBERNATE_LOCAL_CAPABILITY,
    HOST_EROFS_CAPABILITY,
    MANAGED_PRIMARY_CAPABILITY,
    MANAGED_PRIMARY_UNPARKABLE_CAPABILITY,
    RELAY_WAKE_FENCE_CAPABILITY,
    REQUEST_BODY_KEEPALIVE_CAPABILITY,
    RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX,
    RUNTIME_CPU_CAPABILITY_PREFIX,
    SPLIT_CHECKPOINT_CAPABILITY,
    STATIC_FILE_MANAGEMENT_CAPABILITY,
    STORAGE_NATIVE_CAPABILITY,
    STORAGE_NATIVE_DETACH_CAPABILITY,
    STORAGE_NATIVE_MIGRATION_CAPABILITY,
)
from .gvisor_distribution import installed_sidecar_fingerprints
from .placement_choice import DEDICATED_MAX_SANDBOXES_LABEL
from .relay_network import DirectNetworkTcpEgress, parse_network_relays
from .resource_admission import PHYSICAL_MEMORY_FLOOR_MB

DEFAULT_STANDALONE_NODED_CONFIG_PATH = "/etc/ucloud-sandboxes/noded-standalone.json"
RETRY_SECONDS = 0.21
PREFETCH_MAX_BYTES = 1024**3
_GROWTH_OBSERVATION_MAX_AGE_SECONDS = 30.0
_PUBLICATION_LANES = 16


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def _canonical_sha256(payload: object) -> str:
    return hashlib.sha256(
        json.dumps(
            payload,
            ensure_ascii=True,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("ascii")
    ).hexdigest()


def _cpu_features_sha256() -> str:
    try:
        lines = Path("/proc/cpuinfo").read_text(encoding="ascii").splitlines()
        features = next(
            line for line in lines if line.startswith(("flags", "Features"))
        )
    except (OSError, StopIteration) as exc:
        raise ValueError(
            "direct runtime requires a stable /proc/cpuinfo feature set"
        ) from exc
    return hashlib.sha256(features.encode("ascii")).hexdigest()


def boot_config_sha256(
    runsc: Path,
    runsc_commit: str,
    *,
    network: str,
    ram_backing: bool,
) -> str:
    boot_settings: dict[str, object] = {
        "network": network,
        "platform": "systrap",
        "rootfs_format": "ucloud-host-erofs-environment-v1",
        "quota_layout": "split-memory-v3",
    }
    if ram_backing:
        boot_settings["application_memory_backend"] = "ram-sparse-capture-v1"
    boot_settings["gvisor_companions"] = installed_sidecar_fingerprints(
        runsc, runsc_commit
    )
    return _canonical_sha256(boot_settings)


def _host_boot_epoch(boot_id_path: Path = Path("/proc/sys/kernel/random/boot_id")) -> str:
    try:
        raw = boot_id_path.read_text(encoding="utf-8").strip()
        return UUID(raw).hex
    except (OSError, ValueError):
        return uuid4().hex


@dataclass(frozen=True, kw_only=True)
class SnapshotConfig:
    backend: str
    max_concurrent_publications: int = 4
    registry_url: str = ""
    registry_repository: str = ""
    s3_endpoint_url: str = ""
    s3_bucket: str = ""
    s3_region: str = ""
    s3_prefix: str = ""
    s3_credential_process: str = ""


@dataclass(frozen=True, kw_only=True)
class StorageConfig:
    """The storage block consumed by ucloud-noded, with paths resolved by the caller."""

    backend_socket: str
    global_config_path: str
    journal_path: str
    runtime_root: str
    mount_root: str
    hard_capacity_bytes: int
    snapshot: SnapshotConfig | None = None
    mode: str = "real"
    upper_mode: str = "hybridLogStructured"
    max_concurrent_operations: int = 8
    max_concurrent_prepares: int = 32
    max_ublk_devices: int = 0
    device_pool_enabled: bool = True
    quota_dir_workspaces: bool = False
    device_pool_low_watermark: int = 64
    device_pool_high_watermark: int = 64
    snapshot_compaction_max_layers: int = 8
    snapshot_compaction_max_delta_bytes: int = 4 * 1024**3
    published_local_cache_bytes: int = 4 * 1024**3
    trim_before_seal_bytes: int = 256 * 1024**2
    publication_stream_root: str | None = "/run/ucloud/storage-native-publication"


@dataclass(frozen=True, kw_only=True)
class HeartbeatConfig:
    job_id: str
    node_id: str
    node_url: str
    deployment_id: str
    agent_version: str
    init_version: str
    total_vcpu: float
    total_memory_mb: int
    total_disk_mb: int
    labels: dict[str, str] | None = None
    push_url: str | None = None
    push_bearer_token: str | None = None
    push_bearer_token_file: str | None = None
    push_interval_secs: float = 20.0


def build_standalone_noded_config(**spec: Any) -> dict[str, Any]:
    """Translate the original flat JSON input, including numbers encoded as strings."""
    def block(cls: type, prefix: str = "", **aliases: str) -> dict[str, Any]:
        values = {}
        for name, kind in get_type_hints(cls).items():
            key = aliases.get(name, prefix + name)
            if key in spec:
                value = spec.pop(key)
                values[name] = kind(value) if kind in (float, int, bool) else value
        return values

    snapshot = block(
        SnapshotConfig, "storage_snapshot_", s3_endpoint_url="storage_snapshot_s3_endpoint",
        registry_repository="storage_snapshot_repository",
    )
    storage = block(
        StorageConfig, "storage_", mount_root="volume_mount_root", global_config_path="storage_backend_global_config",
        snapshot_compaction_max_layers="storage_compact_after_layers",
        snapshot_compaction_max_delta_bytes="storage_compact_after_bytes",
    )
    storage["snapshot"] = SnapshotConfig(**snapshot) if snapshot.get("backend") else None
    if storage.get("publication_stream_root") == "":
        storage["publication_stream_root"] = None
    heartbeat = block(
        HeartbeatConfig, push_url="heartbeat_url", push_bearer_token="heartbeat_bearer_token",
        push_bearer_token_file="heartbeat_bearer_token_file", push_interval_secs="heartbeat_interval_seconds",
    )
    for key in ("push_url", "push_bearer_token", "push_bearer_token_file"):
        heartbeat[key] = heartbeat.get(key) or None
    return render_node_config(storage=StorageConfig(**storage), heartbeat=HeartbeatConfig(**heartbeat), **spec)


def render_node_config(
    *,
    heartbeat: HeartbeatConfig,
    state_root: str,
    image_cache_root: str,
    storage: StorageConfig,
    runsc: str,
    runsc_commit: str = "",
    init_binary: str,
    managed_init_binary: str,
    network: str,
    memory_backing_hard_capacity_bytes: int,
    application_memory_root: str | None = None,
    workspace_initial_grant_mb: int = 512,
    max_concurrent_startups: int = 8,
    max_concurrent_restores: int = 8,
    max_concurrent_image_pulls: int = 8,
    idle_park_seconds: float = 0.0,
    direct_network_allow_tcp: tuple[str, ...] = (),
    network_relays: dict[str, str] | None = None,
    environment_registry_url: str = "",
    environment_registry_repository: str = "",
    environment_backend_socket: str = "",
    environment_rafs: bool = False,
    trusted_keys_file: str | None = None,
    checkpoint_registry_url: str | None = None,
    checkpoint_registry_repository: str | None = None,
    node_epoch: str | None = None,
    runtime_compatibility_sha256: str = "",
    cpu_features_sha256: str = "",
    defer_host_fingerprint: bool = False,
    dedicated_enabled: bool = False,
    dedicated_only: bool = False,
    dedicated_host_reserved_cores: int = 1,
    dedicated_host_reserved_memory_mb: int = 2048,
    dedicated_max_sandboxes_per_node: int = 0,
) -> dict[str, Any]:
    capacity = None
    if heartbeat.total_vcpu > 0 and heartbeat.total_memory_mb > 0:
        capacity = {"vcpu": heartbeat.total_vcpu, "memory_mb": heartbeat.total_memory_mb}
    memory_backing_hard_capacity_bytes = int(memory_backing_hard_capacity_bytes)
    state_path = Path(state_root)
    runtime_root = str(state_path / "runsc-root")
    bundle_root = str(state_path / "bundles")
    journal_root = str(state_path / "journals")
    resolved_epoch = (node_epoch or "").strip()
    if not resolved_epoch and not defer_host_fingerprint:
        resolved_epoch = _host_boot_epoch()

    resolved_compat = runtime_compatibility_sha256
    resolved_cpu = cpu_features_sha256
    if not defer_host_fingerprint:
        if not resolved_compat and runsc_commit and Path(runsc).is_file():
            from .hibernation import HibernationRuntimeFingerprint

            runsc_path = Path(runsc)
            fp = HibernationRuntimeFingerprint(
                runsc_sha256=_sha256_file(runsc_path),
                runsc_commit=runsc_commit,
                platform="systrap",
                architecture=os.uname().machine,
                page_size=os.sysconf("SC_PAGE_SIZE"),
                cpu_features_sha256=_cpu_features_sha256(),
                boot_config_sha256=boot_config_sha256(
                    runsc_path,
                    runsc_commit,
                    network=network,
                    ram_backing=bool(application_memory_root),
                ),
                rootfs_sha256="0" * 64,
            )
            resolved_compat = fp.node_compatibility_sha256
            resolved_cpu = resolved_cpu or fp.cpu_features_sha256
        if not resolved_compat:
            resolved_compat = hashlib.sha256(f"{runsc}:{heartbeat.agent_version}".encode("utf-8")).hexdigest()

    allow_tcp_entries = []
    for raw_ep in direct_network_allow_tcp:
        parsed = DirectNetworkTcpEgress.parse(raw_ep)
        if not parsed.is_dynamic:
            allow_tcp_entries.append({"ip": parsed.address, "port": parsed.port})

    parsed_relays = parse_network_relays(network_relays or {})
    network_relays_cfg = {
        name: {**asdict(relay), "virtual_ip": relay.virtual_ip}
        for name, relay in sorted(parsed_relays.items())
    }
    relay_hosts = {
        entry["host"]: entry["virtual_ip"] for entry in network_relays_cfg.values()
        if entry["virtual_ip"] != entry["host"]
    }
    local_wait_endpoints = [
        {"ip": r.host, "port": r.port} for r in parsed_relays.values() if r.host not in relay_hosts
    ]

    environment_cfg: dict[str, Any] | None = None
    if environment_registry_url and environment_backend_socket:
        environment_cfg = {
            "registry_url": environment_registry_url,
            "registry_repository": environment_registry_repository,
            "backend_socket": environment_backend_socket,
            "rafs": bool(environment_rafs),
        }

    capabilities = [
        REQUEST_BODY_KEEPALIVE_CAPABILITY,
        ENVIRONMENT_CONTRACT_CAPABILITY,
        "sandbox",
        "image-cache",
        DISK_QUOTA_CAPABILITY,
        HIBERNATE_LOCAL_CAPABILITY,
        RELAY_WAKE_FENCE_CAPABILITY,
        ARCHIVE_UPLOAD_CAPABILITY,
        "direct-runsc-v1",
        *(relay.capability for relay in parsed_relays.values()),
        MANAGED_PRIMARY_CAPABILITY,
        MANAGED_PRIMARY_UNPARKABLE_CAPABILITY,
        STATIC_FILE_MANAGEMENT_CAPABILITY,
        STORAGE_NATIVE_CAPABILITY,
        STORAGE_NATIVE_DETACH_CAPABILITY,
        STORAGE_NATIVE_MIGRATION_CAPABILITY,
    ]
    if memory_backing_hard_capacity_bytes > 0 and checkpoint_registry_url:
        capabilities.append(SPLIT_CHECKPOINT_CAPABILITY)
    if resolved_compat:
        capabilities.append(RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX + resolved_compat)
    if resolved_cpu:
        capabilities.append(RUNTIME_CPU_CAPABILITY_PREFIX + resolved_cpu)
    if environment_cfg is not None:
        capabilities.extend((HOST_EROFS_CAPABILITY, ENVIRONMENT_ROOT_CAPABILITY))
        if environment_rafs:
            capabilities.append(ENVIRONMENT_RAFS_CAPABILITY)
    if dedicated_enabled:
        capabilities.append(DEDICATED_RESOURCES_CAPABILITY)
        if dedicated_only:
            capabilities.append(DEDICATED_ONLY_CAPABILITY)

    create_cfg: dict[str, Any] = {
        "state_root": state_root,
        "image_cache_root": image_cache_root,
        "volume_mount_root": storage.mount_root,
        "storage": {**asdict(storage), "local_compaction_enabled": True},
        "runsc": runsc,
        "runtime_root": runtime_root,
        "bundle_root": bundle_root,
        "journal_root": journal_root,
        "network": network,
        "network_mtu": 1420,
        "network_pool_size": 0 if network == "none" else 16,
        "direct_network_allow_tcp": allow_tcp_entries,
        "dns_named_egress": False,
        "relays_configured": bool(parsed_relays),
        "network_relays": network_relays_cfg,
        "relay_hosts": relay_hosts,
        "split_memory_backing": memory_backing_hard_capacity_bytes > 0,
        "memory_backing_hard_capacity_bytes": memory_backing_hard_capacity_bytes,
        "application_memory_root": application_memory_root or None,
        "workspace_initial_grant_mb": int(workspace_initial_grant_mb),
        "demonstrated_memory": True,
        "init_binary": init_binary,
        "managed_init_binary": managed_init_binary,
        "environment": environment_cfg,
        "runtime_compatibility_sha256": resolved_compat,
        "node_epoch": resolved_epoch,
        "exec": {
            "runsc": runsc,
            "runtime_root": runtime_root,
            "warden_locks_dir": str(Path(runtime_root) / "warden-locks"),
            "warden_paused_dir": str(Path(runtime_root) / "warden-paused"),
            "active_capacity_configured": capacity is not None,
            "memory_floor_mib": PHYSICAL_MEMORY_FLOOR_MB,
            "sessions": {
                "max_sessions": 1024,
                "max_events_per_session": 512,
                "completed_retention_seconds": 30.0,
                "delivered_grace_seconds": 2.0,
                "output_idle_timeout_seconds": 300.0,
            },
            "admission_wait_seconds": 30.0,
        },
        "pause": {
            "idle_park_seconds": float(idle_park_seconds),
            "local_waits": {
                "enabled": bool(local_wait_endpoints),
                "endpoints": local_wait_endpoints,
            },
        },
        "admission": {
            "rust_admission_enabled": True,
            "max_concurrent_startups": int(max_concurrent_startups),
            "max_concurrent_restores": int(max_concurrent_restores),
            "admission_wait_seconds": 30.0,
            "active_capacity": capacity,
            "physical_memory_floor_mb": PHYSICAL_MEMORY_FLOOR_MB,
            "growth_observation_max_age_seconds": _GROWTH_OBSERVATION_MAX_AGE_SECONDS,
            "prefetch_max_bytes": PREFETCH_MAX_BYTES,
            "publication_lanes": _PUBLICATION_LANES,
            "retry_seconds": RETRY_SECONDS,
        },
        "max_file_body_bytes": 256 * 1024 * 1024,
        "config_sha256": "",
    }
    if dedicated_enabled:
        create_cfg["dedicated"] = {
            "enabled": True,
            "dedicated_only": bool(dedicated_only),
            "host_reserved_cores": max(0, int(dedicated_host_reserved_cores)),
            "host_reserved_memory_mb": max(0, int(dedicated_host_reserved_memory_mb)),
            "max_sandboxes_per_node": max(0, int(dedicated_max_sandboxes_per_node)),
        }
    create_cfg["config_sha256"] = _canonical_sha256(create_cfg)

    heartbeat_labels = dict(heartbeat.labels or {})
    if dedicated_enabled and int(dedicated_max_sandboxes_per_node) > 0:
        heartbeat_labels[DEDICATED_MAX_SANDBOXES_LABEL] = str(int(dedicated_max_sandboxes_per_node))
    heartbeat_cfg = {
        **asdict(heartbeat), "node_epoch": resolved_epoch, "capabilities": capabilities,
        "physical_disk_path": storage.mount_root,
        "labels": heartbeat_labels,
    }

    return {
        "create": create_cfg,
        "heartbeat": heartbeat_cfg,
        "trusted_keys_file": trusted_keys_file or None,
        "image_catalog_path": str(state_path / "images.json"),
        "max_concurrent_image_pulls": int(max_concurrent_image_pulls),
        "checkpoint_registry_url": checkpoint_registry_url or None,
        "checkpoint_registry_repository": checkpoint_registry_repository or None,
        "reconcile_interval_secs": 15.0,
        "runsc_commit": runsc_commit or None,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Write standalone ucloud-noded JSON configuration")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--input-json", required=True, help="JSON input file path, or '-' for stdin")
    args = parser.parse_args(argv)
    raw = sys.stdin.read() if args.input_json == "-" else Path(args.input_json).read_text(encoding="utf-8")
    spec = json.loads(raw)
    if not isinstance(spec, dict):
        raise ValueError("standalone noded config input must be a JSON object")
    token_file = spec.pop("heartbeat_bearer_token_file", "")
    if token_file and not spec.get("heartbeat_bearer_token"):
        spec["heartbeat_bearer_token"] = Path(token_file).read_text(encoding="utf-8").strip()
    payload = build_standalone_noded_config(**spec)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.output.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp.chmod(0o600)
    tmp.replace(args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
