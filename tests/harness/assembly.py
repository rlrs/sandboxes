"""Assemble one standalone Rust ``ucloud-noded`` worker for the local fleet harness."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import threading
import unittest
import uuid

from sandboxes.capabilities import (
    ARCHIVE_UPLOAD_CAPABILITY,
    COMMIT_EXPORT_CAPABILITY,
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
)
from sandboxes.environment_manifest import HOST_EROFS_ABI
from sandboxes.models import NodeRuntimeMetrics, utc_now
from sandboxes.placement_choice import DEDICATED_MAX_SANDBOXES_LABEL

HARNESS = Path(__file__).resolve().parent
REPO = HARNESS.parents[1]
NODED_DIR = REPO / "runtime" / "noded"
ENVIRONMENT_BLOCK_DEVICES = 16

_BUILD_GUARD = threading.Lock()
_BINARY: Path | None = None


def _canonical_sha256(payload: object) -> str:
    return hashlib.sha256(
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("ascii")
    ).hexdigest()


def compatibility_sha256(rootfs_format: str = HOST_EROFS_ABI) -> str:
    runsc_sha256 = hashlib.sha256((HARNESS / "fake_runsc.py").read_bytes()).hexdigest()
    cpu_features = hashlib.sha256(b"fake-runsc-cpu").hexdigest()
    boot_config = _canonical_sha256({
        "network": "none",
        "platform": "systrap",
        "rootfs_format": rootfs_format,
        "quota_layout": "storage-native-v1",
        "runtime": "fake-runsc-v1",
    })
    return _canonical_sha256({
        "architecture": os.uname().machine,
        "boot_config_sha256": boot_config,
        "cpu_features_sha256": cpu_features,
        "page_size": os.sysconf("SC_PAGE_SIZE"),
        "platform": "systrap",
        "runsc_commit": "f" * 40,
        "runsc_sha256": runsc_sha256,
    })


CPU_FEATURES_SHA256 = hashlib.sha256(b"fake-runsc-cpu").hexdigest()
ENVIRONMENT_COMPATIBILITY_SHA256 = compatibility_sha256(HOST_EROFS_ABI)


def noded_binary() -> Path:
    """Build or reuse ``ucloud-noded`` from this worktree (``UCLOUD_NODED_BINARY`` overrides)."""
    global _BINARY
    configured = os.environ.get("UCLOUD_NODED_BINARY")
    if configured:
        return Path(configured)
    with _BUILD_GUARD:
        if _BINARY is not None:
            return _BINARY
        cargo = shutil.which("cargo") or str(Path.home() / ".cargo" / "bin" / "cargo")
        if not Path(cargo).exists():
            raise unittest.SkipTest("LocalFleet builds runtime/noded and requires cargo")
        built = subprocess.run(
            [cargo, "build", "--offline", "--locked", "--bin", "ucloud-noded"],
            cwd=NODED_DIR,
            capture_output=True,
            text=True,
            check=False,
        )
        if built.returncode != 0:
            raise AssertionError(f"cargo build of ucloud-noded failed:\n{built.stderr[-4000:]}")
        target = Path(os.environ.get("CARGO_TARGET_DIR") or NODED_DIR / "target")
        _BINARY = target / "debug" / "ucloud-noded"
        return _BINARY


def fixed_metrics() -> NodeRuntimeMetrics:
    return NodeRuntimeMetrics(
        collected_at=utc_now(),
        cpu_percent=0.0,
        cpu_count=8,
        load_average_1m=0.0,
        memory_total_mb=65536,
        memory_available_mb=60000,
    )


@dataclass(frozen=True)
class NodeAgentConfig:
    """Configuration for one standalone Rust ``ucloud-noded`` harness worker."""

    bin: str
    proc_root: str
    state_root: str
    volumes: str
    runtime_root: str
    storage_root: str
    init_binary: str
    job_id: str
    node_id: str
    deployment_id: str
    node_control_token: str
    node_epoch: str
    port: int
    url: str | None
    admission_wait_seconds: float
    heartbeat_url: str
    heartbeat_token: str
    heartbeat_interval_seconds: float = 3600.0
    rust_admission: bool = True
    environment_registry_url: str = ""
    environment_repository: str = ""
    environment_trusted_keys: dict = field(default_factory=dict)
    environment_backend_socket: str = ""
    mount_table: str = ""
    rafs_capable: bool = False
    checkpoint_registry_url: str = ""
    checkpoint_registry_repository: str = ""
    dedicated: dict | None = None


def write_private_file(path: Path, text: str) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, text.encode("utf-8"))
    finally:
        os.close(fd)
    os.replace(tmp, path)


def write_metrics_override(path: Path, metrics: NodeRuntimeMetrics | None) -> None:
    if metrics is None:
        payload: object = None
    else:
        raw = metrics.to_dict()
        # Keep only host fields so noded preserves live storage-native metrics.
        payload = {
            key: raw[key]
            for key in (
                "cpu_percent",
                "cpu_vcpu",
                "cpu_count",
                "memory_total_mb",
                "memory_used_mb",
                "memory_available_mb",
                "memory_percent",
                "memory_working_set_mb",
                "swap_total_mb",
                "swap_used_mb",
                "swap_free_mb",
                "memory_psi_some_avg10",
                "memory_psi_full_avg10",
                "io_psi_some_avg10",
                "io_psi_full_avg10",
                "load_average_1m",
                "load_average_5m",
                "load_average_15m",
                "memory_backing",
            )
            if key in raw
        }
    write_private_file(path, json.dumps(payload))


def write_standalone_config(
    config: NodeAgentConfig,
    *,
    node_url: str,
    metrics_override_file: Path,
    config_path: Path,
    token_path: Path,
    trusted_keys_path: Path,
) -> None:
    state_root = Path(config.state_root)
    bin_dir = Path(config.bin)
    write_private_file(token_path, config.node_control_token + "\n")
    trusted_b64 = {
        key_id: base64.b64encode(bytes.fromhex(hex_key)).decode("ascii")
        for key_id, hex_key in config.environment_trusted_keys.items()
    }
    write_private_file(trusted_keys_path, json.dumps(trusted_b64, sort_keys=True))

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
        MANAGED_PRIMARY_CAPABILITY,
    MANAGED_PRIMARY_UNPARKABLE_CAPABILITY,
        STATIC_FILE_MANAGEMENT_CAPABILITY,
        STORAGE_NATIVE_CAPABILITY,
        SPLIT_CHECKPOINT_CAPABILITY,
        f"{RUNTIME_COMPATIBILITY_CAPABILITY_PREFIX}{ENVIRONMENT_COMPATIBILITY_SHA256}",
        f"{RUNTIME_CPU_CAPABILITY_PREFIX}{CPU_FEATURES_SHA256}",
        HOST_EROFS_CAPABILITY,
        ENVIRONMENT_ROOT_CAPABILITY,
    ]
    if config.rafs_capable:
        capabilities.append(ENVIRONMENT_RAFS_CAPABILITY)
    if config.checkpoint_registry_url and config.checkpoint_registry_repository:
        capabilities.append(COMMIT_EXPORT_CAPABILITY)
    dedicated = dict(config.dedicated) if config.dedicated else None
    if dedicated and dedicated.get("enabled"):
        capabilities.append(DEDICATED_RESOURCES_CAPABILITY)
        if dedicated.get("dedicated_only"):
            capabilities.append(DEDICATED_ONLY_CAPABILITY)
    storage_root = Path(config.storage_root)
    create_block = {
        "state_root": str(state_root),
        "image_cache_root": str(state_root / "image-cache"),
        "volume_mount_root": config.volumes,
        "storage": {
            "mode": "fake_directory",
            "global_config_path": str(storage_root / "global.json"),
            "journal_path": str(storage_root / "journal.sqlite"),
            "runtime_root": str(storage_root / "runtime"),
            "mount_root": config.volumes,
            "hard_capacity_bytes": 1 << 40,
            "local_compaction_enabled": False,
            "published_local_cache_bytes": 0,
            "trim_before_seal_bytes": 0,
            "device_release_wait_ms": 0,
            "device_reclaim_wait_ms": 0,
            "hold_dir": str(storage_root / "holds"),
        },
        "runsc": str(bin_dir / "runsc"),
        "runtime_root": config.runtime_root,
        "bundle_root": str(state_root / "bundles"),
        "journal_root": str(state_root / "journals"),
        "network": "none",
        "network_mtu": 1420,
        "network_pool_size": 0,
        "direct_network_allow_tcp": [],
        "dns_named_egress": False,
        "relays_configured": False,
        "relay_hosts": {},
        "split_memory_backing": False,
        "memory_backing_hard_capacity_bytes": 0,
        "application_memory_root": None,
        "workspace_initial_grant_mb": 0,
        "demonstrated_memory": False,
        "init_binary": config.init_binary,
        "managed_init_binary": config.init_binary,
        "environment": {
            "registry_url": config.environment_registry_url,
            "registry_repository": config.environment_repository,
            "backend_socket": config.environment_backend_socket,
            "rafs": False,
        },
        "runtime_compatibility_sha256": ENVIRONMENT_COMPATIBILITY_SHA256,
        "node_epoch": config.node_epoch,
        "exec": {
            "runsc": str(bin_dir / "runsc"),
            "runtime_root": config.runtime_root,
            "warden_locks_dir": str(Path(config.runtime_root) / "warden-locks"),
            "warden_paused_dir": str(Path(config.runtime_root) / "warden-paused"),
            "active_capacity_configured": True,
            "memory_floor_mib": 2048,
            "sessions": {
                "max_sessions": 1024,
                "max_events_per_session": 512,
                "completed_retention_seconds": 30.0,
                "delivered_grace_seconds": 2.0,
                "output_idle_timeout_seconds": 300.0,
            },
            "admission_wait_seconds": float(config.admission_wait_seconds),
        },
        "pause": {
            "idle_park_seconds": 0.0,
            "local_waits": {"enabled": False, "endpoints": []},
        },
        "admission": {
            "rust_admission_enabled": True,
            "max_concurrent_startups": 4,
            "max_concurrent_restores": 4,
            "admission_wait_seconds": float(config.admission_wait_seconds),
            "active_capacity": {"vcpu": 8.0, "memory_mb": 16384},
            "physical_memory_floor_mb": 2048,
            "growth_observation_max_age_seconds": 30.0,
            "prefetch_max_bytes": 1024 * 1024 * 1024,
            "publication_lanes": 16,
            "retry_seconds": 0.21,
        },
        "max_file_body_bytes": 256 * 1024 * 1024,
        "proc_root": config.proc_root,
        "mount_binary": str(bin_dir / "mount"),
        "umount_binary": str(bin_dir / "umount"),
        "mountpoint_binary": str(bin_dir / "mountpoint"),
        "metrics_override_file": str(metrics_override_file),
    }
    if dedicated and dedicated.get("enabled"):
        create_block["dedicated"] = dedicated
    create_block["config_sha256"] = _canonical_sha256(create_block)

    heartbeat_labels: dict[str, str] = {}
    if dedicated and dedicated.get("enabled") and int(dedicated.get("max_sandboxes_per_node") or 0) > 0:
        heartbeat_labels[DEDICATED_MAX_SANDBOXES_LABEL] = str(
            int(dedicated["max_sandboxes_per_node"])
        )

    doc = {
        "create": create_block,
        "heartbeat": {
            "job_id": config.job_id,
            "node_id": config.node_id,
            "node_url": node_url,
            "agent_version": "0.10.12",
            "deployment_id": config.deployment_id,
            "init_version": "1",
            "node_epoch": config.node_epoch,
            "capabilities": capabilities,
            "total_vcpu": 8.0,
            "total_memory_mb": 16384,
            "total_disk_mb": 65536,
            "physical_disk_path": config.volumes,
            "labels": heartbeat_labels,
            "push_url": config.heartbeat_url,
            "push_bearer_token": config.heartbeat_token,
            "push_interval_secs": float(config.heartbeat_interval_seconds),
        },
        "trusted_keys_file": str(trusted_keys_path),
        "image_catalog_path": str(state_root / "images.json"),
        "max_concurrent_image_pulls": 8,
        "checkpoint_registry_url": config.checkpoint_registry_url or None,
        "checkpoint_registry_repository": config.checkpoint_registry_repository or None,
        "reconcile_interval_secs": 60.0,
    }
    write_private_file(config_path, json.dumps(doc, indent=2, sort_keys=True) + "\n")


@dataclass(frozen=True)
class RegistryRow:
    sandbox_id: str
    sandbox_generation: int
    phase: str
    operation_id: str
    container_id: str
    bundle: str
    memory_directory: str
    workspace_directory: str
    spec: dict
    revision: int


def read_registration(state_root: Path, sandbox_id: str) -> RegistryRow | None:
    db = state_root / "direct-registry.sqlite"
    if not db.exists():
        return None
    conn = sqlite3.connect(str(db), timeout=5.0)
    try:
        row = conn.execute(
            "SELECT record_json FROM registrations WHERE sandbox_id = ?",
            (sandbox_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        return None
    finally:
        conn.close()
    if row is None or not row[0]:
        return None
    rec = json.loads(row[0])
    spec = rec.get("spec") if isinstance(rec.get("spec"), dict) else {}
    return RegistryRow(
        sandbox_id=str(spec.get("id") or sandbox_id),
        sandbox_generation=int(rec.get("sandbox_generation") or 0),
        phase=str(rec.get("phase") or ""),
        operation_id=str(rec.get("operation_id") or ""),
        container_id=str(rec.get("container_id") or ""),
        bundle=str(rec.get("bundle") or ""),
        memory_directory=str(rec.get("memory_directory") or ""),
        workspace_directory=str(rec.get("workspace_directory") or ""),
        spec=spec,
        revision=int(rec.get("revision") or 0),
    )


def read_disk_claims_mb(state_root: Path) -> dict[tuple[str, int], int]:
    db = state_root / "direct-registry.sqlite"
    if not db.exists():
        return {}
    conn = sqlite3.connect(str(db), timeout=5.0)
    try:
        rows = conn.execute(
            "SELECT sandbox_id, sandbox_generation, reserved_mb FROM registration_disk"
        ).fetchall()
    except sqlite3.OperationalError:
        return {}
    finally:
        conn.close()
    return {(str(r[0]), int(r[1])): int(r[2]) for r in rows}
