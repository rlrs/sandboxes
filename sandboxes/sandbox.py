from __future__ import annotations

from dataclasses import asdict, dataclass, field
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from typing import Annotated, Any, Protocol

from pydantic import AfterValidator, ConfigDict, StrictBool, StrictInt, StrictStr
from pydantic.dataclasses import dataclass as pydantic_dataclass

from .guest_paths import (
    validate_guest_path,
    validate_setup_path,
    validate_workspace_path,
)
from .hibernation import hibernation_disk_reservation_mb
from .models import GpuSpec, ResourceQuantity
from .network_policy import SandboxNetworkPolicy
from .validation import STRICT_CONFIG, StrictFiniteFloat, validate_dict

SANDBOX_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
ENVIRONMENT_ROOT_RE = re.compile(r"sha256:[0-9a-f]{64}")
# A toolkit (docs/images.md): files under /opt/ucloud/toolkits/<name>,
# named by tag in a request and pinned by root digest by the gateway.
TOOLKIT_NAME_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
TOOLKIT_REF_RE = re.compile(
    r"([a-z0-9][a-z0-9-]{0,62})(?::([A-Za-z0-9_][A-Za-z0-9_.-]{0,127})|@(sha256:[0-9a-f]{64}))"
)
MAX_TOOLKITS = 4
OPERATION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
SANDBOX_RESERVED_LABEL_PREFIX = "ucloud-sandboxes."
DEFAULT_SANDBOX_USER = "1000:1000"
DEFAULT_PIDS_LIMIT = 256
SECURITY_VALUE_RE = re.compile(r"^[A-Za-z0-9_.:@/-]+$")
SANDBOX_PROFILES = {"container", "linux_host", "linux_session"}
SANDBOX_RESOURCE_CLASSES = {"shared", "dedicated"}
DEFAULT_LINUX_HOST_WRITABLE_PATHS = (
    "/run", "/run/lock", "/run/sshd", "/tmp", "/var/tmp", "/var/run", "/var/lock",
    "/var/spool/cron", "/var/spool/cron/crontabs", "/etc/cron.d",
    "/logs", "/logs/agent", "/logs/verifier", "/tests", "/task", "/oracle", "/workspace",
)

_StrictStrList = Annotated[list[StrictStr] | tuple[StrictStr, ...], AfterValidator(tuple)]
_OptionalNonEmptyUser = Annotated[StrictStr | None, AfterValidator(lambda v: v or None)]


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    """Durably replace a JSON file using a process-unique sibling temporary."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, raw_tmp_path = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp_path = Path(raw_tmp_path)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        try:
            directory_fd = os.open(path.parent, os.O_RDONLY)
        except OSError:
            return
        try:
            try:
                os.fsync(directory_fd)
            except OSError:
                pass
        finally:
            os.close(directory_fd)
    finally:
        tmp_path.unlink(missing_ok=True)


class SandboxConflictError(ValueError):
    pass


class SandboxAdmissionClosedError(RuntimeError):
    pass


class SandboxFileTooLargeError(ValueError):
    """A sandbox file exceeded the configured download response limit."""


@pydantic_dataclass(frozen=True, config=STRICT_CONFIG)
class SandboxSecuritySpec:
    user: _OptionalNonEmptyUser = DEFAULT_SANDBOX_USER
    cap_drop: _StrictStrList = ("ALL",)
    cap_add: _StrictStrList = ()
    supplementary_groups: _StrictStrList = ()
    no_new_privileges: StrictBool = True
    pids_limit: StrictInt | None = DEFAULT_PIDS_LIMIT
    read_only_rootfs: StrictBool = False
    init: StrictBool = True

    @classmethod
    def from_dict(cls, raw: object) -> "SandboxSecuritySpec":
        if raw is None:
            return cls()
        return validate_dict(cls, raw, label="security")

    def validate(self) -> None:
        if self.user is not None:
            validate_security_value("security user", self.user)
        if len(self.supplementary_groups) > 64:
            raise ValueError("at most 64 supplementary groups are supported")
        for item in self.supplementary_groups:
            validate_security_value("supplementary group", item)
        for item in self.cap_drop:
            validate_security_value("cap_drop", item)
        for item in self.cap_add:
            validate_security_value("cap_add", item)
        if self.pids_limit is not None and self.pids_limit <= 0:
            raise ValueError("pids_limit must be positive.")

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "user": self.user,
            "cap_drop": list(self.cap_drop),
            "cap_add": list(self.cap_add),
            "no_new_privileges": self.no_new_privileges,
            "pids_limit": self.pids_limit,
            "read_only_rootfs": self.read_only_rootfs,
            "init": self.init,
        }
        if self.supplementary_groups:
            out["supplementary_groups"] = list(self.supplementary_groups)
        return out


@pydantic_dataclass(frozen=True, config=STRICT_CONFIG)
class SandboxFilesystemSpec:
    enforce_disk_quota: StrictBool = False
    workspace_path: StrictStr = "/workspace"
    tmpfs_mb: StrictInt = 64
    run_tmpfs_mb: StrictInt = 16
    shm_mb: StrictInt = 64
    workspace_storage: StrictStr | None = None
    management_helper: StrictStr = "shell"

    @classmethod
    def from_dict(cls, raw: object) -> "SandboxFilesystemSpec":
        if raw is None:
            return cls()
        return validate_dict(cls, raw, label="filesystem")

    def validate(self) -> None:
        validate_workspace_path(self.workspace_path)
        if self.management_helper not in {"shell", "static"}:
            raise ValueError("management_helper must be shell or static")
        if self.workspace_storage not in {None, "image", "tmpfs"}:
            raise ValueError("workspace_storage must be image or tmpfs")
        if self.enforce_disk_quota and self.workspace_storage == "image":
            raise ValueError("legacy enforce_disk_quota conflicts with workspace_storage=image")
        if self.shm_mb <= 0:
            raise ValueError("shm_mb must be positive")
        if self.tmpfs_mb <= 0:
            raise ValueError("tmpfs_mb must be positive.")
        if self.run_tmpfs_mb <= 0:
            raise ValueError("run_tmpfs_mb must be positive.")

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "enforce_disk_quota": self.enforce_disk_quota,
            "workspace_path": self.workspace_path,
            "tmpfs_mb": self.tmpfs_mb,
            "run_tmpfs_mb": self.run_tmpfs_mb,
        }
        if self.management_helper != "shell":
            out["management_helper"] = self.management_helper
        if self.shm_mb != 64:
            out["shm_mb"] = self.shm_mb
        if self.workspace_storage is not None:
            out["workspace_storage"] = self.workspace_storage
        return out

    @property
    def workspace_is_tmpfs(self) -> bool:
        return self.workspace_storage == "tmpfs" or self.enforce_disk_quota


@pydantic_dataclass(frozen=True, config=STRICT_CONFIG)
class SandboxLinuxHostSpec:
    enable_cron: StrictBool = False
    enable_sshd: StrictBool = False
    keep_alive: StrictBool = True
    writable_paths: _StrictStrList = DEFAULT_LINUX_HOST_WRITABLE_PATHS

    @classmethod
    def from_dict(cls, raw: object) -> "SandboxLinuxHostSpec":
        if raw is None:
            return cls()
        return validate_dict(cls, raw, label="linux_host")

    def validate(self) -> None:
        for path in self.writable_paths:
            validate_setup_path("linux_host writable path", path)

    def to_dict(self) -> dict[str, Any]:
        return {
            "enable_cron": self.enable_cron,
            "enable_sshd": self.enable_sshd,
            "keep_alive": self.keep_alive,
            "writable_paths": list(self.writable_paths),
        }


@pydantic_dataclass(frozen=True, config=STRICT_CONFIG)
class SandboxSshSpec:
    enabled: StrictBool = False
    user: StrictStr = "root"
    host: StrictStr = "127.0.0.1"
    host_port: StrictInt | None = None
    container_port: StrictInt = 22
    authorized_keys: _StrictStrList = ()

    @classmethod
    def from_dict(cls, raw: object) -> "SandboxSshSpec":
        if raw is None:
            return cls()
        return validate_dict(cls, raw, label="ssh")

    def validate(self) -> None:
        if not self.enabled:
            return
        if not self.user.strip():
            raise ValueError("ssh user cannot be empty.")
        if self.host_port is not None and not 1 <= self.host_port <= 65535:
            raise ValueError("ssh host_port must be in [1, 65535].")
        if not 1 <= self.container_port <= 65535:
            raise ValueError("ssh container_port must be in [1, 65535].")

    def to_dict(self) -> dict[str, Any]:
        raw = asdict(self)
        raw["authorized_keys"] = list(self.authorized_keys)
        return raw


@pydantic_dataclass(frozen=True, config=ConfigDict(extra="forbid"))
class _SandboxSpecPayload:
    id: StrictStr = ""
    image: StrictStr = ""
    profile: StrictStr = "container"
    resource_class: StrictStr = "shared"
    gpu: Any = None
    required_features: _StrictStrList = ()
    command: _StrictStrList = ()
    env: dict[StrictStr, StrictStr] = field(default_factory=dict)
    working_dir: StrictStr | None = None
    memory_mb: StrictInt | None = None
    cpus: StrictFiniteFloat | None = None
    disk_mb: StrictInt | None = None
    network: StrictStr = "bridge"
    dns_servers: _StrictStrList = ()
    network_policy: Any = field(default_factory=dict)
    ttl_seconds: StrictInt | None = None
    parkable: StrictBool = False
    managed_process: StrictBool = False
    ssh: Any = None
    security: Any = None
    filesystem: Any = None
    linux_host: Any = None
    labels: dict[StrictStr, StrictStr] = field(default_factory=dict)
    environment_root: StrictStr | None = None
    toolkits: _StrictStrList = ()


@dataclass(frozen=True)
class SandboxSpec:
    id: str
    image: str
    profile: str = "container"
    resource_class: str = "shared"
    gpu: GpuSpec | None = None
    required_features: tuple[str, ...] = ()
    command: tuple[str, ...] = ()
    env: dict[str, str] = field(default_factory=dict)
    working_dir: str | None = None
    memory_mb: int | None = None
    cpus: float | None = None
    disk_mb: int | None = None
    network: str = "bridge"
    dns_servers: tuple[str, ...] = ()
    network_policy: SandboxNetworkPolicy = field(default_factory=SandboxNetworkPolicy, kw_only=True)
    ttl_seconds: int | None = None
    parkable: bool = False
    managed_process: bool = False
    ssh: SandboxSshSpec = SandboxSshSpec()
    security: SandboxSecuritySpec | None = None
    filesystem: SandboxFilesystemSpec | None = None
    linux_host: SandboxLinuxHostSpec | None = None
    labels: dict[str, str] = field(default_factory=dict)
    environment_root: str | None = None
    toolkits: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.security is None:
            object.__setattr__(
                self,
                "security",
                linux_host_default_security() if self.profile == "linux_host" else SandboxSecuritySpec(),
            )
        if self.filesystem is None:
            object.__setattr__(
                self,
                "filesystem",
                linux_host_default_filesystem()
                if self.profile in {"linux_host", "linux_session"}
                else SandboxFilesystemSpec(),
            )
        if self.linux_host is None:
            object.__setattr__(
                self,
                "linux_host",
                SandboxLinuxHostSpec(writable_paths=())
                if self.profile == "linux_session"
                else SandboxLinuxHostSpec(),
            )

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SandboxSpec":
        p = validate_dict(_SandboxSpecPayload, raw, label="sandbox")
        sec_raw = p.security
        if p.profile == "linux_host" and (sec_raw is None or isinstance(sec_raw, dict)):
            sec_raw = {**linux_host_default_security().to_dict(), **(sec_raw or {})}
        fs_raw = p.filesystem
        if p.profile in {"linux_host", "linux_session"} and (fs_raw is None or isinstance(fs_raw, dict)):
            fs_raw = {**linux_host_default_filesystem().to_dict(), **(fs_raw or {})}
        lh_raw = p.linux_host
        if p.profile == "linux_session" and (lh_raw is None or isinstance(lh_raw, dict)):
            lh_raw = {"writable_paths": [], **(lh_raw or {})}
        return cls(
            id=p.id,
            image=p.image,
            profile=p.profile,
            resource_class=p.resource_class,
            gpu=GpuSpec.from_dict(p.gpu) if p.gpu is not None else None,
            required_features=p.required_features,
            command=p.command,
            env=dict(p.env),
            working_dir=p.working_dir,
            memory_mb=p.memory_mb,
            cpus=p.cpus,
            disk_mb=p.disk_mb,
            network=p.network,
            dns_servers=p.dns_servers,
            network_policy=SandboxNetworkPolicy.from_dict(p.network_policy),
            ttl_seconds=p.ttl_seconds,
            parkable=p.parkable,
            managed_process=p.managed_process,
            ssh=SandboxSshSpec.from_dict(p.ssh),
            security=SandboxSecuritySpec.from_dict(sec_raw),
            filesystem=SandboxFilesystemSpec.from_dict(fs_raw),
            linux_host=SandboxLinuxHostSpec.from_dict(lh_raw),
            labels=dict(p.labels),
            environment_root=p.environment_root,
            toolkits=p.toolkits,
        )

    def _validate_identity_and_env(self) -> None:
        if not SANDBOX_ID_RE.match(self.id):
            raise ValueError(
                "sandbox id must be 1-64 characters of letters, digits, _, . or - "
                "and start with a letter or digit."
            )
        if not self.image.strip() or "\0" in self.image:
            raise ValueError("sandbox image is required.")
        if self.environment_root is not None and not ENVIRONMENT_ROOT_RE.fullmatch(self.environment_root):
            raise ValueError("environment_root must be a sha256 digest.")
        if len(self.toolkits) > MAX_TOOLKITS:
            raise ValueError(f"at most {MAX_TOOLKITS} toolkits are supported.")
        names = [m[1] if (m := TOOLKIT_REF_RE.fullmatch(ref)) else None for ref in self.toolkits]
        if None in names:
            raise ValueError("toolkits must be name:tag or name@sha256:<digest>.")
        if len(set(names)) != len(names):
            raise ValueError("each toolkit may appear once.")
        if any("\0" in arg for arg in self.command):
            raise ValueError("sandbox command cannot contain NUL.")
        for key, value in self.env.items():
            if not ENV_KEY_RE.match(key):
                raise ValueError(f"invalid environment variable name: {key!r}")
            if "\0" in value:
                raise ValueError("sandbox environment values cannot contain NUL.")
        if any("\0" in k or "\0" in v for k, v in self.labels.items()):
            raise ValueError("sandbox labels cannot contain NUL.")
        reserved = sorted(k for k in self.labels if k.lower().startswith(SANDBOX_RESERVED_LABEL_PREFIX))
        if reserved:
            raise ValueError(
                f"sandbox labels must not use the reserved {SANDBOX_RESERVED_LABEL_PREFIX!r} prefix: {reserved[0]!r}"
            )

    def _validate_resources_and_lifecycle(self) -> None:
        if self.memory_mb is not None and self.memory_mb <= 0:
            raise ValueError("memory_mb must be positive.")
        if self.cpus is not None and self.cpus <= 0:
            raise ValueError("cpus must be positive.")
        if self.disk_mb is not None and self.disk_mb <= 0:
            raise ValueError("disk_mb must be positive.")
        if self.requested_resources() == ResourceQuantity():
            raise ValueError("sandbox resources are required.")
        if self.ttl_seconds is not None and self.ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive.")
        if self.parkable:
            if self.memory_mb is None:
                raise ValueError("parkable sandboxes require an explicit memory_mb limit.")
            if self.disk_mb is None:
                raise ValueError("parkable sandboxes require an explicit disk_mb limit.")
            if self.ssh.enabled:
                raise ValueError(
                    "parkable sandboxes cannot expose SSH because direct host-port "
                    "sessions bypass the hibernation lifecycle barrier."
                )
        if self.managed_process:
            if self.profile != "container":
                raise ValueError("managed_process currently requires the container profile.")
            if self.command:
                raise ValueError("managed_process sandboxes start their primary command through the job API.")
            if self.security.read_only_rootfs:
                raise ValueError("managed_process requires a writable rootfs for its checkpointed ledger.")
            if self.security.supplementary_groups:
                raise ValueError("managed_process does not yet support supplementary groups")
        if self.profile not in SANDBOX_PROFILES:
            raise ValueError("profile must be one of: " + ", ".join(sorted(SANDBOX_PROFILES)))
        if self.resource_class not in SANDBOX_RESOURCE_CLASSES:
            raise ValueError("resource_class must be one of: " + ", ".join(sorted(SANDBOX_RESOURCE_CLASSES)))
        if self.resource_class == "dedicated":
            if self.cpus is None or self.cpus < 1 or self.cpus != int(self.cpus):
                raise ValueError("dedicated sandboxes require a positive integer cpus limit.")
            if self.memory_mb is None:
                raise ValueError("dedicated sandboxes require an explicit memory_mb limit.")
            if self.parkable:
                raise ValueError("dedicated sandboxes do not support parkable lifecycle yet.")
        if self.gpu is not None:
            if not isinstance(self.gpu, GpuSpec):
                raise ValueError("gpu must be a GpuSpec")
            if self.parkable:
                raise ValueError("GPU sandboxes do not support parkable lifecycle yet.")

    def _validate_networking_and_subspecs(self) -> None:
        if not isinstance(self.network_policy, SandboxNetworkPolicy):
            raise ValueError("network_policy must be a SandboxNetworkPolicy")
        if self.network_policy.egress == "relay":
            if self.network != "bridge":
                raise ValueError("relay egress requires bridge networking")
            if self.dns_servers or self.ssh.enabled:
                raise ValueError("relay egress does not allow custom DNS or inbound SSH")
        if self.network not in {"none", "bridge"}:
            raise ValueError("network must be either 'none' or 'bridge'.")
        from .environment_contract import validate_requirements

        if len(self.required_features) > 64 or any(
            not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9-]{0,63}", name)
            for name in self.required_features
        ):
            raise ValueError("required_features must contain at most 64 feature names")
        validate_requirements(self)
        if len(self.dns_servers) > 3:
            raise ValueError("at most three DNS servers are supported")
        for server in self.dns_servers:
            ipaddress.IPv4Address(server)
        if self.dns_servers and self.network == "none":
            raise ValueError("DNS servers require bridge networking")
        self.ssh.validate()
        self.security.validate()
        self.filesystem.validate()
        self.linux_host.validate()
        if self.working_dir is not None:
            validate_container_path("working_dir", self.working_dir)
        if self.ssh.enabled and self.network != "bridge":
            raise ValueError("ssh-enabled sandboxes must use bridge networking.")

    def validate(self) -> None:
        self._validate_identity_and_env()
        self._validate_resources_and_lifecycle()
        self._validate_networking_and_subspecs()

    def to_dict(self) -> dict[str, Any]:
        raw = asdict(self)
        if self.network_policy.egress == "direct":
            raw.pop("network_policy")
        else:
            raw["network_policy"] = self.network_policy.to_dict()
        for key, value in (("required_features", self.required_features), ("dns_servers", self.dns_servers), ("toolkits", self.toolkits)):
            if value:
                raw[key] = list(value)
            else:
                raw.pop(key)
        raw["command"] = list(self.command)
        raw["ssh"] = self.ssh.to_dict()
        raw["security"] = self.security.to_dict()
        raw["filesystem"] = self.filesystem.to_dict()
        raw["linux_host"] = self.linux_host.to_dict()
        if self.environment_root is None:
            raw.pop("environment_root")
        if self.resource_class == "shared":
            raw.pop("resource_class")
        if self.gpu is None:
            raw.pop("gpu")
        else:
            raw["gpu"] = self.gpu.to_dict()
        return raw

    def requested_resources(self) -> ResourceQuantity:
        disk_mb = self.disk_mb or 0
        if self.parkable:
            if self.memory_mb is None or self.disk_mb is None:
                raise ValueError("parkable sandbox resources require memory_mb and disk_mb")
            disk_mb = hibernation_disk_reservation_mb(memory_mb=self.memory_mb, writable_disk_mb=self.disk_mb)
        return ResourceQuantity(vcpu=self.cpus or 0.0, memory_mb=self.memory_mb or 0, disk_mb=disk_mb)


@dataclass(frozen=True)
class NodeDrainState:
    draining: bool = False
    token: str = ""
    drain_activity_epoch: int = 0
    admission_open: bool = True

    @classmethod
    def from_dict(cls, raw: object) -> "NodeDrainState":
        if not isinstance(raw, dict):
            return cls()
        draining = bool(raw.get("draining", False))
        token = str(raw.get("token") or "").strip()
        try:
            epoch = int(raw.get("drain_activity_epoch", 0))
        except (TypeError, ValueError) as exc:
            raise ValueError("drain activity epoch must be an integer") from exc
        if epoch < 0:
            raise ValueError("drain activity epoch cannot be negative")
        if draining and not token:
            raise ValueError("persisted draining state requires a token")
        return cls(draining=draining, token=token, drain_activity_epoch=epoch, admission_open=not draining)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class SandboxActivitySnapshot:
    records: tuple[Any, ...]
    active_sandboxes: int
    used_resources: ResourceQuantity
    reserved_resources: ResourceQuantity
    activity_revision: int
    active_operations: int = 0
    active_sandbox_creates: int = 0


@dataclass(frozen=True)
class NodeDrainSnapshot:
    activity: SandboxActivitySnapshot
    drain: NodeDrainState
    active_image_builds: int
    storage_dependencies: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def ready(self) -> bool:
        return (
            self.drain.draining
            and not self.drain.admission_open
            and self.drain.drain_activity_epoch == self.activity.activity_revision
            and not self.activity.records
            and self.activity.active_operations == 0
            and self.active_image_builds == 0
        )


@dataclass(frozen=True)
class CommandResult:
    argv: tuple[str, ...]
    exit_code: int
    stdout: str = ""
    stderr: str = ""
    stdout_bytes: bytes = b""
    stderr_bytes: bytes = b""


class CommandExecutor(Protocol):
    def run(self, argv: tuple[str, ...], *, input: bytes | None = None) -> CommandResult: ...


class SubprocessExecutor:
    def run(self, argv: tuple[str, ...], *, input: bytes | None = None) -> CommandResult:
        completed = subprocess.run(list(argv), input=input, check=False, capture_output=True)
        stdout = completed.stdout or b""
        stderr = completed.stderr or b""
        return CommandResult(
            argv=argv,
            exit_code=completed.returncode,
            stdout=stdout.decode("utf-8", errors="replace"),
            stderr=stderr.decode("utf-8", errors="replace"),
            stdout_bytes=stdout,
            stderr_bytes=stderr,
        )


def linux_host_default_security() -> SandboxSecuritySpec:
    return SandboxSecuritySpec(
        user=None, cap_drop=(), cap_add=(), no_new_privileges=False,
        pids_limit=None, read_only_rootfs=False, init=True,
    )


def linux_host_default_filesystem() -> SandboxFilesystemSpec:
    return SandboxFilesystemSpec(
        enforce_disk_quota=False, workspace_path="/workspace", tmpfs_mb=256, run_tmpfs_mb=64,
    )


def sandbox_spec_fingerprint(spec: SandboxSpec) -> str:
    raw = json.dumps(spec.to_dict(), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def sandbox_specs_match(existing: SandboxSpec, requested: SandboxSpec) -> bool:
    return existing == requested


def validate_security_value(name: str, value: str) -> None:
    if not value:
        raise ValueError(f"{name} cannot be empty.")
    if "\n" in value or "\r" in value:
        raise ValueError(f"{name} cannot contain newlines.")
    if not SECURITY_VALUE_RE.match(value):
        raise ValueError(f"{name} contains unsupported characters.")


def validate_container_path(name: str, value: str) -> None:
    validate_guest_path(name, value)
