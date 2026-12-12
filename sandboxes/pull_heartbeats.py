"""Gateway-side pull-heartbeat polling for air-gapped HPC compute nodes.

Compute nodes on systems like JSC JUPITER have no direct outbound internet
access and cannot push ``POST /v1/nodes/heartbeat`` to the gateway. Instead,
``ucloud-podworker`` listens on the compute node's internal cluster interface
(``--listen 0.0.0.0:<port>``) and the gateway reaches it inward through a
single multiplexed SSH SOCKS5 forward tunnel exposed by ``ucloud-gatewayd`` at
``http://127.0.0.1:18091/forward/<site>/<host>:<port>``.

This module polls ``GET <node_url>/v1/heartbeat`` on registered offline targets,
rewrites ``node_url`` to the canonical forward-proxy URL, and feeds the payload
into the gateway's standard heartbeat ingest path.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
import json
from pathlib import Path
from threading import Lock
from typing import Any, Callable, Mapping, Sequence
from urllib import request

from .models import utc_now

DEFAULT_FORWARD_PROXY_BASE_URL = "http://127.0.0.1:18091"
DEFAULT_PULL_TIMEOUT_SECONDS = 5.0
MAX_HEARTBEAT_RESPONSE_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True)
class PullTarget:
    """One offline HPC compute node reachable through ``gatewayd /forward/``."""

    site: str
    host: str
    port: int
    node_id: str = ""
    job_id: str = ""
    pool: str = ""
    forward_proxy_base_url: str = DEFAULT_FORWARD_PROXY_BASE_URL

    def __post_init__(self) -> None:
        if not self.site or "/" in self.site or " " in self.site:
            raise ValueError(f"invalid forward site name: {self.site!r}")
        if not self.host or "/" in self.host or " " in self.host:
            raise ValueError(f"invalid target host: {self.host!r}")
        if isinstance(self.port, bool) or not isinstance(self.port, int) or not 1 <= self.port <= 65535:
            raise ValueError(f"invalid target port: {self.port!r}")

    @property
    def target_key(self) -> str:
        return f"{self.site}/{self.host}:{self.port}"

    @property
    def node_url(self) -> str:
        base = self.forward_proxy_base_url.rstrip("/")
        return f"{base}/forward/{self.site}/{self.host}:{self.port}"

    @classmethod
    def from_dict(
        cls,
        raw: Mapping[str, Any],
        *,
        default_forward_proxy_base_url: str = DEFAULT_FORWARD_PROXY_BASE_URL,
    ) -> "PullTarget":
        return cls(
            site=str(raw.get("site") or "").strip(),
            host=str(raw.get("host") or "").strip(),
            port=int(raw.get("port") or 0),
            node_id=str(raw.get("node_id") or "").strip(),
            job_id=str(raw.get("job_id") or "").strip(),
            pool=str(raw.get("pool") or "").strip(),
            forward_proxy_base_url=str(
                raw.get("forward_proxy_base_url") or default_forward_proxy_base_url
            ).strip(),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "site": self.site,
            "host": self.host,
            "port": self.port,
            "node_id": self.node_id,
            "job_id": self.job_id,
            "pool": self.pool,
            "forward_proxy_base_url": self.forward_proxy_base_url,
        }


@dataclass(frozen=True)
class PullPollResult:
    target_key: str
    node_url: str
    ok: bool
    node_id: str = ""
    error: str = ""


def load_pull_targets_manifest(
    path: Path,
    *,
    default_forward_proxy_base_url: str = DEFAULT_FORWARD_PROXY_BASE_URL,
) -> list[PullTarget]:
    """Load offline HPC worker targets from a JSON manifest file.

    Supports both ``{"targets": [...]}`` and a bare JSON list ``[...]`` so
    operators using manually unlocked SSH sessions can register active Slurm
    allocations by writing a small JSON file on the gateway host.
    """

    if not path.exists():
        return []
    raw = json.loads(path.read_text(encoding="utf-8"))
    items = raw.get("targets", []) if isinstance(raw, dict) else raw
    if not isinstance(items, list):
        raise ValueError("pull targets manifest must be a JSON list or object with 'targets'")
    return [
        PullTarget.from_dict(
            item,
            default_forward_proxy_base_url=default_forward_proxy_base_url,
        )
        for item in items
        if isinstance(item, Mapping)
    ]


def fetch_worker_heartbeat_http(
    target: PullTarget,
    *,
    node_control_token: str = "",
    timeout_seconds: float = DEFAULT_PULL_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Fetch ``GET <target.node_url>/v1/heartbeat`` through ``gatewayd``."""

    url = f"{target.node_url}/v1/heartbeat"
    headers = {"Accept": "application/json"}
    if node_control_token:
        headers["Authorization"] = f"Bearer {node_control_token}"
    req = request.Request(url, headers=headers, method="GET")
    with request.urlopen(req, timeout=timeout_seconds) as resp:
        body = resp.read(MAX_HEARTBEAT_RESPONSE_BYTES + 1)
        if len(body) > MAX_HEARTBEAT_RESPONSE_BYTES:
            raise ValueError("worker heartbeat response exceeds size limit")
        parsed = json.loads(body.decode("utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError("worker heartbeat response must be a JSON object")
    return parsed


def normalize_pulled_heartbeat(
    target: PullTarget,
    raw_heartbeat: Mapping[str, Any],
    *,
    now: datetime,
) -> dict[str, Any]:
    """Stamp canonical forward ``node_url``, identity fallbacks, and timestamp."""

    payload = dict(raw_heartbeat)
    payload["node_url"] = target.node_url
    if target.node_id and not payload.get("node_id"):
        payload["node_id"] = target.node_id
    if target.job_id and not payload.get("job_id"):
        payload["job_id"] = target.job_id
    if target.pool:
        labels = dict(payload.get("labels") or {})
        labels.setdefault("ucloud-sandboxes/pool", target.pool)
        payload["labels"] = labels
    iso_now = now.isoformat()
    payload["received_at"] = iso_now
    payload.setdefault("updated_at", iso_now)
    return payload


class PullHeartbeatPoller:
    """Polls offline HPC compute nodes inward and ingests their heartbeats."""

    def __init__(
        self,
        *,
        ingest_heartbeat: Callable[[dict[str, Any]], Any],
        node_control_token: str = "",
        fetcher: Callable[[PullTarget], dict[str, Any]] | None = None,
        timeout_seconds: float = DEFAULT_PULL_TIMEOUT_SECONDS,
        max_workers: int = 8,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._ingest = ingest_heartbeat
        self._node_control_token = node_control_token
        self._timeout_seconds = max(0.5, float(timeout_seconds))
        self._max_workers = max(1, int(max_workers))
        self._clock = clock
        self._fetcher = fetcher or (
            lambda target: fetch_worker_heartbeat_http(
                target,
                node_control_token=self._node_control_token,
                timeout_seconds=self._timeout_seconds,
            )
        )
        self._lock = Lock()
        self._targets: dict[str, PullTarget] = {}

    def register(self, target: PullTarget) -> None:
        with self._lock:
            self._targets[target.target_key] = target

    def unregister(self, target_key: str) -> None:
        with self._lock:
            self._targets.pop(target_key, None)

    def replace_targets(self, targets: Sequence[PullTarget]) -> None:
        with self._lock:
            self._targets = {item.target_key: item for item in targets}

    def list_targets(self) -> list[PullTarget]:
        with self._lock:
            return list(self._targets.values())

    def sync_from_manifest(
        self,
        manifest_path: Path,
        *,
        default_forward_proxy_base_url: str = DEFAULT_FORWARD_PROXY_BASE_URL,
    ) -> list[PullTarget]:
        targets = load_pull_targets_manifest(
            manifest_path,
            default_forward_proxy_base_url=default_forward_proxy_base_url,
        )
        self.replace_targets(targets)
        return targets

    def _poll_target(self, target: PullTarget, now: datetime) -> PullPollResult:
        try:
            raw = self._fetcher(target)
            normalized = normalize_pulled_heartbeat(target, raw, now=now)
            self._ingest(normalized)
            return PullPollResult(
                target_key=target.target_key,
                node_url=target.node_url,
                ok=True,
                node_id=str(normalized.get("node_id") or ""),
            )
        except Exception as exc:
            return PullPollResult(
                target_key=target.target_key,
                node_url=target.node_url,
                ok=False,
                error=str(exc),
            )

    def poll_once(self, *, now: datetime | None = None) -> list[PullPollResult]:
        targets = self.list_targets()
        if not targets:
            return []
        ts = now or self._clock()
        workers = min(self._max_workers, len(targets))
        if workers == 1:
            return [self._poll_target(target, ts) for target in targets]
        with ThreadPoolExecutor(max_workers=workers) as pool:
            return list(pool.map(lambda item: self._poll_target(item, ts), targets))


def render_ssh_forward_command(
    login_host: str,
    *,
    user: str,
    socks_bind: str = "127.0.0.1:1080",
    identity_file: str = "",
) -> list[str]:
    """Build a compliant single-connection SSH SOCKS5 forward command.

    Runs zero processes on the remote HPC login node (``-N``), disables agent
    and X11 forwarding (JSC requirement), and keeps the private key strictly on
    the local/gateway host (never on HPC storage).
    """

    if not login_host.strip() or not user.strip():
        raise ValueError("login_host and user are required")
    cmd = [
        "ssh",
        "-N",
        "-D",
        socks_bind.strip(),
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "ServerAliveInterval=30",
        "-o",
        "ServerAliveCountMax=3",
        "-o",
        "ForwardAgent=no",
        "-o",
        "ForwardX11=no",
        "-o",
        "ClearAllForwardings=no",
    ]
    if identity_file.strip():
        cmd.extend(["-i", identity_file.strip(), "-o", "IdentitiesOnly=yes"])
    cmd.append(f"{user.strip()}@{login_host.strip()}")
    return cmd
