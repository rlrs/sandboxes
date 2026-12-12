"""A local fleet: real gateway and direct node agents over loopback HTTP.

Each node is assembled the way ``build_direct_runtime_service`` and
``cmd_serve_direct_node_agent`` assemble one, for ``network=none`` and the
legacy (non-split) storage layout. Production code runs everywhere except at
these boundaries:

- ``runsc`` is ``fake_runsc.py`` behind a per-node wrapper, and the Warden's
  ``proc_root`` is a harness directory exposing the sentry's real /proc
  stat/cmdline/exe plus a faked cgroup line.
- ``mount``/``umount``/``mountpoint`` for the sandbox overlay are
  ``fake_mount.py`` behind per-node wrappers.
- The storage-native service is the real service and unix-socket server with
  ``storage.FakeBlockBackend`` and ``storage.FakeStorageHost``.
- Images are signed environments on a local HTTP registry
  (``environments.py``), read by the production ``EnvironmentRootfsStore``
  through each node's ``FakeEnvironmentBackend`` and fake mounts. With
  ``environments=False`` they come from ``images.ImageCatalog`` through
  ``images.LocalRootfsStore``, and the node's image "pull" is
  ``DockerImageRuntime(dry_run=True)``.
- Host metrics are a sample the test sets (``FleetNode.sample_metrics``),
  and heartbeats are relayed on demand by ``LocalFleet.heartbeat()``, as the
  production heartbeat timer would.
- The agent runs as it does behind noded, on TCP without noded in front: a
  foreign registry writer, the exec fence, the create handoff and the pause
  tier (relay parks may pause in place), with its internal routes off. Nothing
  runs idle pauses, local waits or paused reclaim, which are noded's.
- With ``rust_admission=True`` each node's admission runs in a real
  ``ucloud-noded --admission-only`` (tests/noded_admission.py) that outlives
  agent restarts, as noded does on a worker.

The gateway uses distinct real tokens and PostgreSQL routing through the
production descriptor, on its own schema (``UCLOUD_TEST_POSTGRES_DSN``; a
fleet skips its test without it).
Node agents run in the test process, or with ``node_processes=True`` each in
its own process (``node_process.py``) so a test can SIGKILL it mid-operation.
"""

from __future__ import annotations

from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import inspect
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from typing import Callable, Iterator
import unittest
from urllib.parse import quote, urlparse
import uuid
import weakref

from sandboxes import routing
from sandboxes.agent import fetch_node_agent_heartbeat, post_heartbeat_with_headers
from sandboxes.control_plane import build_server
from sandboxes.models import NodeRuntimeMetrics

from . import faults
from .assembly import (
    NodeAgentConfig,
    fixed_metrics,
    noded_binary,
    read_disk_claims_mb,
    read_registration,
    write_metrics_override,
    write_standalone_config,
)
from .environments import EnvironmentBackendService, EnvironmentPublisher, FakeEnvironmentBackend, FakeOciRegistry
from .fake_runsc import kill_exec_groups
from .images import ImageCatalog
from ..support import POSTGRES_DSN, POSTGRES_SKIP_REASON, create_routing_file, drop_routing_schema, wait_until


class _FileReached:
    def __init__(self, path: Path) -> None:
        self._path = path

    def wait(self, timeout: float = 15.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._path.exists():
                return True
            time.sleep(0.01)
        return self._path.exists()


class _FileRelease:
    def __init__(self, hold_file: Path, reached_file: Path) -> None:
        self._hold_file = hold_file
        self._reached_file = reached_file

    def set(self) -> None:
        self._hold_file.unlink(missing_ok=True)
        self._reached_file.unlink(missing_ok=True)


class _StorageHoldHost:
    """File-based fault-injection hold gate for embedded Rust FakeDirectoryStorage."""

    def __init__(self, hold_dir: Path) -> None:
        self._hold_dir = hold_dir

    def hold(self, operation: str) -> SimpleNamespace:
        self._hold_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        hold_file = self._hold_dir / f"{operation}.hold"
        reached_file = self._hold_dir / f"{operation}.reached"
        reached_file.unlink(missing_ok=True)
        hold_file.write_text("1", encoding="ascii")
        return SimpleNamespace(
            reached=_FileReached(reached_file),
            release=_FileRelease(hold_file, reached_file),
        )

    def release_holds(self) -> None:
        if not self._hold_dir.is_dir():
            return
        for path in self._hold_dir.iterdir():
            path.unlink(missing_ok=True)


class _JournalDevicesView:
    """Read-only view of active devices from embedded Rust FakeDirectoryStorage."""

    def __init__(self, state_path: Path, journal_path: Path) -> None:
        self._state_path = state_path
        self._journal_path = journal_path

    @property
    def devices(self) -> dict[int, SimpleNamespace]:
        if self._state_path.exists():
            try:
                raw = json.loads(self._state_path.read_text(encoding="utf-8"))
                return {
                    int(dev_id): SimpleNamespace(volume_root=Path(dev["volume_root"]))
                    for dev_id, dev in (raw.get("devices") or {}).items()
                }
            except (OSError, ValueError, KeyError):
                pass
        if not self._journal_path.exists():
            return {}
        try:
            conn = sqlite3.connect(f"file:{self._journal_path}?mode=ro", uri=True)
            try:
                rows = conn.execute("SELECT record_json FROM volumes WHERE state != 'deleted'").fetchall()
            finally:
                conn.close()
        except sqlite3.Error:
            return {}
        out: dict[int, SimpleNamespace] = {}
        for (raw,) in rows:
            rec = json.loads(raw)
            dev_id = rec.get("device_id")
            if dev_id is not None:
                out[int(dev_id)] = SimpleNamespace(volume_root=Path(rec["runtime_dir"]).parent)
        return out

HARNESS = Path(__file__).resolve().parent
PYTHON = Path(os.path.realpath(sys.executable))
DEFAULT_IMAGE = "harness/base:1"
# Scenarios send heartbeats explicitly; the periodic one never fires in a test.
HEARTBEAT_INTERVAL_SECONDS = 3600


def root_owned_init_binary() -> Path:
    """``DirectOciConfigBuilder`` requires a root-owned, immutable init.

    The fake runtime never runs it; any such host executable will do.
    """
    for candidate in (shutil.which("true"), "/usr/bin/true", "/bin/true"):
        if not candidate:
            continue
        path = Path(os.path.realpath(candidate))
        try:
            info = path.stat()
        except OSError:
            continue
        if (
            stat.S_ISREG(info.st_mode)
            and info.st_uid == 0
            and info.st_mode & 0o111
            and not info.st_mode & 0o022
        ):
            return path
    raise unittest.SkipTest("local fleet requires a root-owned init executable")


@dataclass(frozen=True)
class FleetTokens:
    gateway: str
    sandbox_api: str
    heartbeat: str
    node_control: str

    @classmethod
    def generate(cls) -> "FleetTokens":
        return cls(*(f"{label}-{secrets.token_hex(12)}" for label in (
            "gateway", "sandbox", "heartbeat", "node")))


@dataclass(frozen=True)
class Response:
    status: int
    headers: dict[str, str]
    body: bytes

    def json(self):
        return json.loads(self.body) if self.body else None


@dataclass(frozen=True)
class ExecResult:
    session_id: str
    exit_code: int | None
    stdout: str
    stderr: str
    events: tuple[dict, ...] = field(repr=False)


def _scratch_root() -> str | None:
    """tmpfs when usable: every registry and journal commit fsyncs, and on a
    shared disk those fsyncs dominate a scenario's run time. The fakes are
    executables under the fleet root, so the mount must allow exec."""
    shm = Path("/dev/shm")
    try:
        usable = os.access(shm, os.W_OK | os.X_OK) and not os.statvfs(shm).f_flag & os.ST_NOEXEC
    except OSError:
        usable = False
    return str(shm) if usable else None


def _process_ticks(pid: int) -> int | None:
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
    except OSError:
        return None
    fields = raw[raw.rfind(")") + 2:].split()
    return None if fields[0] in {"Z", "X"} else int(fields[19])


def process_alive(pid: int) -> bool:
    """True while ``pid`` runs and is not a zombie."""
    return _process_ticks(pid) is not None


def _write_wrapper(path: Path, module: str, call: str) -> None:
    path.write_text(
        f"#!{PYTHON} -S\n"
        "import sys\n"
        f"sys.path.insert(0, {str(HARNESS)!r})\n"
        f"import {module}\n"
        f"raise SystemExit({call})\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _request(origin: str, method: str, path: str, credential: str, *, payload: object | None = None,
             body: bytes | None = None, headers: dict[str, str] | None = None,
             timeout: float = 30.0) -> Response:
    headers = {**(headers or {}), "Authorization": f"Bearer {credential}"}
    if payload is not None:
        body = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    parsed = urlparse(origin)
    connection = HTTPConnection(parsed.hostname, parsed.port, timeout=timeout)
    try:
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        return Response(response.status, response.headers, response.read())
    finally:
        connection.close()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class _ObserverProxyServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def _build_observer_proxy(
    port: int,
    get_backend_port: Callable[[], int],
    *,
    on_request: Callable[[str, str], None],
    connections: weakref.WeakSet[socket.socket],
    get_heartbeat_override: Callable[[], Callable[[dict], dict] | None],
) -> _ObserverProxyServer:
    hop_by_hop = frozenset({
        "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
        "te", "trailers", "transfer-encoding", "upgrade",
    })

    class ProxyHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

        def _forward(self) -> None:
            on_request(self.command, self.path)
            backend_port = get_backend_port()
            length_header = self.headers.get("Content-Length")
            body = self.rfile.read(int(length_header)) if length_header is not None else None
            headers = {
                k: v for k, v in self.headers.items()
                if k.lower() not in hop_by_hop and k.lower() != "host"
            }
            headers["Host"] = f"127.0.0.1:{backend_port}"
            headers["Connection"] = "close"
            conn = HTTPConnection("127.0.0.1", backend_port, timeout=60.0)
            try:
                conn.request(self.command, self.path, body=body, headers=headers)
                resp = conn.getresponse()
                resp_body = resp.read()
                override = get_heartbeat_override() if (self.command == "GET" and self.path == "/v1/heartbeat" and resp.status == 200) else None
                if override is not None:
                    decoded = json.loads(resp_body)
                    if isinstance(decoded, dict) and isinstance(decoded.get("heartbeat"), dict):
                        decoded["heartbeat"] = override(decoded["heartbeat"])
                        resp_body = json.dumps(decoded).encode("utf-8")
                self.send_response(resp.status, resp.reason)
                for k, v in resp.getheaders():
                    if k.lower() in hop_by_hop or k.lower() == "content-length":
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if resp_body:
                    self.wfile.write(resp_body)
                self.close_connection = True
            except OSError:
                self.close_connection = True
            finally:
                conn.close()

        do_GET = do_POST = do_PUT = do_DELETE = do_HEAD = do_PATCH = _forward

    server = _ObserverProxyServer(("127.0.0.1", port), ProxyHandler)
    accept = server.get_request

    def tracked_accept():
        connection, address = accept()
        connections.add(connection)
        return connection, address

    server.get_request = tracked_accept
    return server


def _serve(server) -> threading.Thread:
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    return thread


def _wait_for_handlers(server, name: str, timeout: float = 30.0) -> None:
    """Wait until no request handler of the closed ``server`` still runs.

    Process exit would end them. In-process handler threads outlive
    ``server_close`` and would otherwise keep writing into the fleet's
    directory while it is removed. A handler holds a request slot until it
    returns, so holding every slot proves none runs.
    """
    if not hasattr(server, "max_request_threads"):
        return
    deadline = time.monotonic() + timeout
    held = 0
    try:
        while held < server.max_request_threads:
            if not server._request_slots.acquire(timeout=max(0.0, deadline - time.monotonic())):
                raise AssertionError(f"{name}: a request handler still runs {timeout:g} s after close")
            held += 1
    finally:
        for _ in range(held):
            server._request_slots.release()


class FleetNode:
    """One worker VM: storage daemon, Warden state and a node-agent process."""

    def __init__(self, fleet: "LocalFleet", index: int) -> None:
        self.fleet = fleet
        self.index = index
        self.root = fleet.root / f"node-{index}"
        self.job_id = f"harness-job-{index}"
        self.node_id = f"harness-node-{index}"
        self.bin = self.root / "bin"
        self.proc_root = self.root / "proc"
        self.state_root = self.root / "state"
        self.volumes = self.root / "volumes"
        self.runtime_root = self.state_root / "runsc"
        self.faults = self.bin / "faults"
        self.boot_id = uuid.uuid4()
        self._sample_metrics: Callable[[], NodeRuntimeMetrics | None] = fixed_metrics
        self._requests: list[tuple[str, str]] = []
        self.port = 0
        self.url: str | None = None
        self.server = None
        # Running standalone Rust ucloud-noded process and its (pid, ticks).
        self._noded_proc: subprocess.Popen | None = None
        self._noded_port: int = 0
        self.process: tuple[int, int | None] | None = None
        self._thread: threading.Thread | None = None
        self._socket_dir: Path | None = None
        self.storage_root = self.root / "storage"
        self.storage_backend: _JournalDevicesView | None = None
        self.storage_host: _StorageHoldHost | None = None
        self.environment_backend: FakeEnvironmentBackend | None = None
        self.environment_socket: Path | None = None
        self._environment_service: EnvironmentBackendService | None = None
        self._connections: weakref.WeakSet[socket.socket] = weakref.WeakSet()
        self._metrics_file: Path = self.root / "metrics-override.json"
        self._metrics_lock = threading.Lock()
        self._metrics_stop = threading.Event()
        self._metrics_thread: threading.Thread | None = None
        self.heartbeat_override: Callable[[dict], dict] | None = None

    def _sync_metrics(self) -> None:
        with self._metrics_lock:
            write_metrics_override(self._metrics_file, self._sample_metrics())

    def _start_metrics_sync(self) -> None:
        self._metrics_stop.clear()
        def _loop() -> None:
            while not self._metrics_stop.wait(0.03):
                with suppress(OSError):
                    self._sync_metrics()
        self._metrics_thread = threading.Thread(target=_loop, name=f"metrics-sync-{self.node_id}", daemon=True)
        self._metrics_thread.start()

    def _stop_metrics_sync(self) -> None:
        self._metrics_stop.set()
        thread, self._metrics_thread = self._metrics_thread, None
        if thread is not None:
            thread.join(timeout=2.0)

    @property
    def sample_metrics(self) -> Callable[[], NodeRuntimeMetrics | None]:
        """The host sample behind heartbeats and live admission, read uncached."""
        return self._sample_metrics

    @sample_metrics.setter
    def sample_metrics(self, provider: Callable[[], NodeRuntimeMetrics | None]) -> None:
        self._sample_metrics = provider
        if self.running:
            self._sync_metrics()

    @property
    def requests(self) -> list[tuple[str, str]]:
        """(method, path) of every request this node's daemon received."""
        return self._requests

    # -- lifecycle -----------------------------------------------------------

    def provision(self) -> None:
        for path in (
            self.bin, self.faults, self.state_root, self.volumes, self.root / "mounts",
            self.runtime_root, self.runtime_root / "warden-locks", self.runtime_root / "warden-paused",
        ):
            path.mkdir(mode=0o700, parents=True, exist_ok=True)
            path.chmod(0o700)
        (self.proc_root / "sys/kernel/random").mkdir(mode=0o700, parents=True)
        self.set_boot_id(self.boot_id)
        runsc_config = self.bin / "fake-runsc.json"
        runsc_config.write_text(json.dumps({
            "proc_root": str(self.proc_root),
            "python": str(PYTHON),
            "python_home": sys.base_prefix,
            "faults": str(self.faults),
        }), encoding="utf-8")
        _write_wrapper(self.bin / "runsc", "fake_runsc",
                       f"fake_runsc.main(sys.argv, {str(runsc_config)!r})")
        # The Warden trusts runsc or its packaged sentry as a sandbox's exe.
        # The fake sentry is the interpreter, so the companion names it.
        (self.bin / "gvisor-bin").mkdir(mode=0o700)
        os.symlink(PYTHON, self.bin / "gvisor-bin" / "gvisor_sentry")
        mount_config = self.bin / "fake-mount.json"
        mount_config.write_text(json.dumps({
            "table": str(self.root / "mounts"), "faults": str(self.faults),
        }), encoding="utf-8")
        for kind in ("mount", "umount", "mountpoint"):
            _write_wrapper(self.bin / kind, "fake_mount",
                           f"fake_mount.main({kind!r}, sys.argv, {str(mount_config)!r})")
        self._start_storage()
        self.environment_backend = FakeEnvironmentBackend(
            self.root / "environment-backend", self.fleet.publisher.environments, self.root / "mounts")
        self.environment_socket = self._socket_path(self.root / "environment-backend", "backend.sock")
        self._environment_service = EnvironmentBackendService(self.environment_socket, self.environment_backend)

    def _socket_path(self, directory: Path, name: str) -> Path:
        path = directory / name
        if len(str(path)) <= 100:
            return path
        # AF_UNIX paths are bounded; keep long temporary roots usable.
        if self._socket_dir is None:
            self._socket_dir = Path(tempfile.mkdtemp(prefix="ucloud-local-fleet-"))
        return self._socket_dir / name

    def _start_storage(self) -> None:
        self.storage_root.mkdir(mode=0o700, exist_ok=True)
        (self.storage_root / "holds").mkdir(mode=0o700, exist_ok=True)
        (self.storage_root / "global.json").write_text("{}\n", encoding="ascii")
        self.storage_backend = _JournalDevicesView(
            self.storage_root / "runtime" / ".fake-state.json",
            self.storage_root / "journal.sqlite",
        )
        self.storage_host = _StorageHoldHost(self.storage_root / "holds")

    def _agent_config(self) -> NodeAgentConfig:
        assert self.fleet.registry is not None and self.fleet.publisher is not None
        assert self.environment_socket is not None
        return NodeAgentConfig(
            bin=str(self.bin), proc_root=str(self.proc_root), state_root=str(self.state_root),
            volumes=str(self.volumes), runtime_root=str(self.runtime_root),
            storage_root=str(self.storage_root), init_binary=str(self.fleet.init_binary),
            job_id=self.job_id, node_id=self.node_id, deployment_id=self.fleet.deployment_id,
            node_control_token=self.fleet.tokens.node_control, node_epoch=self.boot_id.hex,
            port=self.port, url=self.url, admission_wait_seconds=self.fleet.admission_wait_seconds,
            heartbeat_url=self.fleet.gateway_url + "/v1/nodes/heartbeat",
            heartbeat_token=self.fleet.tokens.heartbeat,
            heartbeat_interval_seconds=HEARTBEAT_INTERVAL_SECONDS,
            rust_admission=True,
            environment_registry_url=self.fleet.registry.url,
            environment_repository=self.fleet.publisher.repository,
            environment_trusted_keys={key: value.hex() for key, value in self.fleet.publisher.trusted_keys.items()},
            environment_backend_socket=str(self.environment_socket),
            mount_table=str(self.root / "mounts"),
            rafs_capable=self.fleet.rafs_capable,
            checkpoint_registry_url=self.fleet.registry.url if self.fleet.commit_registry else "",
            checkpoint_registry_repository="ucloud-commits" if self.fleet.commit_registry else "",
            dedicated=self._dedicated_config(),
        )

    def _dedicated_config(self) -> dict | None:
        raw = self.fleet.dedicated_nodes.get(self.index)
        if not raw:
            return None
        cfg = dict(raw)
        if cfg.get("enabled") and not cfg.get("sys_cpu_root"):
            cores = int(cfg.pop("synthetic_physical_cores", 4))
            threads = int(cfg.pop("synthetic_threads_per_core", 2))
            sys_cpu = self.root / "sys-cpu"
            for core in range(cores):
                lo = core * threads
                hi = lo + threads - 1
                siblings = f"{lo}-{hi}" if threads > 1 else str(lo)
                for cpu in range(lo, hi + 1):
                    topo = sys_cpu / f"cpu{cpu}" / "topology"
                    topo.mkdir(parents=True, exist_ok=True)
                    (topo / "thread_siblings_list").write_text(f"{siblings}\n", encoding="ascii")
            cfg["sys_cpu_root"] = str(sys_cpu)
        return cfg

    @property
    def running(self) -> bool:
        return self._noded_proc is not None and self._noded_proc.poll() is None

    def start(self) -> None:
        """Start standalone Rust ``ucloud-noded`` over this node's durable state."""
        if self.running:
            raise RuntimeError("node daemon is already running")

        def on_request(method: str, path: str) -> None:
            self._requests.append((method, path))
            self._sync_metrics()

        # Bind the observer proxy first so port 0 is assigned atomically by the
        # kernel and held while ucloud-noded starts (no TOCTOU port race under
        # parallel test runs).
        self.server = _build_observer_proxy(
            self.port,
            lambda: self._noded_port,
            on_request=on_request,
            connections=self._connections,
            get_heartbeat_override=lambda: self.heartbeat_override,
        )
        self.port = int(self.server.server_address[1])
        self.url = f"http://127.0.0.1:{self.port}"
        try:
            self._sync_metrics()
            config_path = self.root / "noded-standalone.json"
            token_path = self.root / "node-control-token"
            trusted_keys_path = self.root / "trusted-keys.json"
            write_standalone_config(
                self._agent_config(),
                node_url=self.url,
                metrics_override_file=self._metrics_file,
                config_path=config_path,
                token_path=token_path,
                trusted_keys_path=trusted_keys_path,
            )
            log_path = self.root / "noded.log"
            for attempt in range(5):
                self._noded_port = _free_port()
                log_offset = log_path.stat().st_size if log_path.exists() else 0
                log_handle = log_path.open("ab")
                try:
                    proc = subprocess.Popen(
                        [
                            str(noded_binary()),
                            "--listen", f"127.0.0.1:{self._noded_port}",
                            "--standalone-config", str(config_path),
                            "--node-control-token-file", str(token_path),
                        ],
                        stdout=log_handle,
                        stderr=log_handle,
                    )
                finally:
                    log_handle.close()
                self._noded_proc = proc
                self.process = (proc.pid, _process_ticks(proc.pid))

                deadline = time.monotonic() + 30.0
                ready = False
                bind_conflict = False
                while True:
                    if proc.poll() is not None:
                        log = log_path.read_text(encoding="utf-8", errors="replace")
                        recent = log[log_offset:]
                        self._noded_proc = None
                        self.process = None
                        if attempt < 4 and ("Address already in use" in recent or "AddrInUse" in recent):
                            bind_conflict = True
                            break
                        raise AssertionError(f"ucloud-noded {self.node_id} exited ({proc.returncode}):\n{log[-4000:]}")
                    try:
                        resp = _request(f"http://127.0.0.1:{self._noded_port}", "GET", "/healthz",
                                        self.fleet.tokens.node_control, timeout=1.0)
                        if resp.status == 200:
                            ready = True
                            break
                    except OSError:
                        pass
                    if time.monotonic() > deadline:
                        self._reap_process(signal.SIGKILL)
                        log = log_path.read_text(encoding="utf-8", errors="replace")
                        raise AssertionError(f"ucloud-noded {self.node_id} did not become ready:\n{log[-4000:]}")
                    time.sleep(0.01)
                if ready:
                    break
                if not bind_conflict:
                    break

            self._thread = _serve(self.server)
            self._start_metrics_sync()
            self.post_heartbeat()
        except BaseException:
            self._stop_proxy()
            self._reap_process(signal.SIGKILL)
            raise

    def _reap_process(self, sig: int) -> None:
        proc, self._noded_proc = self._noded_proc, None
        self.process = None
        if proc is None:
            return
        if proc.poll() is None:
            with suppress(ProcessLookupError):
                proc.send_signal(sig)
            try:
                proc.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                with suppress(ProcessLookupError):
                    proc.kill()
                proc.wait(timeout=5.0)

    def _stop_proxy(self) -> None:
        self._stop_metrics_sync()
        server, self.server = self.server, None
        if server is None:
            return
        if self._thread is not None:
            server.shutdown()
            self._thread.join(timeout=5)
            self._thread = None
        for connection in list(self._connections):
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self._connections.clear()
        server.server_close()

    def stop(self) -> None:
        """Stop ``ucloud-noded`` cleanly; sentries and mounts survive, as on a VM."""
        self._stop_proxy()
        self._reap_process(signal.SIGTERM)

    def crash(self) -> None:
        """SIGKILL ``ucloud-noded`` mid-operation; runtime invocations keep running."""
        if self._noded_proc is None:
            raise RuntimeError("node daemon is not running")
        self._reap_process(signal.SIGKILL)
        self._stop_proxy()

    def restart(self) -> None:
        self.stop()
        self.start()

    def reboot(self) -> None:
        """Power-cycle the VM: guest processes die and the boot ID changes."""
        if self.running:
            self.crash()
        else:
            self.stop()
        self.kill_hung()
        self.reap_containers()
        self.set_boot_id(uuid.uuid4())
        self.start()

    def set_boot_id(self, boot_id: uuid.UUID) -> None:
        self.boot_id = boot_id
        (self.proc_root / "sys/kernel/random/boot_id").write_text(f"{boot_id}\n", encoding="ascii")

    def close(self) -> None:
        try:
            self.kill_hung()
            if self.storage_host is not None:
                self.storage_host.release_holds()
            self.stop()
        finally:
            self.reap_containers()
            if self._environment_service is not None:
                self._environment_service.close()
                self._environment_service = None
            if self._socket_dir is not None:
                shutil.rmtree(self._socket_dir, ignore_errors=True)

    def reap_containers(self) -> None:
        """Kill every exec group and fake sentry this node ever started.

        Sentries come from the fake's spawn ledger, not from container state:
        ``delete`` drops the state of a sentry the Warden failed to reap.
        """
        if not self.runtime_root.is_dir():
            return
        for path in self.runtime_root.glob("*_sandbox:*.state"):
            try:
                fake = json.loads(path.read_text(encoding="utf-8")).get("fake", {})
            except (OSError, ValueError):
                continue
            kill_exec_groups(fake.get("execs", ()))
        for pid in self.live_sentries():
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def mounts(self) -> dict[str, str]:
        """Fake mount table: target -> ``overlay`` (a sandbox's writable
        overlay), ``overlay-ro`` (a composed image) or ``bind`` (a
        one-component image)."""
        table = {}
        for entry in (self.root / "mounts").glob("*.json"):
            record = json.loads(entry.read_text(encoding="utf-8"))
            table[record["merged"]] = record["kind"]
        return table

    def live_sentries(self) -> list[int]:
        """PIDs of fake sentries started on this node that still run."""
        try:
            lines = (self.runtime_root / "fake-sentries").read_text(encoding="ascii").splitlines()
        except FileNotFoundError:
            return []
        live = []
        for line in lines:
            fields = line.split()
            if len(fields) == 2 and all(field.isdigit() for field in fields):
                pid, ticks = int(fields[0]), int(fields[1])
                if _process_ticks(pid) == ticks:
                    live.append(pid)
        return live

    # -- observation and fault injection --------------------------------------

    def post_heartbeat(self) -> dict:
        """Send this node's heartbeat now; return the gateway's answer."""
        assert self.running and self.url is not None
        self._sync_metrics()
        result = wait_until(self._relay_heartbeat, timeout=30,
                            message=f"the gateway kept no heartbeat relayed from {self.node_id}")
        if result.status != 200:
            raise AssertionError(f"heartbeat rejected ({result.status}): {result.payload}")
        return result.payload

    def _relay_heartbeat(self):
        """Relay one fresh sample directly from noded; None if superseded."""
        sample = fetch_node_agent_heartbeat(f"http://127.0.0.1:{self._noded_port}",
                                            bearer_token=self.fleet.tokens.node_control)
        result = post_heartbeat_with_headers(
            self.fleet.gateway_url + "/v1/nodes/heartbeat", sample,
            {"Authorization": f"Bearer {self.fleet.tokens.heartbeat}"},
        )
        if result.status != 200:
            return result
        kept = result.payload["node"]["reported_at"]
        sent = sample.reported_at or sample.updated_at
        return result if kept is not None and datetime.fromisoformat(kept) == sent else None

    def registration(self, sandbox_id: str):
        return read_registration(self.state_root, sandbox_id)

    def disk_claims_mb(self) -> dict[tuple[str, int], int]:
        return read_disk_claims_mb(self.state_root)

    def request(self, method: str, path: str, *, payload: object | None = None,
                headers: dict[str, str] | None = None) -> Response:
        """Call this node's control API directly, as the gateway or autoscaler does."""
        assert self.url is not None
        return _request(self.url, method, path, self.fleet.tokens.node_control,
                        payload=payload, headers=headers)

    def drain(self, token: str, *, draining: bool = True) -> Response:
        """Set node drain as the autoscaler does."""
        return self.request("POST", "/v1/drain", payload={"draining": draining, "token": token})

    def arm_fault(self, command: str, action: str, *, sandbox_id: str | None = None,
                  generation: int = 1) -> None:
        """Arm a one-shot fault (``faults.py``) on a fake runsc or mount command.

        With ``sandbox_id`` it fires only for that incarnation's container,
        or for a mount command, its rootfs overlay (not an image's mount).
        """
        match = ""
        if sandbox_id is not None:
            match = (f"{sandbox_id}.sandbox-{generation}" if command in ("mount", "umount", "mountpoint")
                     else self.container_id(sandbox_id, generation))
        faults.arm(self.faults, command, action, match)

    def wait_hung(self, command: str, *, timeout: float = 15.0) -> int:
        """Wait until a hang fault blocks ``command``; return the blocked PID."""
        marker = self.faults / f"{command}.hung"
        deadline = time.monotonic() + timeout
        while not marker.exists():
            if time.monotonic() > deadline:
                raise AssertionError(f"{command} did not reach its armed hang on {self.node_id}")
            time.sleep(0.005)
        return int(marker.read_text(encoding="ascii").split()[0])

    def release(self, command: str) -> None:
        """Let a blocked invocation continue as if it had only been slow."""
        (self.faults / f"{command}.hung").unlink()

    def kill_hung(self) -> None:
        """SIGKILL every blocked invocation: it died without finishing."""
        for marker in self.faults.glob("*.hung"):
            try:
                pid, ticks = (int(item) for item in marker.read_text(encoding="ascii").split())
            except (OSError, ValueError):
                continue
            if _process_ticks(pid) == ticks:
                with suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
                while _process_ticks(pid) == ticks:
                    time.sleep(0.005)
            marker.unlink(missing_ok=True)

    def container_id(self, sandbox_id: str, generation: int | None = None) -> str:
        """The incarnation's deterministic runsc ID (``OverlayRootfsManager``).

        Without ``generation`` the registered one is used, else 1, so a deleted
        sandbox's first incarnation stays inspectable.
        """
        if generation is None:
            registration = self.registration(sandbox_id)
            generation = registration.sandbox_generation if registration is not None else 1
        return hashlib.sha256(f"{sandbox_id}:{generation}".encode("utf-8")).hexdigest()

    def runsc_state(self, sandbox_id: str, generation: int | None = None) -> dict | None:
        cid = self.container_id(sandbox_id, generation)
        try:
            return json.loads(
                (self.runtime_root / f"{cid}_sandbox:{cid}.state").read_text(encoding="utf-8")
            )
        except FileNotFoundError:
            return None

    def sentry_pid(self, sandbox_id: str) -> int:
        state = self.runsc_state(sandbox_id)
        if state is None:
            raise AssertionError(f"{sandbox_id} has no runtime on {self.node_id}")
        return int(state["fake"]["sentryPid"])

    def kill_sentry(self, sandbox_id: str) -> int:
        """Crash the sandbox runtime out of band (OOM kill, sentry panic)."""
        pid = self.sentry_pid(sandbox_id)
        os.kill(pid, signal.SIGKILL)
        deadline = time.monotonic() + 5
        while _process_ticks(pid) is not None:
            if time.monotonic() > deadline:
                raise AssertionError(f"sentry {pid} did not exit")
            time.sleep(0.005)
        return pid


class LocalFleet:
    """Gateway plus ``nodes`` workers in one temporary directory.

    Use as a context manager. Routing is PostgreSQL: without
    ``UCLOUD_TEST_POSTGRES_DSN`` the fleet skips its test.
    ``node_processes=True`` runs each node agent in its own process, so
    ``FleetNode.crash`` can SIGKILL it; request observation, settable host
    samples and the exec-prefix knob then raise. ``admission_wait_seconds``
    bounds the gateway's and each node's admission waits (production: 30 s),
    and ``max_concurrent_sandbox_creates`` caps the gateway's in-flight creates.
    ``gateways`` servers share the routing and heartbeat state, as one host's
    gateway processes do (nodes heartbeat to the first); ``gateway_options``
    pass further ``build_server`` arguments (a managed registry, an
    environment registry).
    ``rust_admission`` runs each node's admission in a real noded
    (``NodedAdmission``; in-process nodes only). ``environments`` selects
    signed environment images (the default) over the legacy local image
    store; sandboxes then name images by ``fleet.image`` or
    ``fleet.catalog.ref(name)``, refs on the fleet's registry.
    """

    def __init__(self, *, nodes: int = 1, heartbeat_ttl_seconds: int = 120,
                 node_processes: bool = False, admission_wait_seconds: float = 30.0,
                 max_concurrent_sandbox_creates: int | None = None, gateways: int = 1,
                 gateway_options: dict | None = None,
                 rust_admission: bool = False, environments: bool = True,
                 rafs_capable: bool = False, commit_registry: bool = True,
                 dedicated_nodes: dict[int, dict] | None = None) -> None:
        if nodes < 1:
            raise ValueError("a fleet needs at least one node")
        self.rust_admission = True
        self.environments = True
        self.rafs_capable = rafs_capable
        self.commit_registry = commit_registry
        self.dedicated_nodes = dict(dedicated_nodes or {})
        self.registry: FakeOciRegistry | None = None
        self.publisher: EnvironmentPublisher | None = None
        if not POSTGRES_DSN:
            raise unittest.SkipTest(POSTGRES_SKIP_REASON)
        self.node_count = nodes
        self.heartbeat_ttl_seconds = heartbeat_ttl_seconds
        self.node_processes = node_processes
        self.admission_wait_seconds = admission_wait_seconds
        self.gateway_options = (
            {} if max_concurrent_sandbox_creates is None
            else {"max_concurrent_sandbox_creates": max_concurrent_sandbox_creates}
        )
        self.gateway_options.update(process_count=gateways, **(gateway_options or {}))
        self.gateway_count = gateways
        self.gateways: list = []
        self.tokens = FleetTokens.generate()
        self.deployment_id = "harness-" + secrets.token_hex(4)
        self.init_binary = root_owned_init_binary()
        self.nodes: list[FleetNode] = []
        self.gateway = None
        self.gateway_url = ""
        self._temporary: tempfile.TemporaryDirectory | None = None
        self._routing_schema = ""

    def __enter__(self) -> "LocalFleet":
        try:
            self.start()
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, *_exc) -> None:
        self.close()

    def start(self) -> None:
        self._temporary = tempfile.TemporaryDirectory(prefix="ucloud-local-fleet-", dir=_scratch_root())
        self.root = Path(self._temporary.name).resolve()
        if self.environments:
            self.registry = FakeOciRegistry()
            self.publisher = EnvironmentPublisher(self.registry, self.root / "publisher")
        self.catalog = ImageCatalog(self.root / "catalog", self.publisher)
        # The ref of the image every scenario starts from.
        self.image = self.catalog.ref(DEFAULT_IMAGE)
        self.catalog.add(DEFAULT_IMAGE, {
            "etc/hostname": "harness\n",
            "etc/motd": "local fleet base image\n",
            "opt/greeting": "hello from the image\n",
        })
        gateway_root = self.root / "gateway"
        gateway_root.mkdir(mode=0o700)
        routing_file = self.routing_file = gateway_root / "routes.sqlite"
        self._routing_schema = create_routing_file(routing_file)
        for _index in range(self.gateway_count):
            server = build_server(
                "127.0.0.1",
                0,
                gateway_root / "control-state.sqlite",
                gateway_bearer_token=self.tokens.gateway,
                sandbox_api_token=self.tokens.sandbox_api,
                heartbeat_bearer_token=self.tokens.heartbeat,
                node_control_bearer_token=self.tokens.node_control,
                deployment_id=self.deployment_id,
                routing_file=routing_file,
                image_file=gateway_root / "images.json",
                metrics_file=gateway_root / "metrics.sqlite",
                heartbeat_ttl_seconds=self.heartbeat_ttl_seconds,
                **self.gateway_options,
            )
            server.RequestHandlerClass.admission_wait_seconds = self.admission_wait_seconds
            self.gateways.append((server, _serve(server)))
        self.gateway = self.gateways[0][0]
        host, port = self.gateway.server_address
        self.gateway_url = f"http://{host}:{port}"
        for index in range(self.node_count):
            node = FleetNode(self, index)
            self.nodes.append(node)
            node.provision()
            node.start()
        self.heartbeat()

    def close(self) -> None:
        errors: list[BaseException] = []
        for server, thread in self.gateways:
            try:
                server.shutdown()
                thread.join(timeout=5)
                server.server_close()
            except BaseException as exc:
                errors.append(exc)
        for node in self.nodes:
            try:
                node.close()
            except BaseException as exc:
                errors.append(exc)
        # After the nodes: a gateway handler may be waiting on one.
        for index, (server, _thread) in enumerate(self.gateways):
            try:
                _wait_for_handlers(server, f"gateway-{index}")
            except BaseException as exc:
                errors.append(exc)
        self.gateways, self.gateway = [], None
        if self._routing_schema:
            try:
                drop_routing_schema(self.routing_file, self._routing_schema)
            except BaseException as exc:
                errors.append(exc)
            self._routing_schema = ""
        if self.registry is not None:
            try:
                self.registry.close()
            except BaseException as exc:
                errors.append(exc)
            self.registry = None
        if self._temporary is not None:
            self._temporary.cleanup()
            self._temporary = None
        if errors:
            raise errors[0]

    # -- public API ------------------------------------------------------------

    def heartbeat(self) -> None:
        """Make every running node agent send a heartbeat now."""
        for node in self.nodes:
            if node.running:
                node.post_heartbeat()

    def continuity_cycle(self, node: FleetNode, *, interrupted_at=None, state: str = "RUNNING"):
        """Run the autoscaler's per-cycle guest-continuity step for ``node``.

        A part of the S9 gap: the provider is a fake RUNNING (or ``state``)
        job, last interrupted at ``interrupted_at``, and the probe is real.
        Returns the resulting job, heartbeat and the routes it retired.
        """
        from sandboxes import cli
        from sandboxes.deployment import DEPLOYMENT_LABEL, NODE_LABEL
        from sandboxes.models import InstancePhase, ProviderInstance, ScalePolicy

        handler = self.gateway.RequestHandlerClass
        store, routes = handler.services.fleet.store, handler.routing_store
        job = ProviderInstance(
            id=node.job_id, name=node.node_id, application_name="", application_version="",
            product_id="", product_category="", state=state, labels={
                DEPLOYMENT_LABEL: self.deployment_id, NODE_LABEL: "true"},
            phase=InstancePhase.RUNNING if state == "RUNNING" else InstancePhase.UNAVAILABLE,
            interrupted_at=interrupted_at,
        )
        owned = tuple(r for r in routes.sandbox_routes_readonly() if r.job_id == node.job_id)
        retired: list = []
        jobs, heartbeats = cli._quarantine_unverified_guests(
            [job], store.load_heartbeats(), control_state=store,
            policy=ScalePolicy(heartbeat_ttl_seconds=self.heartbeat_ttl_seconds),
            deployment_id=self.deployment_id, route_reservations={node.job_id: owned},
            execution_authorized=True, bearer_token=self.tokens.node_control,
            routing_store=routes, retired_routes=retired,
        )
        return jobs[0], heartbeats[node.job_id], retired

    def expire_heartbeat(self, node: FleetNode) -> None:
        """Age ``node``'s last heartbeat receipt past the TTL, as silence would.

        Only the gateway-controlled receipt time moves; the next relayed
        heartbeat is fresh again.
        """
        store = self.gateway.RequestHandlerClass.services.fleet.store
        current = store.get_heartbeat(node.job_id)
        if current is None:
            raise AssertionError(f"{node.node_id} has no heartbeat")
        aged = current.freshness_at - timedelta(seconds=self.heartbeat_ttl_seconds + 1)
        store.upsert_heartbeat(replace(current, received_at=aged, updated_at=aged))

    @contextmanager
    def routing_calls(self) -> Iterator[list[str]]:
        """Record the name of every routing-store method the gateway calls."""
        store = self.gateway.RequestHandlerClass.routing_store
        calls: list[str] = []
        names = [name for name, _ in inspect.getmembers(type(store), inspect.isfunction)
                 if not name.startswith("_")]
        for name in names:
            def record(*args, _name=name, _method=getattr(store, name), **kwargs):
                calls.append(_name)
                return _method(*args, **kwargs)
            setattr(store, name, record)
        try:
            yield calls
        finally:
            for name in names:
                delattr(store, name)

    def request(
        self,
        method: str,
        path: str,
        *,
        payload: object | None = None,
        body: bytes | None = None,
        token: str = "gateway",
        timeout: float = 30.0,
        gateway: int = 0,
    ) -> Response:
        credential = {"gateway": self.tokens.gateway, "sandbox": self.tokens.sandbox_api}[token]
        host, port = self.gateways[gateway][0].server_address
        return _request(f"http://{host}:{port}", method, path, credential,
                        payload=payload, body=body, timeout=timeout)

    def create(self, sandbox_id: str, *, image: str | None = None, **spec) -> dict:
        payload = {
            "id": sandbox_id, "image": image or self.image, "cpus": 1, "memory_mb": 256,
            "disk_mb": 1024, "network": "none", **spec,
        }
        response = self.request("POST", "/v1/sandboxes", payload=payload, token="sandbox")
        if response.status not in {200, 201}:
            raise AssertionError(f"create failed ({response.status}): {response.body!r}")
        return response.json()["sandbox"]

    def start_exec(self, sandbox_id: str, command: list[str], *, stdin: bool = False,
                   env: dict[str, str] | None = None, working_dir: str | None = None,
                   initial_wait_seconds: float | None = 0.05) -> Response:
        query = "" if initial_wait_seconds is None else f"?initial_wait_seconds={initial_wait_seconds}"
        return self.request(
            "POST",
            f"/v1/sandboxes/{quote(sandbox_id)}/exec{query}",
            payload={"command": command, "env": env or {}, "working_dir": working_dir,
                     "stdin": stdin, "tty": False},
            token="sandbox",
        )

    def events(self, session_id: str, *, after: int, wait_seconds: float = 1.0) -> Response:
        return self.request(
            "GET", f"/v1/exec/{quote(session_id)}/events?after={after}&wait_seconds={wait_seconds}",
            token="sandbox",
        )

    def exec_stdin(self, session_id: str, data: str, *, eof: bool = False) -> Response:
        return self.request(
            "POST", f"/v1/exec/{quote(session_id)}/stdin",
            payload={"data": data, "eof": eof}, token="sandbox",
        )

    def exec_signal(self, session_id: str, signal_number: int) -> Response:
        return self.request(
            "POST", f"/v1/exec/{quote(session_id)}/signal",
            payload={"signal": signal_number}, token="sandbox",
        )

    def exec(self, sandbox_id: str, command: list[str], *, timeout: float = 15.0, **options) -> ExecResult:
        started = self.start_exec(sandbox_id, command, **options)
        if started.status != 201:
            raise AssertionError(f"exec start failed ({started.status}): {started.body!r}")
        payload = started.json()
        return self.wait_exec(payload["session"]["id"], payload.get("events", ()), timeout=timeout)

    def _poll_events(self, session_id: str, initial, done, *, timeout: float, waiting_for: str) -> list[dict]:
        """Poll the gateway's event route until ``done(events)``."""
        events = list(initial)
        deadline = time.monotonic() + timeout
        while not done(events):
            if time.monotonic() > deadline:
                raise AssertionError(f"exec {session_id} did not {waiting_for}: {events}")
            after = events[-1]["sequence"] if events else 0
            polled = self.events(session_id, after=after)
            if polled.status != 200:
                raise AssertionError(f"exec events failed ({polled.status}): {polled.body!r}")
            events.extend(polled.json()["events"])
        return events

    def wait_output(self, session_id: str, stdout: str, initial=(), *, timeout: float = 15.0) -> list[dict]:
        """Wait until the running session's stdout starts with ``stdout``."""
        def printed(events: list[dict]) -> str:
            return "".join(e["data"] for e in events if e["stream"] == "stdout")

        events = self._poll_events(
            session_id, initial,
            lambda events: printed(events).startswith(stdout)
            or any(event["stream"] == "exit" for event in events),
            timeout=timeout, waiting_for=f"print {stdout!r}",
        )
        if not printed(events).startswith(stdout):
            raise AssertionError(f"exec {session_id} exited before printing {stdout!r}: {events}")
        return events

    def wait_exec(self, session_id: str, initial=(), *, timeout: float = 15.0) -> ExecResult:
        """Poll the gateway's event route until the session's exit event."""
        events = self._poll_events(
            session_id, initial,
            lambda events: any(event["stream"] == "exit" for event in events),
            timeout=timeout, waiting_for="exit",
        )
        exit_code = next(event["exit_code"] for event in events if event["stream"] == "exit")
        return ExecResult(
            session_id=session_id,
            exit_code=exit_code,
            stdout="".join(e["data"] for e in events if e["stream"] == "stdout"),
            stderr="".join(e["data"] for e in events if e["stream"] == "stderr"),
            events=tuple(events),
        )

    def write_file(self, sandbox_id: str, path: str, data: bytes) -> Response:
        return self.request(
            "PUT", f"/v1/sandboxes/{quote(sandbox_id)}/files?path={quote(path)}",
            body=data, token="sandbox",
        )

    def read_file(self, sandbox_id: str, path: str) -> Response:
        return self.request(
            "GET", f"/v1/sandboxes/{quote(sandbox_id)}/files?path={quote(path)}", token="sandbox",
        )

    def park(self, sandbox_id: str) -> Response:
        return self.request(
            "POST", f"/v1/sandboxes/{quote(sandbox_id)}/park",
            payload={"operation_id": f"park-{uuid.uuid4().hex}"},
        )

    def wake(self, sandbox_id: str, *, generation: int) -> Response:
        return self.request(
            "POST", f"/v1/sandboxes/{quote(sandbox_id)}/wake",
            payload={"operation_id": f"wake-{uuid.uuid4().hex}", "generation": generation},
        )

    def status(self, sandbox_id: str) -> Response:
        return self.request("GET", f"/v1/sandboxes?view=status&id={quote(sandbox_id)}")

    def delete(self, sandbox_id: str) -> Response:
        return self.request("DELETE", f"/v1/sandboxes/{quote(sandbox_id)}", token="sandbox")

    def route(self, sandbox_id: str):
        return routing.open_routing_store(self.routing_file).get_sandbox(sandbox_id)

    def node_for(self, sandbox_id: str) -> FleetNode:
        route = self.route(sandbox_id)
        if route is None:
            raise AssertionError(f"{sandbox_id} has no route")
        return next(node for node in self.nodes if node.job_id == route.job_id)
