"""Fixtures that must not depend on the developer's environment or test order."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import errno
import hashlib
from io import BytesIO
from functools import lru_cache
from itertools import count
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import threading
from threading import Lock, current_thread
import time
from typing import Any, Awaitable, Callable, TypeVar
import unittest
from uuid import uuid4

REPO_ROOT = Path(__file__).resolve().parents[1]
# The scripts under test insert this checkout themselves. Inserting it here as
# well makes SDK availability independent of which module was imported first.
_SDK_CHECKOUT = REPO_ROOT / "ucloud-sandboxes-sdk" / "src"
if _SDK_CHECKOUT.is_dir() and str(_SDK_CHECKOUT) not in sys.path:
    sys.path.insert(0, str(_SDK_CHECKOUT))

POSTGRES_DSN = os.environ.get("UCLOUD_TEST_POSTGRES_DSN", "")
POSTGRES_SKIP_REASON = "requires PostgreSQL (UCLOUD_TEST_POSTGRES_DSN)"
# For a test that opens routing inside subTest, which would swallow the fixture's skip.
requires_postgres = unittest.skipUnless(POSTGRES_DSN, POSTGRES_SKIP_REASON)

# A node's state roots are created under systemd's default UMask=0022.
NODE_DIRECTORY_MODE = 0o755
_VERSION = re.compile(r"(\d+)\.(\d+)\.(\d+)")


def build_archive(*entries: tuple[str, bytes], pax_value: str = "") -> bytes:
    payload = BytesIO()
    with tarfile.open(fileobj=payload, mode="w:gz") as archive:
        for name, content in entries:
            member = tarfile.TarInfo(name)
            member.size = len(content)
            if pax_value:
                member.pax_headers = {"comment": pax_value}
            archive.addfile(member, BytesIO(content))
    return payload.getvalue()


def uploaded_build_context(*entries: tuple[str, bytes]):
    """Replay the same archive bytes and identity across build submissions."""
    from sandboxes.build_context_store import BuildContextBlobStore
    from sandboxes.images import materialize_uploaded_build_context

    archive = build_archive(*entries)
    digest = "sha256:" + hashlib.sha256(archive).hexdigest()

    def materialize():
        with tempfile.TemporaryDirectory() as root:
            store = BuildContextBlobStore(Path(root), max_blob_bytes=len(archive))
            store.put_with_status(digest, BytesIO(archive), content_length=len(archive))
            return materialize_uploaded_build_context(digest, store)

    return f"archive:{digest}", materialize


def make_dirs(path: Path | str, *, mode: int = NODE_DIRECTORY_MODE) -> Path:
    """Create path and every missing parent with exactly mode.

    Product stores reject group- or world-writable directories. Path.mkdir
    applies the process umask (0002 on many developer machines) and
    os.makedirs applies mode only to the leaf, so fixtures use this instead.
    Like Path.mkdir(parents=True), an existing leaf is an error.
    """
    path = Path(path)
    missing = []
    current = path
    while not os.path.lexists(current):
        missing.append(current)
        current = current.parent
    if not missing:
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), str(path))
    for directory in reversed(missing):
        directory.mkdir(mode=mode)
        os.chmod(directory, mode)
    return path


def _parse_version(text: str) -> tuple[int, int, int]:
    match = _VERSION.match(text)
    if match is None:
        raise ValueError(f"unparseable SDK version {text!r}")
    return tuple(int(part) for part in match.groups())


@lru_cache(maxsize=None)
def sdk_version() -> tuple[int, int, int] | None:
    try:
        import ucloud_sandboxes_sdk
    except ImportError:
        return None
    return _parse_version(ucloud_sandboxes_sdk.__version__)


def sdk_skip_reason(minimum: str | None = None) -> str | None:
    """Why SDK tests cannot run here, or None when they can."""
    version = sdk_version()
    if version is None:
        return (
            "requires ucloud_sandboxes_sdk (an ucloud-sandboxes-sdk/src checkout "
            "or PYTHONPATH)"
        )
    if minimum is not None and version < _parse_version(minimum):
        found = ".".join(map(str, version))
        return f"requires ucloud_sandboxes_sdk >= {minimum}; found {found}"
    return None


def requires_sdk(minimum: str | None = None):
    reason = sdk_skip_reason(minimum)
    return unittest.skipIf(reason is not None, reason or "")


def skip_module(module: str, reason: str):
    """A load_tests hook that reports a whole module as one skipped test.

    Raising SkipTest at import works under discovery but is an error under
    ``python -m unittest tests.test_x``; load_tests works under both.
    """

    def load_tests(loader, tests, pattern):
        del tests, pattern

        @unittest.skip(reason)
        class ModuleSkipped(unittest.TestCase):
            def test_module(self):
                pass

        ModuleSkipped.__module__ = module
        ModuleSkipped.__qualname__ = "ModuleSkipped"
        return loader.suiteClass([ModuleSkipped("test_module")])

    return load_tests


_T = TypeVar("_T")


def wait_until(condition: Callable[[], _T], timeout: float = 10.0, message: str = "") -> _T:
    """Return condition()'s first truthy value, polling until timeout seconds pass.

    Wait for the end state a test asserts on, not for an intermediate signal:
    background work may still be writing after an event fires. A passing test
    returns as soon as the state holds; only a broken one waits the full timeout.
    """
    deadline = time.monotonic() + timeout
    delay = 0.001
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() >= deadline:
            raise AssertionError(message or f"condition not met within {timeout} s")
        time.sleep(delay)
        delay = min(delay * 2, 0.05)


def post_heartbeat(url: str, heartbeat: Any) -> Any:
    """POST one heartbeat with no extra headers; the answer, as the node sees it."""
    from sandboxes.agent import post_heartbeat_with_headers

    return post_heartbeat_with_headers(url, heartbeat, {})


async def wait_until_async(
    condition: Callable[[], Awaitable[_T]], timeout: float = 10.0, message: str = ""
) -> _T:
    """wait_until for asyncio tests: condition is awaited, and the event loop
    keeps running the background work under test between polls."""
    deadline = time.monotonic() + timeout
    delay = 0.001
    while True:
        value = await condition()
        if value:
            return value
        if time.monotonic() >= deadline:
            raise AssertionError(message or f"condition not met within {timeout} s")
        await asyncio.sleep(delay)
        delay = min(delay * 2, 0.05)


def build_init_binary(directory: Path) -> Path:
    """Build runtime/managed_process (ucloud-sandbox-init) into directory."""
    go = shutil.which("go")
    if go is None:
        raise unittest.SkipTest("Go toolchain is unavailable")
    binary = directory / "ucloud-sandbox-init"
    build_env = {key: value for key, value in os.environ.items() if key not in {"GOARCH", "GOFLAGS", "GOOS"}}
    build_env.update({"CGO_ENABLED": "0", "GOCACHE": str(directory / "go-build-cache"), "GOTOOLCHAIN": "local"})
    build = subprocess.run(
        [go, "build", "-trimpath", "-o", str(binary), "."],
        cwd=REPO_ROOT / "runtime/managed_process", env=build_env, capture_output=True, timeout=300, check=False,
    )
    if build.returncode != 0:
        raise AssertionError(build.stderr.decode(errors="replace"))
    return binary


# -- PostgreSQL routing ---------------------------------------------------------
#
# Routing runs only on PostgreSQL. Each routes file gets its own schema, created
# by the production init (init_routing_authority) and dropped at cleanup.

_ROUTING_INIT_LOCK = threading.Lock()
_DSN_DIRECTORY: tempfile.TemporaryDirectory | None = None
# Routes files initialised here whose schema is not yet dropped.
_ROUTING_FILES: set[Path] = set()


def _dsn_file() -> Path:
    """One 0600 DSN file per test process, outside every test's own directory."""
    global _DSN_DIRECTORY
    if _DSN_DIRECTORY is None:
        _DSN_DIRECTORY = tempfile.TemporaryDirectory(prefix="routing-dsn-")
        path = Path(_DSN_DIRECTORY.name) / "routing.dsn"
        path.write_text(POSTGRES_DSN, encoding="utf-8")
        path.chmod(0o600)
    return Path(_DSN_DIRECTORY.name) / "routing.dsn"


def create_routing_file(path: Path) -> str:
    """Initialise ``path`` as a routing descriptor for a fresh schema; return it."""
    if not POSTGRES_DSN:
        raise unittest.SkipTest(POSTGRES_SKIP_REASON)
    from sandboxes.shared_control.routing_repository import init_routing_authority

    schema = "ucloud_routing_test_" + uuid4().hex
    init_routing_authority(path, dsn_file=_dsn_file(), schema=schema)
    return schema


def drop_postgres_schema(schema: str) -> None:
    import psycopg
    from psycopg import sql

    with psycopg.connect(POSTGRES_DSN, autocommit=True) as connection:
        # A leaked transaction must fail the cleanup, not hang it.
        connection.execute("SET lock_timeout = '10s'")
        connection.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema))
        )


def drop_routing_schema(path: Path, schema: str) -> None:
    """Close this process's store for ``path`` and drop its schema."""
    from sandboxes.routing import close_routing_store

    close_routing_store(path)
    drop_postgres_schema(schema)
    with _ROUTING_INIT_LOCK:
        _ROUTING_FILES.discard(Path(path).resolve())


def postgres_routing_file(test: Any, path: Path) -> Path:
    """The routes file ``path`` as a descriptor for its own PostgreSQL schema.

    Skips without UCLOUD_TEST_POSTGRES_DSN. The first call for a file
    initialises it; later calls return it unchanged. ``test`` is a TestCase
    (or a TestCase class, from setUpClass), which drops the schema at cleanup.
    A file removed before that cleanup (its directory deleted) is an error:
    initialising it again would leave this process's open store on the old
    schema.
    """
    path = Path(path).resolve()
    with _ROUTING_INIT_LOCK:
        if path.exists():
            return path
        if path in _ROUTING_FILES:
            raise AssertionError(
                f"routes file {path} was removed while its schema is in use; "
                "read it before its directory is deleted"
            )
        schema = create_routing_file(path)
        _ROUTING_FILES.add(path)
    cleanup = test.addClassCleanup if isinstance(test, type) else test.addCleanup
    cleanup(drop_routing_schema, path, schema)
    return path


def routing_store_for(test: Any, path: Path):
    """The routing store for routes file ``path``, initialised on first use.

    Within a process this is the same store every later call (and a gateway
    built on ``path``) gets; use reopen_routing_store to read as after a restart.
    """
    from sandboxes.routing import open_routing_store

    return open_routing_store(postgres_routing_file(test, path))


def reopen_routing_store(path: Path):
    """Close this process's store for ``path`` and open a new one, as a restart does.

    Whatever still holds the old store (a gateway, a committer) must not be
    used afterwards.
    """
    from sandboxes.routing import close_routing_store, open_routing_store

    close_routing_store(path)
    return open_routing_store(path)


def postgres_gpu_job_store(test: Any, deployment_id: str = "dep-test"):
    """Open an isolated PostgreSQL-backed GPU job store dropped at test cleanup."""
    if not POSTGRES_DSN:
        raise unittest.SkipTest(POSTGRES_SKIP_REASON)
    from sandboxes.gpu_jobs import PostgresGpuJobStore

    schema = "ucloud_gpujob_test_" + uuid4().hex
    store = PostgresGpuJobStore(POSTGRES_DSN, deployment_id=deployment_id, schema=schema)
    cleanup = test.addClassCleanup if isinstance(test, type) else test.addCleanup
    cleanup(drop_postgres_schema, schema)
    cleanup(store.close)
    return store


class FakeKernel:
    """The kernel under a DirectNetworkManager (``install``).

    Namespaces are files naming an id, as bind mounts name one nsfs inode.

    A namespace lives while a name refers to it; dropping its last name
    destroys it with its veth pair. ``links`` maps each host interface to
    the namespace holding its ``eth0`` peer.
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self.links: dict[str, int] = {}
        self.configured: set[str] = set()
        self.commands: list[tuple[str, tuple[str, ...]]] = []
        self._ids = count(1)
        self._guard = Lock()

    def install(self, manager: Any) -> Any:
        manager.runner = self.run
        manager.ip_batch_runner = self.batch
        manager._command_ok = self.command_ok
        manager._run_best_effort = self.best_effort
        manager._attach_namespace = self.attach
        manager._detach_namespace = self.detach
        manager._interface_present = self.links.__contains__
        manager._ensure_host_rules = lambda: None
        return manager

    def namespace(self, name: str) -> int | None:
        try:
            return int((self.root / name).read_text())
        except FileNotFoundError:
            return None

    def names(self) -> set[str]:
        return {path.name for path in self.root.iterdir()} if self.root.exists() else set()

    def _record(self, command) -> None:
        self.commands.append((current_thread().name, tuple(command)))

    def _drop_name(self, path: Path) -> None:
        identity = int(path.read_text())
        path.unlink()
        if identity not in {self.namespace(name) for name in self.names()}:
            for link in [link for link, peer in self.links.items() if peer == identity]:
                del self.links[link]
                self.configured.discard(link)

    def run(self, command) -> None:
        from sandboxes.relay_network import DirectNetworkError

        self._record(command)
        if command[:3] == ("ip", "netns", "add"):
            name = command[3]
            with self._guard:
                self.root.mkdir(parents=True, exist_ok=True)
                with (self.root / name).open("x") as handle:
                    handle.write(str(next(self._ids)))
        elif command[:3] == ("ip", "link", "add"):
            host, namespace = command[3], command[-1]
            with self._guard:
                if host in self.links:
                    raise DirectNetworkError(f"{host} exists")
                identity = self.namespace(namespace)
                if identity is None:
                    raise DirectNetworkError(f"no namespace {namespace}")
                self.links[host] = identity
        else:
            raise AssertionError(f"unexpected command {command}")

    def batch(self, argv, commands: str) -> None:
        from sandboxes.relay_network import DirectNetworkError

        self._record(argv)
        with self._guard:
            if argv[:2] == ("ip", "-n"):
                identity = self.namespace(argv[2])
                if identity is None or identity not in self.links.values():
                    raise DirectNetworkError("guest eth0 is absent")
            else:
                host = commands.split()[3]
                if host not in self.links:
                    raise DirectNetworkError("host veth is absent")
                self.configured.add(host)

    def command_ok(self, command) -> bool:
        self._record(command)
        with self._guard:
            if command[:3] == ("ip", "link", "show"):
                return command[-1] in self.links
            if command[:2] == ("ip", "-n"):
                identity = self.namespace(command[2])
                return identity is not None and identity in self.links.values()
        raise AssertionError(f"unexpected check {command}")

    def best_effort(self, command) -> None:
        self._record(command)
        with self._guard:
            if command[:3] == ("ip", "link", "delete"):
                self.links.pop(command[3], None)
                self.configured.discard(command[3])
            elif command[:3] == ("ip", "netns", "delete"):
                path = self.root / command[3]
                if path.exists():
                    self._drop_name(path)
            else:
                raise AssertionError(f"unexpected cleanup {command}")

    def attach(self, source: Path, target: Path) -> None:
        with self._guard:
            os.link(source, target)  # One inode, as two binds name one nsfs inode.

    def detach(self, path: Path) -> None:
        with self._guard:
            if path.exists():
                self._drop_name(path)


@asynccontextmanager
async def uvicorn_test_server(app: Any, *, keepalive_timeout: int = 5):
    """Serve an ASGI app on an ephemeral loopback port on the current event loop."""
    import uvicorn
    from sandboxes.model_relay import relay_uvicorn_config

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    sock.setblocking(False)
    port = sock.getsockname()[1]
    config = relay_uvicorn_config(
        app, host="127.0.0.1", port=port, keepalive_timeout=keepalive_timeout
    )
    config.load()
    server = uvicorn.Server(config)
    server.lifespan = config.lifespan_class(config)
    await server.startup(sockets=[sock])
    try:
        yield f"http://127.0.0.1:{port}", port
    finally:
        if server.started:
            await server.shutdown(sockets=[sock])
        sock.close()
