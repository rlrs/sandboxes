from __future__ import annotations

import codecs
import gzip
import json
import logging
import os
import selectors
import signal
import sqlite3
import subprocess
import tarfile
import tempfile
import time
from collections import OrderedDict
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field, replace
from io import IncrementalNewlineDecoder
from pathlib import Path
from threading import BoundedSemaphore, Event, RLock, Thread
from typing import Any, Callable, Generic, Iterator, TypeVar
from uuid import uuid4

from .build_context_store import BuildContextBlobStore, uploaded_build_context_reference
from .build_deadline import (
    BUILD_CANCELLED_ERROR,
    DEFAULT_BUILD_EXECUTION_TIMEOUT_SECONDS,
    BuildCancellation,
    build_cancellation,
    build_cancellation_wakeup,
    build_execution_deadline,
    remaining_build_execution_seconds,
    publication_metrics,
)
from .image_models import (
    BUILD_TERMINAL_STATES,
    DEFAULT_MAX_ACTIVE_IMAGE_BUILDS,
    IMAGE_ID_RE,
    ImageBuildCapacityError,
    ImageBuildConflictError,
    ImageBuildRecord,
    ImageBuildSpec,
    ImageRecord,
    _normalize_dockerfile_path,
    image_build_fingerprint,
    image_id_from_tag,
)
from .managed_registry import (
    manifest_digest_from_image_ref,
    normalize_manifest_digest,
)
from .models import utc_now
from .sandbox import CommandExecutor, CommandResult, SubprocessExecutor
from .telemetry import Telemetry

_LOG = logging.getLogger(__name__)

BUILD_LOG_TAIL_CHARS = 64 * 1024
COMMAND_OUTPUT_TAIL_CHARS = 64 * 1024
COMMAND_OUTPUT_READ_CHARS = 16 * 1024
COMMAND_OUTPUT_TRUNCATION_MARKER = "[output truncated; showing retained tail]\n"
BUILD_PROCESS_TERMINATE_GRACE_SECONDS = 1.0
BUILD_PROCESS_KILL_WAIT_SECONDS = 5.0
BUILD_EXIT_WAIT_SLICE_SECONDS = 0.5
# How long a cancel request waits for a running build to stop before it
# answers 202 (still stopping); below the gateway's proxy timeout.
BUILD_CANCEL_WAIT_SECONDS = 5.0
DEFAULT_TERMINAL_BUILD_HISTORY = 256
BUILD_LOG_FLUSH_CHARS = 16 * 1024
BUILD_LOG_FLUSH_INTERVAL_SECONDS = 0.25
MAX_BUILD_CONTEXT_EXTRACTED_BYTES = 2 * 1024**3
MAX_BUILD_CONTEXT_MEMBER_BYTES = 512 * 1024**2
MAX_BUILD_CONTEXT_MEMBERS = 100_000
MAX_BUILD_CONTEXT_DECOMPRESSED_ARCHIVE_BYTES = 2 * 1024**3

_IMAGE_STATE_ERROR = "image state database is invalid or unavailable"
_IMAGE_STATE_APPLICATION_ID = 0x55435349

__all__ = [
    "BUILD_TERMINAL_STATES",
    "DEFAULT_MAX_ACTIVE_IMAGE_BUILDS",
    "IMAGE_ID_RE",
    "DockerImageRuntime",
    "ImageBuildCapacityError",
    "ImageBuildConflictError",
    "ImageBuildRecord",
    "ImageBuildSpec",
    "ImageBuildStore",
    "ImageManager",
    "ImageRecord",
    "ImageStore",
    "MaterializedBuildContext",
    "image_build_fingerprint",
    "image_id_from_tag",
    "materialize_uploaded_build_context",
    "uploaded_build_context_reference",
]


def _stop_owned_build_process(process: subprocess.Popen[bytes]) -> None:
    """Stop this CLI and its inherited group, including stdout-holding children.

    The group is created by _run_streaming. A BuildKit daemon is a separate
    service and is never signalled here; disconnecting this build's CLI cancels
    its client-side solve. Cleanup has a bounded TERM grace before KILL/reap.
    """
    if os.name == "posix":
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    elif process.poll() is None:
        process.terminate()
    try:
        process.wait(timeout=BUILD_PROCESS_TERMINATE_GRACE_SECONDS)
    except subprocess.TimeoutExpired:
        pass
    finally:
        # The leader may already have exited while a descendant still owns the
        # output pipe. Do not use the leader's poll result to skip group cleanup.
        if os.name == "posix":
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        elif process.poll() is None:
            process.kill()
        process.wait(timeout=BUILD_PROCESS_KILL_WAIT_SECONDS)


class DockerImageRuntime:
    def __init__(
        self,
        *,
        executor: CommandExecutor | None = None,
        docker_binary: str = "docker",
        dry_run: bool = False,
        buildx_direct_push: bool = False,
        buildx_cache_ref: str | None = None,
        buildx_builder: str = "",
        buildx_cache_registry_url: str | None = None,
    ) -> None:
        normalized_cache_ref = (buildx_cache_ref or "").strip()
        if normalized_cache_ref and not buildx_direct_push:
            raise ValueError(
                "buildx_cache_ref requires buildx_direct_push to be enabled."
            )
        self.executor = executor or SubprocessExecutor()
        self.docker_binary = docker_binary
        self.dry_run = dry_run
        self.buildx_direct_push = buildx_direct_push
        self.buildx_cache_ref = normalized_cache_ref
        self.buildx_builder = buildx_builder.strip()
        if self.buildx_builder and not buildx_direct_push:
            raise ValueError("buildx_builder requires buildx_direct_push to be enabled.")

    def build(
        self,
        spec: ImageBuildSpec,
        *,
        push: bool = False,
        oci_output: Path | None = None,
        on_output: Callable[[str, str], None] | None = None,
    ) -> CommandResult:
        return self._run(
            self.build_command(spec, push=push, oci_output=oci_output),
            on_output=on_output,
        )

    def pull(self, image: str) -> CommandResult:
        if not image.strip():
            raise ValueError("image is required.")
        return self._run((self.docker_binary, "pull", image))

    def push(
        self,
        image: str,
        *,
        on_output: Callable[[str, str], None] | None = None,
    ) -> CommandResult:
        if not image.strip():
            raise ValueError("image is required.")
        return self._run(self.push_command(image), on_output=on_output)

    def tag(self, source: str, target: str) -> CommandResult:
        if not source.strip() or not target.strip():
            raise ValueError("source and target image are required.")
        return self._run((self.docker_binary, "tag", source, target))

    def build_command(
        self,
        spec: ImageBuildSpec,
        *,
        push: bool = False,
        oci_output: Path | None = None,
        cache_imports: tuple[str, ...] = (),
        cache_export: str = "",
    ) -> tuple[str, ...]:
        spec.validate()
        dockerfile = _dockerfile_path(spec.context_path, spec.dockerfile)
        use_buildx = oci_output is not None or (push and self.buildx_direct_push)
        direct_push = oci_output is None and push and self.buildx_direct_push
        argv = [self.docker_binary]
        argv.extend(("buildx", "build") if use_buildx else ("build",))
        if use_buildx and self.buildx_builder:
            argv.extend(["--builder", self.buildx_builder])
            # Managed environment attachment currently uses a single image
            # manifest, not a provenance index emitted by docker-container.
            argv.append("--provenance=false")
        argv.extend(
            [
                "-f",
                dockerfile,
                "-t",
                spec.tag,
                "--label",
                "ucloud-sandboxes.image=true",
                "--label",
                f"ucloud-sandboxes.image-id={spec.id}",
            ]
        )
        for key in sorted(spec.build_args):
            argv.extend(["--build-arg", f"{key}={spec.build_args[key]}"])
        for key in sorted(spec.labels):
            argv.extend(["--label", f"{key}={spec.labels[key]}"])
        for key in sorted(spec.base_contexts):
            argv.extend(["--build-context", f"{key}={spec.base_contexts[key]}"])
        if oci_output is not None:
            argv.extend(["--output", f"type=oci,dest={oci_output}"])
        elif direct_push:
            argv.append("--push")
            for cache in cache_imports:
                argv.extend(["--cache-from", f"type=registry,ref={cache}"])
            if cache_export:
                argv.extend(["--cache-to", f"type=registry,ref={cache_export},mode=min,oci-mediatypes=true,image-manifest=true,ignore-error=true"])
        argv.append(spec.context_path)
        return tuple(argv)

    def push_command(self, image: str) -> tuple[str, ...]:
        if not image.strip():
            raise ValueError("image is required.")
        return (self.docker_binary, "push", image)

    def _run(
        self,
        argv: tuple[str, ...],
        *,
        on_output: Callable[[str, str], None] | None = None,
    ) -> CommandResult:
        remaining = remaining_build_execution_seconds()
        if self.dry_run:
            return CommandResult(argv=argv, exit_code=0)
        if isinstance(self.executor, SubprocessExecutor) and (
            on_output is not None or remaining is not None
        ):
            return self._run_streaming(
                argv, on_output=on_output or (lambda _stream, _chunk: None)
            )
        result = self.executor.run(argv)
        remaining_build_execution_seconds()
        if on_output is not None:
            if result.stdout:
                on_output("stdout", result.stdout)
            if result.stderr:
                on_output("stderr", result.stderr)
        if result.exit_code != 0:
            raise RuntimeError(
                f"command failed with exit code {result.exit_code}: {' '.join(argv)}\n"
                f"{result.stderr}"
            )
        return result

    def _run_streaming(
        self,
        argv: tuple[str, ...],
        *,
        on_output: Callable[[str, str], None],
    ) -> CommandResult:
        remaining_build_execution_seconds()
        # A cancellation wakes the output wait; the budget check after it
        # raises and the owned group is stopped below, as on a timeout.
        wake_read, wake_write = os.pipe()
        try:
            os.set_blocking(wake_write, False)
            process = subprocess.Popen(
                list(argv),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                # A build owns this group, including CLI/plugin descendants, never
                # the shared BuildKit daemon. Binary nonblocking reads avoid a
                # buffered read waiting forever for its requested character count.
                start_new_session=(os.name == "posix"),
                bufsize=0,
            )
        except BaseException:
            os.close(wake_read)
            os.close(wake_write)
            raise
        # Continue delivering every chunk to the live callback, but retain only
        # a bounded diagnostic tail in CommandResult. Docker build output can
        # otherwise consume all node memory during a long or noisy build.
        output_tail = ""
        output_truncated = False
        assert process.stdout is not None
        decoder = IncrementalNewlineDecoder(
            codecs.getincrementaldecoder("utf-8")(errors="replace"), translate=True
        )

        def deliver(chunk: str) -> None:
            nonlocal output_tail, output_truncated
            if not chunk:
                return
            if len(output_tail) + len(chunk) > COMMAND_OUTPUT_TAIL_CHARS:
                output_truncated = True
            output_tail = _tail_text(output_tail + chunk, limit=COMMAND_OUTPUT_TAIL_CHARS)
            on_output("combined", chunk)

        def wake() -> None:
            try:
                os.write(wake_write, b"x")
            except OSError:
                pass

        try:
            with selectors.DefaultSelector() as selector, build_cancellation_wakeup(wake):
                os.set_blocking(process.stdout.fileno(), False)
                selector.register(process.stdout, selectors.EVENT_READ)
                selector.register(wake_read, selectors.EVENT_READ)
                while True:
                    ready = selector.select(remaining_build_execution_seconds())
                    remaining_build_execution_seconds()
                    if not any(key.fileobj is process.stdout for key, _ in ready):
                        continue
                    try:
                        chunk = os.read(process.stdout.fileno(), COMMAND_OUTPUT_READ_CHARS)
                    except BlockingIOError:
                        continue
                    if not chunk:
                        deliver(decoder.decode(b"", final=True))
                        break
                    deliver(decoder.decode(chunk))
            while True:
                # Output ended; the exit has no descriptor to wake on, so the
                # wait is sliced to notice a cancellation or the deadline.
                try:
                    exit_code = process.wait(
                        timeout=remaining_build_execution_seconds(BUILD_EXIT_WAIT_SLICE_SECONDS)
                    )
                    break
                except subprocess.TimeoutExpired:
                    remaining_build_execution_seconds()
            remaining_build_execution_seconds()
        except BaseException:
            _stop_owned_build_process(process)
            raise
        finally:
            process.stdout.close()
            os.close(wake_read)
            os.close(wake_write)
        output = (
            COMMAND_OUTPUT_TRUNCATION_MARKER
            + output_tail[
                -(COMMAND_OUTPUT_TAIL_CHARS - len(COMMAND_OUTPUT_TRUNCATION_MARKER)) :
            ]
            if output_truncated
            else output_tail
        )
        result = CommandResult(argv=argv, exit_code=exit_code, stdout=output)
        if result.exit_code != 0:
            raise RuntimeError(
                f"command failed with exit code {result.exit_code}: {' '.join(argv)}\n"
                f"{output}"
            )
        return result


_ImageStateRecordT = TypeVar("_ImageStateRecordT", ImageRecord, ImageBuildRecord)


class _ImageStateStore(Generic[_ImageStateRecordT]):
    _TABLES = ("image_state_v1_images", "image_state_v1_builds")
    _COLUMNS = "record_id:TEXT:1:1 record_json:TEXT:1:0"
    _table: str
    _id_field: str
    _decode: Callable[[dict[str, Any]], _ImageStateRecordT | None]

    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            application_id = int(conn.execute("PRAGMA application_id").fetchone()[0])
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
                )
            }
            if not tables and application_id == 0 and version == 0:
                for table in self._TABLES:
                    conn.execute(
                        f"CREATE TABLE {table} "
                        "(record_id TEXT PRIMARY KEY, record_json TEXT NOT NULL) STRICT"
                    )
                conn.execute(f"PRAGMA application_id = {_IMAGE_STATE_APPLICATION_ID}")
                conn.execute("PRAGMA user_version = 1")
                tables = set(self._TABLES)
                application_id, version = _IMAGE_STATE_APPLICATION_ID, 1
            if (application_id, version, tables) != (
                _IMAGE_STATE_APPLICATION_ID,
                1,
                set(self._TABLES),
            ):
                raise sqlite3.DatabaseError("unsupported image state schema")
            for table in self._TABLES:
                columns = " ".join(
                    f"{row[1]}:{row[2]}:{row[3]}:{row[5]}"
                    for row in conn.execute(f"PRAGMA table_info({table})")
                )
                strict = conn.execute(
                    "SELECT strict FROM pragma_table_list WHERE name = ?", (table,)
                ).fetchone()
                if columns != self._COLUMNS or strict != (1,):
                    raise sqlite3.DatabaseError(f"invalid image state table: {table}")
            conn.commit()
            journal = conn.execute("PRAGMA journal_mode = DELETE").fetchone()
            if str(journal[0]).lower() != "delete":
                raise sqlite3.DatabaseError("image state requires DELETE journal mode")
        except sqlite3.Error as exc:
            raise ValueError(_IMAGE_STATE_ERROR) from exc
        finally:
            conn.close()
        os.chmod(path, 0o600)

    def _connect(self) -> sqlite3.Connection:
        try:
            return sqlite3.connect(self.path, timeout=60, isolation_level=None)
        except sqlite3.Error as exc:
            raise ValueError(_IMAGE_STATE_ERROR) from exc

    @contextmanager
    def _transaction(self, *, write: bool, timeout_seconds: float | None = None) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            if timeout_seconds is not None:
                conn.execute(f"PRAGMA busy_timeout = {max(1, int(timeout_seconds * 1000))}")
            conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield conn
            conn.commit()
        except BaseException as exc:
            if conn.in_transaction:
                conn.rollback()
            if isinstance(exc, sqlite3.Error):
                raise ValueError(_IMAGE_STATE_ERROR) from exc
            raise
        finally:
            conn.close()

    def _decode_row(self, record_id: str, payload: str) -> _ImageStateRecordT:
        raw = json.loads(payload)
        record = self._decode(raw) if isinstance(raw, dict) else None
        if record is None or getattr(record, self._id_field) != record_id:
            raise ValueError("image state contains an invalid record")
        return record

    def _load(self, conn: sqlite3.Connection, where: str = "1", params: tuple = ()) -> dict[str, _ImageStateRecordT]:
        rows = conn.execute(
            f"SELECT record_id, record_json FROM {self._table} WHERE {where} ORDER BY record_id", params,
        )
        return {key: self._decode_row(key, payload) for key, payload in rows}

    def load(self) -> dict[str, _ImageStateRecordT]:
        with self._transaction(write=False) as conn:
            return self._load(conn)

    def _put(self, conn: sqlite3.Connection, record: _ImageStateRecordT) -> None:
        conn.execute(
            f"INSERT OR REPLACE INTO {self._table} VALUES (?, ?)",
            (
                getattr(record, self._id_field),
                json.dumps(record.to_dict(), separators=(",", ":"), sort_keys=True),
            ),
        )

    def _get_exact(self, conn: sqlite3.Connection, record_id: str) -> _ImageStateRecordT | None:
        row = conn.execute(
            f"SELECT record_json FROM {self._table} WHERE record_id = ?",
            (record_id,),
        ).fetchone()
        return None if row is None else self._decode_row(record_id, row[0])

    def get_exact(self, record_id: str) -> _ImageStateRecordT | None:
        with self._transaction(write=False) as conn:
            return self._get_exact(conn, record_id)


class ImageStore(_ImageStateStore[ImageRecord]):
    _table = "image_state_v1_images"
    _id_field = "id"
    _decode = staticmethod(ImageRecord.from_dict)

    def upsert(self, record: ImageRecord) -> None:
        with self._transaction(write=True) as conn:
            self._put(conn, record)

    def get(self, image_id: str) -> ImageRecord | None:
        return self.get_exact(image_id)


def _build_owns_admission(record: ImageBuildRecord) -> bool:
    return (not record.terminal
            or record.admission_phase in {"preparing_solving", "finishing"})


class ImageBuildStore(_ImageStateStore[ImageBuildRecord]):
    _table = "image_state_v1_builds"
    _id_field = "build_id"
    _decode = staticmethod(ImageBuildRecord.from_dict)
    _PHASE_SQL = "json_extract(record_json, '$.admission_phase')"
    _STATUS_SQL = "json_extract(record_json, '$.status')"
    _PHASE_TYPE_SQL = "json_type(record_json, '$.admission_phase')"
    _OWNED_SQL = (f"COALESCE({_STATUS_SQL}, '') NOT IN ('succeeded', 'failed') "
                  f"OR COALESCE({_PHASE_SQL}, '') NOT IN ('', 'released') "
                  f"OR COALESCE({_PHASE_TYPE_SQL}, 'text') != 'text'")

    def __init__(
        self,
        path: Path,
        *,
        max_terminal_builds: int = DEFAULT_TERMINAL_BUILD_HISTORY,
    ) -> None:
        super().__init__(path)
        self.max_terminal_builds = max(0, max_terminal_builds)
        # A small index of live ownership avoids decoding retained log tails
        # for every heartbeat and every bounded wait for a finishing permit.
        # Existing table/version and legacy readers remain compatible.
        with self._transaction(write=True) as conn:
            conn.execute(f"CREATE INDEX IF NOT EXISTS image_build_owned_phases "
                         f"ON {self._table} ({self._STATUS_SQL}, {self._PHASE_SQL}, {self._PHASE_TYPE_SQL}) "
                         f"WHERE {self._OWNED_SQL}")

    def reserve_build(
        self,
        record: ImageBuildRecord,
        *,
        max_active_builds: int | None,
        max_preparing_builds: int | None = None,
    ) -> tuple[ImageBuildRecord, bool]:
        with self._transaction(write=True) as conn:
            owned = self._load(conn, self._OWNED_SQL).values()
            matches = [r for r in owned if r.image_id == record.image_id or r.tag == record.tag]
            if matches:
                for existing in sorted(matches, key=lambda r: (r.created_at, r.build_id), reverse=True):
                    if existing.request_fingerprint and existing.request_fingerprint == record.request_fingerprint:
                        return existing, False
                raise ImageBuildConflictError(
                    "an active build already owns this image id or tag with a different build specification"
                )
            if max_active_builds is not None and len(owned) >= max_active_builds:
                raise ImageBuildCapacityError(f"image build capacity reached ({max_active_builds})")
            if max_preparing_builds is not None and sum(
                existing.admission_phase != "finishing" for existing in owned
            ) >= max_preparing_builds:
                raise ImageBuildCapacityError(
                    f"image build preparation/execution capacity reached ({max_preparing_builds})"
                )
            self._put(conn, record)
            return record, True

    def admission_snapshot(self) -> dict[str, int]:
        with self._transaction(write=False) as conn:
            return self._admission_snapshot(conn)

    def _admission_snapshot(self, conn: sqlite3.Connection) -> dict[str, int]:
        active = finishing = 0
        for status, phase, phase_type, count in conn.execute(
            f"SELECT {self._STATUS_SQL}, {self._PHASE_SQL}, {self._PHASE_TYPE_SQL}, COUNT(*) "
            f"FROM {self._table} WHERE {self._OWNED_SQL} "
            f"GROUP BY {self._STATUS_SQL}, {self._PHASE_SQL}, {self._PHASE_TYPE_SQL}"
        ):
            if phase_type is None:
                phase = ""  # Legacy records omit this additive field.
            if (type(status) is not str or not status
                    or phase_type not in {None, "text"}
                    or phase not in {"", "preparing_solving", "finishing", "released"}):
                raise ValueError("image state contains invalid admission metadata")
            active += count
            finishing += count if phase == "finishing" else 0
        return {"active_builds": active, "finishing_builds": finishing,
                "preparing_solving_builds": active - finishing}

    def try_enter_finishing(self, build_id: str, *, max_finishing_builds: int) -> bool:
        with self._transaction(write=True, timeout_seconds=remaining_build_execution_seconds(60)) as conn:
            remaining_build_execution_seconds()
            record = self._get_exact(conn, build_id)
            if record is None or record.admission_phase not in {"preparing_solving", "finishing"}:
                raise RuntimeError("image build lost its admission ownership")
            if record.admission_phase == "finishing":
                return True
            if self._admission_snapshot(conn)["finishing_builds"] >= max_finishing_builds:
                return False
            self._put(conn, replace(record, admission_phase="finishing"))
            return True

    def reconcile_interrupted(self) -> tuple[ImageBuildRecord, ...]:
        with self._transaction(write=True) as conn:
            now = utc_now().isoformat()
            interrupted: list[ImageBuildRecord] = []
            for record in self._load(conn).values():
                if _pid_is_running(record.owner_pid):
                    continue
                if record.terminal:
                    if record.admission_phase in {"preparing_solving", "finishing"}:
                        self._put(conn, replace(record, admission_phase="released"))
                    continue
                error = "image build interrupted by node-agent restart"
                if record.error:
                    error = f"{record.error}; {error}"
                updated = replace(
                    record,
                    admission_phase="released" if record.admission_phase else "",
                    status="failed",
                    error=error,
                    updated_at=now,
                    finished_at=now,
                )
                self._put(conn, updated)
                interrupted.append(updated)
            self._compact(conn)
            return tuple(interrupted)

    def get(self, build_id_or_image_id: str) -> ImageBuildRecord | None:
        with self._transaction(write=False) as conn:
            if exact := self._get_exact(conn, build_id_or_image_id):
                return exact
            matches = self._load(conn, "json_extract(record_json, '$.image_id') = ?", (build_id_or_image_id,))
            return max(matches.values(), key=lambda r: (r.created_at, r.build_id), default=None)

    def upsert(self, record: ImageBuildRecord) -> None:
        with self._transaction(write=True) as conn:
            self._put(conn, record)
            # Only a released result can grow history. Log flushes and phase
            # changes must not read or decode every retained log tail.
            if not _build_owns_admission(record):
                self._compact(conn)

    def _compact(self, conn: sqlite3.Connection) -> None:
        terminal = sorted(
            (record for record in self._load(conn).values()
             if record.terminal and not _build_owns_admission(record)),
            key=lambda record: (
                record.finished_at or record.updated_at or record.created_at,
                record.build_id,
            ),
            reverse=True,
        )
        conn.executemany(
            f"DELETE FROM {self._table} WHERE record_id = ?",
            ((record.build_id,) for record in terminal[self.max_terminal_builds :]),
        )


@dataclass
class _Build:
    """One local reservation, from context preparation through cleanup.

    Only the owning process writes its record. SQLite arbitrates admission
    across processes and retains the record after the local work is gone.
    """

    record: ImageBuildRecord
    spec: ImageBuildSpec
    direct_push: bool
    direct_rafs: bool
    trace_context: dict[str, str]
    admitted_at: float
    resources: ExitStack
    cancellation: BuildCancellation = field(default_factory=BuildCancellation)
    done: Event = field(default_factory=Event)
    pending_log: str = ""
    last_flush: float = field(default_factory=time.monotonic)
    queued_at: float = 0
    started: float = 0
    phases: dict[str, int] = field(default_factory=dict)
    environment: dict[str, float] = field(default_factory=dict)

    @contextmanager
    def phase(self, name: str):
        start = time.monotonic()
        try:
            yield
        finally:
            self.phases[name] = _elapsed_ms(start)

    def timings(self) -> dict[str, Any]:
        if not self.started:
            return self.record.timings
        total = _elapsed_ms(self.started)
        preparation = int((self.queued_at - self.admitted_at) * 1000)
        wait = int((self.started - self.queued_at) * 1000)
        return {
            "total_ms": total, "phases": dict(self.phases),
            "preparation_ms": preparation, "queue_wait_ms": wait,
            "end_to_end_ms": preparation + wait + total,
            **({"environment": dict(self.environment)} if self.environment else {}),
        }


class ImageManager:
    def __init__(
        self,
        store: ImageStore,
        runtime: DockerImageRuntime,
        *,
        build_store: ImageBuildStore | None = None,
        max_active_builds: int = DEFAULT_MAX_ACTIVE_IMAGE_BUILDS,
        max_finishing_builds: int = 0,
        queue_builds: bool = False,
        max_queued_builds: int | None = None,
        max_concurrent_pulls: int = 8,
        build_execution_timeout_seconds: float = DEFAULT_BUILD_EXECUTION_TIMEOUT_SECONDS,
        telemetry: Telemetry | None = None,
        environment_publisher: Callable[[ImageBuildSpec], str] | None = None,
    ) -> None:
        self.environment_publisher = environment_publisher
        self.store = store
        self.runtime = runtime
        self.build_store = build_store or ImageBuildStore(store.path)
        self.max_active_builds = max(1, max_active_builds)
        if type(max_finishing_builds) is not int or max_finishing_builds < 0:
            raise ValueError("max_finishing_builds must be a nonnegative integer")
        if max_finishing_builds and max_queued_builds not in {None, 0}:
            raise ValueError("phase-aware admission does not permit a local build queue")
        self.max_finishing_builds = max_finishing_builds
        # Validate before admitting any work. This is a server policy, separate
        # from the wait_for_build timeout and from queued/admission time.
        with build_execution_deadline(build_execution_timeout_seconds):
            pass
        self.build_execution_timeout_seconds = float(build_execution_timeout_seconds)
        self.queue_builds = queue_builds
        # A bounded queue leaves a burst's excess pending at the gateway, where
        # the autoscaler can add builders for it, instead of queuing it all
        # behind one builder's slots.
        self.max_queued_builds = (
            0 if max_finishing_builds else
            self.max_active_builds if max_queued_builds is None else max(0, max_queued_builds)
        )
        self._queued_builds: OrderedDict[str, _Build] = OrderedDict()
        self._workers = 0
        self.max_concurrent_pulls = max(1, max_concurrent_pulls)
        self.telemetry = telemetry or Telemetry.disabled("image-manager")
        self._build_lock = RLock()
        self._builds: dict[str, _Build] = {}
        self._pending_terminal_builds: dict[str, ImageBuildRecord] = {}
        self._active_image_operations = 0
        self._active_pulls = 0
        self._waiting_pulls = 0
        self._pull_slots = BoundedSemaphore(self.max_concurrent_pulls)
        self.build_store.reconcile_interrupted()

    def list(self) -> list[ImageRecord]:
        return list(self.store.load().values())

    def get_image(self, image_id: str) -> ImageRecord | None:
        return self.store.get(image_id)

    def list_builds(self) -> list[ImageBuildRecord]:
        with self._build_lock:
            self._retry_terminal_builds_locked()
            return list(self.build_store.load().values())

    def active_build_count(self) -> int:
        return self.build_admission_snapshot()["active_builds"]

    def build_admission_snapshot(self) -> dict[str, int]:
        """Absolute dispatch ceiling; owned cleanup remains active until done."""
        with self._build_lock:
            self._retry_terminal_builds_locked()
            snapshot = self.build_store.admission_snapshot()
            snapshot["active_builds"] += self._active_image_operations
            active = snapshot["active_builds"]
            available = max(0, min(
                self.max_active_builds - snapshot["preparing_solving_builds"],
                self.max_active_builds + self.max_finishing_builds - active,
            ))
            return {**snapshot, "available_build_slots": available,
                    "admission_capacity": active + available}

    @contextmanager
    def image_operation(self):
        """Fence node drain across pull plus direct-rootfs materialization."""

        with self._build_lock:
            self._active_image_operations += 1
        try:
            yield
        finally:
            with self._build_lock:
                self._active_image_operations -= 1

    @contextmanager
    def pull_slot(self):
        """Bound distinct cold pulls without reducing warm-create concurrency."""

        queued_at = time.monotonic()
        with self._build_lock:
            self._waiting_pulls += 1
        self._pull_slots.acquire()
        admitted_at = time.monotonic()
        with self._build_lock:
            self._waiting_pulls -= 1
            self._active_pulls += 1
        try:
            yield {"queue_wait_ms": int(max(0.0, admitted_at - queued_at) * 1000)}
        finally:
            with self._build_lock:
                self._active_pulls -= 1
            self._pull_slots.release()

    def pull_operation_snapshot(self) -> dict[str, int]:
        with self._build_lock:
            return {
                "active_operations": self._active_pulls,
                "waiting_operations": self._waiting_pulls,
                "max_concurrent_operations": self.max_concurrent_pulls,
            }

    def get_build(self, build_id_or_image_id: str) -> ImageBuildRecord | None:
        with self._build_lock:
            self._retry_terminal_builds_locked()
            record = self.build_store.get(build_id_or_image_id)
            job = self._builds.get(record.build_id) if record else None
            if job and job.pending_log:
                return self._update(job)
            return record

    def start_build(
        self,
        spec: ImageBuildSpec,
        *,
        context_identity: str,
        materialize_context: Callable[[], MaterializedBuildContext],
        push: bool = False,
        direct_rafs: bool = False,
        cleanup: Callable[[], None] | None = None,
    ) -> tuple[ImageBuildRecord, bool]:
        admitted_at = time.monotonic()
        with ExitStack() as resources:
            if cleanup is not None:
                resources.callback(cleanup)
            spec = replace(spec, dockerfile=_normalize_dockerfile_path(spec.dockerfile))
            fingerprint = image_build_fingerprint(spec, context_identity=context_identity, push=push)
            if direct_rafs and (
                not push or not self.runtime.buildx_direct_push
                or getattr(self.environment_publisher, "publish_oci_tar", None) is None
            ):
                raise ValueError("direct_rafs build requires push, buildx, and a chunk-store RAFS publisher")
            direct_push = push and self.runtime.buildx_direct_push and not direct_rafs
            separate_push = push and not direct_push and not direct_rafs
            now = utc_now().isoformat()
            record = ImageBuildRecord(
                build_id=str(uuid4()), image_id=spec.id, tag=spec.tag, status="running",
                created_at=now, updated_at=now, started_at=now, context_path=spec.context_path,
                dockerfile=spec.dockerfile, push=push, owner_pid=os.getpid(),
                command=self.runtime.build_command(spec, push=direct_push),
                push_command=self.runtime.push_command(spec.tag) if separate_push else (),
                timings={"total_ms": None, "phases": {}}, request_fingerprint=fingerprint,
                admission_phase="preparing_solving" if self.max_finishing_builds else "",
            )
            trace_context = self.telemetry.current_trace_headers()
            with self._build_lock:
                self._retry_terminal_builds_locked()
                extra = self.max_finishing_builds or (self.max_queued_builds if self.queue_builds else 0)
                existing, started = self.build_store.reserve_build(
                    record, max_active_builds=self.max_active_builds + extra,
                    max_preparing_builds=self.max_active_builds if self.max_finishing_builds else None,
                )
                if not started:
                    return existing, False
                job = _Build(record, spec, direct_push, direct_rafs, trace_context, admitted_at, resources.pop_all())
                self._builds[record.build_id] = job

        try:
            context = materialize_context()
            job.resources.callback(context.cleanup)
            if context.context_identity != context_identity:
                raise ImageBuildConflictError("image build context changed before its immutable snapshot")
            _validate_materialized_dockerfile(context.path, spec.dockerfile)
            job.spec = replace(spec, context_path=str(context.path))
            command = self.runtime.build_command(job.spec, push=direct_push)
            job.queued_at = time.monotonic()
            with self._build_lock:
                record = self._update(job, context_path=job.spec.context_path,
                                      command=command, queued_at=utc_now().isoformat())
                if not job.cancellation.cancelled:
                    if self.queue_builds and not self.max_finishing_builds and self._workers >= self.max_active_builds:
                        self._queued_builds[record.build_id] = job
                    else:
                        Thread(target=self._worker, args=(job,), daemon=True).start()
                        self._workers += 1
                    return record, True
        except Exception as exc:
            self._finish(job, error=f"image build failed before worker start: {exc}")
            raise
        # A concurrent cancellation waited for materialization to surrender the context.
        return self._finish(job, error=BUILD_CANCELLED_ERROR), True

    def _worker(self, job: _Build) -> None:
        """Reuse the slot for the oldest waiting context until the local queue empties."""
        while True:
            try:
                self._run_build(job)
            except Exception as exc:
                # Even an error opening the trace must not strand a reservation.
                if not job.done.is_set():
                    self._finish(job, error=str(exc))
                _LOG.exception("image build %s worker failed", job.record.build_id)
            with self._build_lock:
                if not self._queued_builds:
                    self._workers -= 1
                    return
                _, job = self._queued_builds.popitem(last=False)

    def _finish(self, job: _Build, *, error: str = "") -> ImageBuildRecord:
        """Release ownership only after cleanup, including jobs that never ran."""
        try:
            with job.phase("cleanup_ms"):
                job.resources.close()
        except Exception as exc:
            if error:
                error = f"{error}; build context cleanup failed: {exc}"
            else:
                _LOG.exception("image build %s cleanup failed", job.record.build_id)
        with self._build_lock:
            try:
                changes = {}
                if not job.record.terminal:
                    changes = {"status": "failed", "finished_at": utc_now().isoformat(),
                               "error": error or "image build ended without a terminal result"}
                phase = "released" if self.max_finishing_builds else ""
                return self._update(job, admission_phase=phase, **changes)
            finally:
                del self._builds[job.record.build_id]
                job.done.set()

    def _enter_finishing(self, job: _Build) -> None:
        # Keep the solve permit while waiting. The remaining demand stays at
        # the gateway where another builder can take it.
        while True:
            remaining_build_execution_seconds()
            with self._build_lock:
                if self.build_store.try_enter_finishing(
                    job.record.build_id, max_finishing_builds=self.max_finishing_builds,
                ):
                    job.record = replace(job.record, admission_phase="finishing")
                    return
            time.sleep(remaining_build_execution_seconds(0.05))

    def cancel_build(
        self, build_id: str, *, wait_seconds: float = BUILD_CANCEL_WAIT_SECONDS,
    ) -> tuple[str, ImageBuildRecord | None]:
        """Dequeue immediately or wake a running build at its next budget check."""
        with self._build_lock:
            self._retry_terminal_builds_locked()
            record = self.build_store.get_exact(build_id)
            if record is None:
                return "not_found", None
            if record.terminal:
                return "finished", record
            job = self._builds.get(build_id)
            if job is None:
                return "unowned", record
            job.cancellation.cancel()
            queued = self._queued_builds.pop(build_id, None)
        if queued:
            return "cancelled", self._finish(job, error=BUILD_CANCELLED_ERROR)
        record = self.wait_for_build(build_id, timeout_seconds=wait_seconds) or record
        if not record.terminal:
            return "stopping", record
        if record.status == "failed" and record.error.startswith(BUILD_CANCELLED_ERROR):
            return "cancelled", record
        return "finished", record

    def wait_for_build(
        self, build_id_or_image_id: str, *, timeout_seconds: float | None = None,
    ) -> ImageBuildRecord | None:
        with self._build_lock:
            self._retry_terminal_builds_locked()
            record = self.build_store.get(build_id_or_image_id)
            job = self._builds.get(record.build_id) if record else None
        if job is None:
            return record
        job.done.wait(timeout_seconds)
        return self.get_build(job.record.build_id)

    def pull(
        self, image: str, image_id: str | None = None, environment_root: str | None = None
    ) -> tuple[ImageRecord, CommandResult]:
        result = self.runtime.pull(image, environment_root) if environment_root else self.runtime.pull(image)
        now = utc_now()
        record = ImageRecord(
            id=image_id or image_id_from_tag(image),
            tag=image,
            source="registry",
            state="planned" if self.runtime.dry_run else "available",
            created_at=now,
            updated_at=now,
            pushed=True,
            manifest_digest=manifest_digest_from_image_ref(image),
        )
        self.store.upsert(record)
        return record, result

    def _run_build(self, job: _Build) -> None:
        job.started = time.monotonic()
        with self.telemetry.span(
            "image.build.worker",
            attributes={
                "image.build.id": job.record.build_id, "image.id": job.spec.id,
                "image.build.push": job.record.push, "image.build.direct_push": job.direct_push,
                "image.build.direct_rafs": job.direct_rafs,
            },
            parent_context=self.telemetry.extracted_context(job.trace_context),
        ) as span:
            try:
                with build_execution_deadline(self.build_execution_timeout_seconds), build_cancellation(job.cancellation):
                    self._execute(job)
            except Exception as exc:
                message = BUILD_CANCELLED_ERROR if job.cancellation.cancelled else str(exc)
                self._update(job, status="failed", error=message, finished_at=utc_now().isoformat())
                span.status = "error"
            finally:
                # Finalizers run outside both the execution budget and cancellation.
                record = self._finish(job)
            span.set_attribute("image.build.status", record.status)
            span.add_event("image.build.timings", record.timings)

    def _execute(self, job: _Build) -> None:
        spec = job.spec
        self._update(job, execution_started_at=utc_now().isoformat())

        def output(stream: str, chunk: str) -> None:
            if not chunk:
                return
            prefix = "" if stream == "combined" else f"[{stream}] "
            with self._build_lock:
                job.pending_log = _tail_text(job.pending_log + prefix + chunk)
                if (len(job.pending_log) >= BUILD_LOG_FLUSH_CHARS
                        or time.monotonic() - job.last_flush >= BUILD_LOG_FLUSH_INTERVAL_SECONDS):
                    self._update(job)

        options = {}
        phase = "docker_build_and_push_ms" if job.direct_push else "docker_build_ms"
        if job.direct_rafs:
            directory = job.resources.enter_context(tempfile.TemporaryDirectory(prefix="ucloud-oci-"))
            options["oci_output"] = Path(directory) / "image.oci.tar"
            phase = "docker_build_oci_ms"
        with job.phase(phase):
            result = self.runtime.build(spec, push=job.direct_push, on_output=output, **options)
        self._update(job, command=result.argv, exit_code=result.exit_code)
        remaining_build_execution_seconds()
        if job.record.push_command:
            with job.phase("docker_push_ms"):
                result = self.runtime.push(spec.tag, on_output=output)
            self._update(job, push_exit_code=result.exit_code)
            remaining_build_execution_seconds()
        if self.max_finishing_builds:
            with job.phase("finishing_wait_ms"):
                self._enter_finishing(job)
            self._update(job)

        digest = environment_root = source_image = ""
        if job.record.push and not self.runtime.dry_run and self.environment_publisher is not None:
            with job.phase("immutable_environment_ms"), publication_metrics() as job.environment:
                if job.direct_rafs:
                    published = self.environment_publisher.publish_oci_tar(spec, options["oci_output"])
                    digest = str(published.get("image_manifest") or "")
                    environment_root = str(published.get("environment_root") or "")
                    source_image = str(published.get("source_image") or "")
                else:
                    digest = self.environment_publisher(spec)
                remaining_build_execution_seconds()
                if not normalize_manifest_digest(digest):
                    raise ValueError("immutable environment publisher returned an invalid image digest")
        remaining_build_execution_seconds()
        now = utc_now()
        image = ImageRecord(
            id=spec.id, tag=spec.tag, source=f"build:{spec.context_path}",
            state="planned" if self.runtime.dry_run else "available",
            created_at=now, updated_at=now, labels=spec.labels,
            pushed=job.record.push, manifest_digest=digest,
        )
        self.store.upsert(image)
        self._update(job, status="succeeded", image=image.to_dict(), finished_at=now.isoformat(),
                     environment_root=environment_root, source_image=source_image)

    def _update(self, job: _Build, **changes: Any) -> ImageBuildRecord:
        with self._build_lock:
            if job.pending_log:
                changes["log_tail"] = _tail_text(job.record.log_tail + job.pending_log)
                job.pending_log = ""
                job.last_flush = time.monotonic()
            job.record = replace(job.record, updated_at=utc_now().isoformat(),
                                 timings=job.timings(), **changes)
            try:
                self.build_store.upsert(job.record)
            except (OSError, ValueError):
                if not job.record.terminal:
                    raise
                # Retain the complete outcome including its admission phase.
                # A later heartbeat can retry it even if SQLite reads also fail.
                self._pending_terminal_builds[job.record.build_id] = job.record
            else:
                self._pending_terminal_builds.pop(job.record.build_id, None)
            return job.record

    def _retry_terminal_builds_locked(self) -> None:
        for build_id, record in tuple(self._pending_terminal_builds.items()):
            self.build_store.upsert(record)
            del self._pending_terminal_builds[build_id]


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.monotonic() - started) * 1000))


def _pid_is_running(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _tail_text(value: str, *, limit: int = BUILD_LOG_TAIL_CHARS) -> str:
    if len(value) <= limit:
        return value
    return value[-limit:]


def _dockerfile_path(context_path: str, dockerfile: str) -> str:
    return str(Path(context_path) / _normalize_dockerfile_path(dockerfile))


def _validate_materialized_dockerfile(
    context_path: Path,
    dockerfile: str,
) -> None:
    root = context_path.resolve(strict=True)
    candidate = root / _normalize_dockerfile_path(dockerfile)
    if not candidate.exists() and not candidate.is_symlink():
        return
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(root)
    except (OSError, ValueError) as exc:
        raise ValueError(
            "dockerfile must stay within the immutable build context"
        ) from exc
    if not resolved.is_file():
        raise ValueError("dockerfile must name a regular file")


@dataclass
class MaterializedBuildContext:
    path: Path
    _temporary_directory: tempfile.TemporaryDirectory[str]
    context_identity: str

    def cleanup(self) -> None:
        self._temporary_directory.cleanup()


def materialize_uploaded_build_context(
    digest: str,
    context_store: BuildContextBlobStore,
) -> MaterializedBuildContext:
    temporary_directory: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory(
        prefix="ucloud-image-context-"
    )
    context_dir = Path(temporary_directory.name)
    try:
        with context_store.open(digest) as archive_file:
            _extract_safe_tar_gz_file(archive_file, context_dir)
        context_store.touch(digest)
    except FileNotFoundError as exc:
        temporary_directory.cleanup()
        raise ValueError(f"build context {digest!r} has not been uploaded.") from exc
    except Exception:
        temporary_directory.cleanup()
        raise
    return MaterializedBuildContext(
        context_dir,
        temporary_directory,
        f"archive:{digest}",
    )


def _extract_safe_tar_gz_file(
    payload: Any,
    destination: Path,
    *,
    max_total_bytes: int = MAX_BUILD_CONTEXT_EXTRACTED_BYTES,
    max_member_bytes: int = MAX_BUILD_CONTEXT_MEMBER_BYTES,
    max_members: int = MAX_BUILD_CONTEXT_MEMBERS,
    max_archive_bytes: int = MAX_BUILD_CONTEXT_DECOMPRESSED_ARCHIVE_BYTES,
) -> None:
    if min(max_total_bytes, max_member_bytes, max_members, max_archive_bytes) < 0:
        raise ValueError("context archive limits must be non-negative.")
    try:
        with gzip.GzipFile(fileobj=payload, mode="rb") as decompressed:
            limited = _ByteLimitedReader(decompressed, max_archive_bytes)
            with tarfile.open(fileobj=limited, mode="r|") as archive:
                member_count = 0
                total_bytes = 0
                for member in archive:
                    member_count += 1
                    if member_count > max_members:
                        raise ValueError(
                            f"context archive exceeds the {max_members} member limit."
                        )
                    _validate_context_member(member)
                    if member.isfile():
                        if member.size < 0:
                            raise ValueError(
                                f"invalid file size in context archive: {member.name!r}"
                            )
                        if member.size > max_member_bytes:
                            raise ValueError(
                                "context archive member exceeds the "
                                f"{max_member_bytes} byte limit: {member.name!r}"
                            )
                        if total_bytes + member.size > max_total_bytes:
                            raise ValueError(
                                "context archive exceeds the "
                                f"{max_total_bytes} extracted-byte limit."
                            )
                        total_bytes += member.size
                    # Our validator defines the accepted member types and
                    # paths; the standard data filter additionally strips
                    # unsafe metadata and keeps Python 3.10-3.14 extraction
                    # behavior explicit.
                    archive.extract(member, destination, filter="data")
            while limited.read(64 * 1024):
                pass
    except (gzip.BadGzipFile, tarfile.TarError, EOFError) as exc:
        raise ValueError("context archive is not a valid tar.gz file.") from exc


class _ByteLimitedReader:
    def __init__(self, stream: Any, limit: int) -> None:
        self._stream = stream
        self._remaining = limit
        self._limit = limit

    def read(self, size: int = -1) -> bytes:
        requested = self._remaining + 1 if size < 0 else min(size, self._remaining + 1)
        chunk = self._stream.read(requested)
        if len(chunk) > self._remaining:
            raise ValueError(
                f"context archive exceeds the {self._limit} decompressed-byte limit."
            )
        self._remaining -= len(chunk)
        return chunk


def _validate_context_member(member: tarfile.TarInfo) -> None:
    name = member.name
    path = Path(name)
    if not name or path.is_absolute() or ".." in path.parts:
        raise ValueError(f"unsafe path in context archive: {name!r}")
    if member.islnk() or member.issym():
        raise ValueError(f"links are not supported in context archives: {name!r}")
    if not (member.isfile() or member.isdir()):
        raise ValueError(f"unsupported file type in context archive: {name!r}")
