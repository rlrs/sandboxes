"""Builder-only HTTP node agent server.

Builders run Docker/BuildKit image builds, build-context uploads, and
environment publishing. They do not run direct-runsc sandboxes or import any
sandbox-worker runtime modules (direct_service, direct_warden, hibernation,
etc.).
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, replace
import hmac
from http import HTTPStatus
import json
from pathlib import Path
import shutil
import sys
from threading import Lock, RLock
import time
from typing import Any, Callable
from urllib.parse import unquote, urlparse
from uuid import UUID, uuid4

from .agent import build_heartbeat
from .build_admission import BUILD_ADMISSION_CAPACITY_LABEL
from .build_context_store import (
    BuildContextBlobStore,
    build_context_digest_from_path,
    store_build_context_exchange,
)
from .capabilities import (
    DIRECT_RAFS_IMPORT_CAPABILITY,
    REQUEST_BODY_KEEPALIVE_CAPABILITY,
)
from .deployment import service_health
from .heartbeat_sender import HeartbeatSenderConfig, NodeHeartbeatSender
from .http_server import (
    DEFAULT_MAX_JSON_BODY_BYTES,
    HighBacklogThreadingHTTPServer,
    JsonHttpHandler,
    RequestBodyTooLargeError,
    traced_http_request,
)
from .images import (
    DEFAULT_MAX_ACTIVE_IMAGE_BUILDS,
    DockerImageRuntime,
    ImageBuildCapacityError,
    ImageBuildConflictError,
    ImageBuildSpec,
    ImageManager,
    ImageStore,
    materialize_uploaded_build_context,
    uploaded_build_context_reference,
)
from .models import NodeHeartbeat, NodeRuntimeMetrics, ResourceQuantity, utc_now
from .registry import heartbeat_to_dict
from .runtime_metrics import (
    SingleFlightRuntimeMetricsSampler,
    cpu_check_ms,
    sample_node_runtime_metrics,
)
from .sandbox import (
    OPERATION_ID_RE,
    NodeDrainSnapshot,
    NodeDrainState,
    SandboxActivitySnapshot,
    SandboxAdmissionClosedError,
    SandboxConflictError,
    SandboxFileTooLargeError,
    _atomic_write_json,
)
from .telemetry import Telemetry

DEFAULT_MAX_FILE_BODY_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_BUILD_CONTEXT_STORE_BYTES = 2 * 1024 * 1024 * 1024
DEFAULT_MAX_BUILD_CONTEXT_ENTRIES = 8192
DEFAULT_MAX_BUILD_CONTEXT_AGE_SECONDS = 24 * 60 * 60

_HOST_BOOT_ID_PATH = Path("/proc/sys/kernel/random/boot_id")
_PROCESS_NODE_EPOCH = uuid4().hex
_EMPTY_ACTIVITY = SandboxActivitySnapshot(
    records=(),
    active_sandboxes=0,
    used_resources=ResourceQuantity(),
    reserved_resources=ResourceQuantity(),
    activity_revision=0,
)


class NodeStateStore:
    """Crash-durable drain state persisted atomically for a builder node."""

    VERSION = 1

    def __init__(self, path: Path) -> None:
        if not path.is_absolute():
            raise ValueError("node state path must be absolute")
        self.path = path
        self._lock = Lock()

    def load_drain(self) -> NodeDrainState:
        with self._lock:
            if not self.path.exists():
                return NodeDrainState()
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict) or set(raw) != {"version", "drain"}:
                raise ValueError("node state has an invalid schema")
            if raw["version"] != self.VERSION:
                raise ValueError("node state has an unsupported version")
            return NodeDrainState.from_dict(raw["drain"])

    def save_drain(self, drain: NodeDrainState) -> None:
        with self._lock:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            _atomic_write_json(
                self.path,
                {"drain": drain.to_dict(), "version": self.VERSION},
            )


class BuilderNodeRuntime:
    """Durable drain and admission state for an image-builder node."""

    def __init__(self, state_store: NodeStateStore) -> None:
        self._state_store = state_store
        self._drain_guard = RLock()
        self._drain = state_store.load_drain()

    def configure_drain(
        self,
        token: str,
        draining: bool,
        *,
        active_build_count: Callable[[], int],
    ) -> NodeDrainSnapshot:
        token = token.strip()
        if not token or not OPERATION_ID_RE.fullmatch(token):
            raise ValueError("drain token contains unsupported characters")
        with self._drain_guard:
            current = self._drain
            if current.draining and current.token != token:
                raise SandboxConflictError("node is draining with another token")
            if current.token == token and current.draining == draining:
                return self._snapshot_locked(active_build_count)
            # As on sandbox workers, cancellation can precede the drain.
            if draining and current.token == token:
                raise SandboxConflictError("drain already canceled")
            state = NodeDrainState(draining=draining, token=token, admission_open=not draining)
            self._state_store.save_drain(state)
            self._drain = state
            return self._snapshot_locked(active_build_count)

    @contextmanager
    def image_operation(self, image_manager: ImageManager):
        with self._drain_guard:
            if self._drain.draining:
                raise SandboxAdmissionClosedError("builder node admission is closed")
            operation = image_manager.image_operation()
            operation.__enter__()
        try:
            yield
        finally:
            operation.__exit__(None, None, None)

    def heartbeat_snapshot(
        self, *, active_build_count: Callable[[], int]
    ) -> NodeDrainSnapshot:
        with self._drain_guard:
            return self._snapshot_locked(active_build_count)

    def _snapshot_locked(self, active_build_count: Callable[[], int]) -> NodeDrainSnapshot:
        return NodeDrainSnapshot(
            activity=_EMPTY_ACTIVITY,
            drain=self._drain,
            active_image_builds=max(0, active_build_count()),
        )


def _host_runtime_metrics_sampler(
    provider: Callable[[], NodeRuntimeMetrics | None] | None,
) -> SingleFlightRuntimeMetricsSampler:
    if provider is None:
        cpu_check_ms()
    source = provider if provider is not None else sample_node_runtime_metrics
    if isinstance(source, SingleFlightRuntimeMetricsSampler):
        return source
    return SingleFlightRuntimeMetricsSampler(source)


def _resolve_node_epoch(node_epoch: str | None) -> str:
    if node_epoch is not None:
        resolved = node_epoch.strip()
        if not resolved:
            raise ValueError("node_epoch cannot be empty")
        return resolved
    try:
        raw = _HOST_BOOT_ID_PATH.read_text(encoding="utf-8").strip()
    except OSError as exc:
        if sys.platform.startswith("linux"):
            raise RuntimeError("host boot identity is unavailable") from exc
        return _PROCESS_NODE_EPOCH
    try:
        return UUID(raw).hex
    except (AttributeError, ValueError) as exc:
        raise RuntimeError("host boot identity is invalid") from exc


def _cached_image_refs(image_manager: ImageManager) -> tuple[str, ...]:
    refs: list[str] = []
    for record in image_manager.list():
        refs.append(record.id)
        if record.tag:
            refs.append(record.tag)
        if record.digest_ref:
            refs.append(record.digest_ref)
    return tuple(dict.fromkeys(refs))


def _physical_disk_usage_mb(path: Path) -> tuple[int, int]:
    candidate = path
    while not candidate.exists() and candidate != candidate.parent:
        candidate = candidate.parent
    try:
        usage = shutil.disk_usage(candidate)
    except OSError:
        return 0, 0
    divisor = 1024 * 1024
    return usage.total // divisor, usage.free // divisor


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.monotonic() - started) * 1000))


def _image_build_key_from_path(path: str) -> str | None:
    prefix = "/v1/images/builds/"
    if not path.startswith(prefix):
        return None
    key = unquote(path[len(prefix) :])
    return key or None


def _image_build_cancel_id_from_path(path: str) -> str | None:
    key = _image_build_key_from_path(path)
    if key is None or not key.endswith(":cancel"):
        return None
    return key[: -len(":cancel")] or None


@dataclass
class BuilderState:
    """Typed shared state for a builder-agent HTTP server instance."""

    manager: BuilderNodeRuntime
    image_manager: ImageManager
    build_context_store: BuildContextBlobStore
    job_id: str
    node_id: str
    node_url: str | None
    agent_version: str
    deployment_id: str
    init_version: str
    total_resources: ResourceQuantity
    capabilities: tuple[str, ...]
    runtime_metrics_provider: Callable[[], NodeRuntimeMetrics | None]
    node_epoch: str
    physical_disk_path: Path
    node_control_bearer_token: str
    max_json_body_bytes: int
    max_file_body_bytes: int
    telemetry: Telemetry
    require_auth: bool = True

    def node_heartbeat(self) -> NodeHeartbeat:
        admission: dict[str, int] = {}

        def active_build_count() -> int:
            admission.update(self.image_manager.build_admission_snapshot())
            return admission["active_builds"]

        node_snapshot = self.manager.heartbeat_snapshot(active_build_count=active_build_count)
        activity = node_snapshot.activity
        physical_disk_total_mb, physical_disk_free_mb = _physical_disk_usage_mb(
            self.physical_disk_path
        )
        drain = node_snapshot.drain
        return build_heartbeat(
            job_id=self.job_id,
            node_id=self.node_id,
            node_url=self.node_url,
            agent_version=self.agent_version,
            deployment_id=self.deployment_id,
            init_version=self.init_version,
            active_sandboxes=0,
            active_image_builds=node_snapshot.active_image_builds,
            labels={BUILD_ADMISSION_CAPACITY_LABEL: str(admission["admission_capacity"])},
            active_sandbox_creates=0,
            capabilities=self.capabilities,
            total_resources=self.total_resources,
            used_resources=activity.used_resources,
            reserved_resources=activity.reserved_resources,
            cached_images=_cached_image_refs(self.image_manager),
            runtime_metrics=self._runtime_metrics_snapshot(),
            node_epoch=self.node_epoch,
            activity_epoch=activity.activity_revision,
            inventory=(),
            inventory_complete=True,
            physical_disk_total_mb=physical_disk_total_mb,
            physical_disk_free_mb=physical_disk_free_mb,
            draining=drain.draining,
            drain_token=drain.token if drain.draining else "",
            drain_activity_epoch=drain.drain_activity_epoch,
            admission_open=drain.admission_open,
        )

    def _runtime_metrics_snapshot(self) -> NodeRuntimeMetrics:
        metrics = self.runtime_metrics_provider()
        if metrics is None:
            metrics = NodeRuntimeMetrics(collected_at=utc_now())
        pull_snapshot = self.image_manager.pull_operation_snapshot()
        return replace(
            metrics,
            image_pull_active_operations=max(0, int(pull_snapshot.get("active_operations") or 0)),
            image_pull_waiting_operations=max(0, int(pull_snapshot.get("waiting_operations") or 0)),
            image_pull_max_concurrent_operations=max(
                0, int(pull_snapshot.get("max_concurrent_operations") or 0)
            ),
        )


class BuilderAgentHandler(JsonHttpHandler):
    server_version = "ucloud-sandboxes-builder-agent/0.1"

    @property
    def state(self) -> BuilderState:
        return self.server.state  # type: ignore[attr-defined]

    @property
    def max_json_body_bytes(self) -> int:  # type: ignore[override]
        return self.state.max_json_body_bytes

    @property
    def telemetry(self) -> Telemetry:  # type: ignore[override]
        return self.state.telemetry

    def _check_node_control_authorized(self) -> bool:
        if not self.state.require_auth:
            return True
        expected = self.state.node_control_bearer_token
        authorization = self.headers.get("Authorization") or ""
        supplied = authorization[7:] if authorization.startswith("Bearer ") else ""
        if supplied and hmac.compare_digest(supplied, expected):
            return True
        self._write_json(
            {"error": "unauthorized"},
            status=HTTPStatus.UNAUTHORIZED,
            headers={"WWW-Authenticate": "Bearer"},
        )
        return False

    @traced_http_request
    def do_HEAD(self) -> None:
        if not self._check_node_control_authorized():
            return
        parsed = urlparse(self.path)
        digest = build_context_digest_from_path(parsed.path)
        if digest is not None:
            try:
                size = self.state.build_context_store.size_and_touch(digest)
            except (FileNotFoundError, ValueError):
                self.send_response(HTTPStatus.NOT_FOUND)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Length", "0")
            self.send_header("X-UCloud-Context-Size", str(size))
            self.end_headers()
            return
        self.send_response(HTTPStatus.NOT_FOUND)
        self.send_header("Content-Length", "0")
        self.end_headers()

    @traced_http_request
    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/healthz":
            self._write_json(service_health("node-agent"))
            return
        if not self._check_node_control_authorized():
            return
        if parsed.path == "/v1/heartbeat":
            self._write_json({"heartbeat": heartbeat_to_dict(self.state.node_heartbeat())})
            return
        if parsed.path == "/v1/images":
            self._write_json(
                {
                    "images": [
                        record.to_dict()
                        for record in sorted(
                            self.state.image_manager.list(), key=lambda item: item.id
                        )
                    ]
                }
            )
            return
        digest = build_context_digest_from_path(parsed.path)
        if digest is not None:
            try:
                size = self.state.build_context_store.size_and_touch(digest)
            except (FileNotFoundError, ValueError):
                self._write_json({"error": "build context not found"}, status=HTTPStatus.NOT_FOUND)
                return
            self._write_json({"digest": digest, "size": size, "deduplicated": True})
            return
        if parsed.path == "/v1/images/builds":
            self._write_json(
                {
                    "builds": [
                        record.to_dict()
                        for record in sorted(
                            self.state.image_manager.list_builds(),
                            key=lambda item: (item.created_at, item.build_id),
                        )
                    ]
                }
            )
            return
        build_key = _image_build_key_from_path(parsed.path)
        if build_key is not None:
            record = self.state.image_manager.get_build(build_key)
            if record is None:
                self._write_json({"error": "image build not found"}, status=HTTPStatus.NOT_FOUND)
                return
            self._write_json({"build": record.to_dict()})
            return
        self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)

    @traced_http_request
    def do_PUT(self) -> None:
        if not self._check_node_control_authorized():
            return
        parsed = urlparse(self.path)
        digest = build_context_digest_from_path(parsed.path)
        if digest is not None:
            store_build_context_exchange(self, digest, store=self.state.build_context_store)
            return
        self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)

    @traced_http_request
    def do_POST(self) -> None:
        if not self._check_node_control_authorized():
            return
        parsed = urlparse(self.path)
        if parsed.path == "/v1/drain":
            self._configure_drain()
            return
        if parsed.path == "/v1/images/build":
            self._build_image()
            return
        if parsed.path == "/v1/images/pull":
            self._pull_image()
            return
        cancel_id = _image_build_cancel_id_from_path(parsed.path)
        if cancel_id is not None:
            self._cancel_image_build(cancel_id)
            return
        self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)

    @traced_http_request
    def do_DELETE(self) -> None:
        if not self._check_node_control_authorized():
            return
        self._write_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)

    def _configure_drain(self) -> None:
        try:
            raw = self._read_json_body()
            if not isinstance(raw, dict):
                raise ValueError("drain payload must be a JSON object")
            if set(raw) != {"draining", "token"}:
                raise ValueError("drain payload has an invalid schema")
            token = raw.get("token")
            if not isinstance(token, str):
                raise ValueError("drain token must be a string")
            token = token.strip()
            draining = raw.get("draining")
            if not isinstance(draining, bool):
                raise ValueError("draining must be a boolean")
            snapshot = self.state.manager.configure_drain(
                token,
                draining,
                active_build_count=self.state.image_manager.active_build_count,
            )
        except SandboxConflictError as exc:
            self._write_json({"error": str(exc)}, status=HTTPStatus.CONFLICT)
            return
        except (RuntimeError, ValueError) as exc:
            self._write_exception(exc)
            return
        self._write_json(
            {
                "drain": {
                    "token": snapshot.drain.token,
                    "draining": snapshot.drain.draining,
                    "admission_open": snapshot.drain.admission_open,
                    "drain_activity_epoch": snapshot.drain.drain_activity_epoch,
                    "activity_epoch": snapshot.activity.activity_revision,
                    "active_sandboxes": snapshot.activity.active_sandboxes,
                    "reserved_resources": snapshot.activity.reserved_resources.to_dict(),
                    "active_image_builds": snapshot.active_image_builds,
                    "ready": snapshot.ready,
                }
            }
        )

    def _build_image(self) -> None:
        started = time.monotonic()
        phases: dict[str, int] = {}
        state = self.state
        try:
            phase = time.monotonic()
            raw = self._read_json_body()
            phases["read_request_ms"] = _elapsed_ms(phase)
            if not isinstance(raw, dict):
                raise ValueError("image build payload must be a JSON object")
            push = bool(raw.get("push", False))
            wait = bool(raw.get("wait", True))
            direct_rafs = bool(raw.get("direct_rafs", False))
            logical_spec = ImageBuildSpec.from_dict(raw)
            phase = time.monotonic()
            digest, _stored_size = uploaded_build_context_reference(raw, state.build_context_store)
            context_identity = f"archive:{digest}"

            def materialize_context():
                return materialize_uploaded_build_context(digest, state.build_context_store)

            phases["parse_spec_ms"] = _elapsed_ms(phase)
            phase = time.monotonic()
            with state.manager.image_operation(state.image_manager):
                build, build_started = state.image_manager.start_build(
                    logical_spec,
                    push=push,
                    direct_rafs=direct_rafs,
                    context_identity=context_identity,
                    materialize_context=materialize_context,
                )
            phases["start_build_ms"] = _elapsed_ms(phase)
            if wait:
                phase = time.monotonic()
                build = state.image_manager.wait_for_build(build.build_id) or build
                phases["wait_for_build_ms"] = _elapsed_ms(phase)
        except (RuntimeError, ValueError) as exc:
            self._write_exception(exc)
            return
        timings = {
            "total_ms": _elapsed_ms(started),
            "phases": phases,
            "build": build.timings,
        }
        state.telemetry.add_event("image.build.timings", timings)
        state.telemetry.set_current_attributes(
            {
                "image.build.id": build.build_id,
                "image.build.status": build.status,
                "image.build.started": build_started,
            }
        )
        if not wait:
            self._write_json(
                {"build": build.to_dict(), "started": build_started, "timings": timings},
                status=HTTPStatus.ACCEPTED,
            )
            return
        if build.status != "succeeded":
            self._write_json(
                {
                    "error": build.error or f"image build {build.status}",
                    "build": build.to_dict(),
                    "timings": timings,
                },
                status=HTTPStatus.BAD_REQUEST,
            )
            return
        image_record = state.image_manager.get_image(build.image_id)
        payload: dict[str, Any] = {
            "build": build.to_dict(),
            "image": image_record.to_dict() if image_record is not None else build.image,
            "command": list(build.command),
            "exit_code": build.exit_code,
            "timings": timings,
        }
        if build.push_command:
            payload["push_command"] = list(build.push_command)
            payload["push_exit_code"] = build.push_exit_code
        self._write_json(payload, status=HTTPStatus.CREATED)

    def _cancel_image_build(self, build_id: str) -> None:
        try:
            outcome, record = self.state.image_manager.cancel_build(build_id)
        except (RuntimeError, ValueError) as exc:
            self._write_exception(exc)
            return
        if outcome == "not_found" or record is None:
            self._write_json({"error": "image build not found"}, status=HTTPStatus.NOT_FOUND)
            return
        if outcome == "unowned":
            self._write_json(
                {"error": "image build is not owned by this node agent", "retryable": True},
                status=HTTPStatus.SERVICE_UNAVAILABLE,
            )
            return
        status = {
            "cancelled": HTTPStatus.OK,
            "stopping": HTTPStatus.ACCEPTED,
            "finished": HTTPStatus.CONFLICT,
        }[outcome]
        payload: dict[str, Any] = {"build": record.to_dict()}
        if outcome == "finished":
            payload["error"] = "image build already finished"
        self._write_json(payload, status=status)

    def _pull_image(self) -> None:
        started = time.monotonic()
        failed_phase = "read_request"
        pull_queue_ms = 0
        state = self.state
        try:
            raw = self._read_json_body()
            if not isinstance(raw, dict):
                raise ValueError("image pull payload must be a JSON object")
            image = str(raw.get("image") or "")
            image_id = str(raw["id"]) if raw.get("id") else None
            with state.manager.image_operation(state.image_manager):
                failed_phase = getattr(state.image_manager.runtime, "pull_phase", "docker_pull")
                with state.image_manager.pull_slot() as pull_admission:
                    pull_queue_ms = int(pull_admission["queue_wait_ms"])
                    pull_started = time.monotonic()
                    record, result = state.image_manager.pull(image, image_id=image_id)
                pull_finished = time.monotonic()
        except SandboxAdmissionClosedError as exc:
            self._write_exception(exc)
            return
        except RuntimeError as exc:
            self._write_json(
                {
                    "error": str(exc),
                    "error_code": "image_pull_failed",
                    "retryable": True,
                    "timings": {
                        "total_ms": _elapsed_ms(started),
                        "pull_queue_ms": pull_queue_ms,
                        "failed_phase": failed_phase,
                    },
                },
                status=HTTPStatus.SERVICE_UNAVAILABLE,
            )
            return
        except ValueError as exc:
            self._write_json(
                {
                    "error": str(exc),
                    "timings": {
                        "total_ms": _elapsed_ms(started),
                        "failed_phase": failed_phase,
                    },
                },
                status=HTTPStatus.BAD_REQUEST,
            )
            return
        self._write_json(
            {
                "image": record.to_dict(),
                "command": list(result.argv),
                "exit_code": result.exit_code,
                "timings": {
                    "pull_queue_ms": pull_queue_ms,
                    "docker_pull_ms": int(max(0.0, pull_finished - pull_started) * 1000),
                },
            },
            status=HTTPStatus.CREATED,
        )

    def _write_exception(self, exc: RuntimeError | ValueError) -> None:
        if isinstance(exc, ImageBuildCapacityError):
            self._write_json(
                {"error": str(exc), "error_code": "builder_busy", "retryable": True},
                status=HTTPStatus.SERVICE_UNAVAILABLE,
                headers={"Retry-After": "2", "X-UCloud-Sandbox-Retryable": "true"},
            )
            return
        if isinstance(exc, SandboxAdmissionClosedError):
            self._write_json(
                {"error": str(exc), "error_code": "node_admission_closed", "retryable": True},
                status=HTTPStatus.SERVICE_UNAVAILABLE,
                headers={"Retry-After": "1", "X-UCloud-Sandbox-Retryable": "true"},
            )
            return
        if isinstance(exc, (RequestBodyTooLargeError, SandboxFileTooLargeError)):
            status = HTTPStatus.REQUEST_ENTITY_TOO_LARGE
        elif isinstance(exc, ImageBuildConflictError):
            status = HTTPStatus.CONFLICT
        elif isinstance(exc, RuntimeError):
            status = HTTPStatus.SERVICE_UNAVAILABLE
        else:
            status = HTTPStatus.BAD_REQUEST
        self._write_json({"error": str(exc)}, status=status)


class BuilderAgentHTTPServer(HighBacklogThreadingHTTPServer):
    """Builder node API with typed state and optional background heartbeat sender."""

    state: BuilderState
    heartbeat_sender: NodeHeartbeatSender | None = None

    def __init__(self, server_address: tuple[str, int], state: BuilderState) -> None:
        self.state = state
        super().__init__(server_address, BuilderAgentHandler)

    def attach_heartbeats(self, config: HeartbeatSenderConfig | None) -> None:
        if config is not None:
            self.heartbeat_sender = NodeHeartbeatSender(self.state.node_heartbeat, config)

    def serve_forever(self, poll_interval: float = 0.5) -> None:
        if self.heartbeat_sender is not None:
            self.heartbeat_sender.start()
        try:
            super().serve_forever(poll_interval)
        finally:
            self.stop_heartbeats()

    def stop_heartbeats(self) -> None:
        if self.heartbeat_sender is not None:
            self.heartbeat_sender.stop()

    def server_close(self) -> None:
        self.stop_heartbeats()
        super().server_close()


def build_builder_node_agent_server(
    host: str,
    port: int,
    *,
    state_file: Path,
    image_file: Path,
    job_id: str,
    node_id: str,
    node_url: str | None = None,
    agent_version: str = "",
    deployment_id: str,
    init_version: str = "",
    total_resources: ResourceQuantity | None = None,
    image_runtime: DockerImageRuntime,
    node_control_bearer_token: str,
    runtime_metrics_provider: Callable[[], NodeRuntimeMetrics | None] | None = None,
    max_json_body_bytes: int = DEFAULT_MAX_JSON_BODY_BYTES,
    max_file_body_bytes: int = DEFAULT_MAX_FILE_BODY_BYTES,
    max_active_image_builds: int = DEFAULT_MAX_ACTIVE_IMAGE_BUILDS,
    max_finishing_image_builds: int = 0,
    build_execution_timeout_seconds: float = 1800.0,
    max_concurrent_image_pulls: int = 8,
    physical_disk_path: Path | None = None,
    build_context_store_dir: Path | None = None,
    node_epoch: str | None = None,
    telemetry: Telemetry | None = None,
    environment_publisher: Callable[[Any], str] | None = None,
    heartbeat: HeartbeatSenderConfig | None = None,
) -> BuilderAgentHTTPServer:
    token = node_control_bearer_token.strip()
    if not token:
        raise ValueError("node control bearer token cannot be empty")
    if not deployment_id.strip():
        raise ValueError("deployment_id cannot be empty")
    if (
        max_json_body_bytes < 1
        or max_file_body_bytes < 1
        or max_active_image_builds < 1
        or max_concurrent_image_pulls < 1
    ):
        raise ValueError("node-agent request and build limits must be positive")
    if type(max_finishing_image_builds) is not int or not 0 <= max_finishing_image_builds <= 2:
        raise ValueError("max finishing image builds must be between 0 and 2")
    resources = total_resources or ResourceQuantity()
    if not resources.is_valid:
        raise ValueError("total_resources cannot contain negative or non-finite values")

    resolved_telemetry = telemetry or Telemetry.disabled("ucloud-sandbox-builder")
    runtime = BuilderNodeRuntime(NodeStateStore(state_file))
    image_manager = ImageManager(
        ImageStore(image_file),
        image_runtime,
        max_active_builds=max_active_image_builds,
        max_finishing_builds=max_finishing_image_builds,
        build_execution_timeout_seconds=build_execution_timeout_seconds,
        queue_builds=True,
        max_queued_builds=0,
        max_concurrent_pulls=max_concurrent_image_pulls,
        telemetry=resolved_telemetry,
        environment_publisher=environment_publisher,
    )
    context_store = BuildContextBlobStore(
        build_context_store_dir or image_file.parent / f"{image_file.stem}-contexts",
        max_blob_bytes=max_file_body_bytes,
        max_total_bytes=DEFAULT_MAX_BUILD_CONTEXT_STORE_BYTES,
        max_entries=DEFAULT_MAX_BUILD_CONTEXT_ENTRIES,
        max_age_seconds=DEFAULT_MAX_BUILD_CONTEXT_AGE_SECONDS,
    )
    capabilities = ["image-cache", "image-build", REQUEST_BODY_KEEPALIVE_CAPABILITY]
    if (
        getattr(environment_publisher, "publish_oci_tar", None) is not None
        and image_runtime.buildx_direct_push
    ):
        capabilities.append(DIRECT_RAFS_IMPORT_CAPABILITY)
    state = BuilderState(
        manager=runtime,
        image_manager=image_manager,
        build_context_store=context_store,
        job_id=job_id,
        node_id=node_id,
        node_url=node_url,
        agent_version=agent_version,
        deployment_id=deployment_id,
        init_version=init_version,
        total_resources=resources,
        capabilities=tuple(capabilities),
        runtime_metrics_provider=_host_runtime_metrics_sampler(runtime_metrics_provider),
        node_epoch=_resolve_node_epoch(node_epoch),
        physical_disk_path=physical_disk_path or image_file.parent,
        node_control_bearer_token=token,
        max_json_body_bytes=max_json_body_bytes,
        max_file_body_bytes=max_file_body_bytes,
        telemetry=resolved_telemetry,
    )
    server = BuilderAgentHTTPServer((host, port), state)
    server.attach_heartbeats(heartbeat)
    return server
