from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path
from threading import Lock, RLock

from .models import ResourceQuantity
from .sandbox import (
    OPERATION_ID_RE,
    NodeDrainSnapshot,
    NodeDrainState,
    SandboxActivitySnapshot,
    SandboxAdmissionClosedError,
    SandboxConflictError,
    _atomic_write_json,
)


class NodeStateStore:
    """Small crash-durable node state that is independent of sandbox ownership."""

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
        active_build_count,
    ) -> NodeDrainSnapshot:
        token = token.strip()
        if not token or not OPERATION_ID_RE.fullmatch(token):
            raise ValueError("drain token contains unsupported characters")
        with self._drain_guard:
            current = self._drain
            if current.draining and current.token != token:
                raise SandboxConflictError("node is draining with another token")
            if not draining and current.token != token:
                raise SandboxConflictError("node is not draining with this token")
            self._drain = NodeDrainState(
                draining=draining,
                token=token,
                drain_activity_epoch=0,
                admission_open=not draining,
            )
            self._state_store.save_drain(self._drain)
            return self._heartbeat_snapshot_locked(
                active_build_count=active_build_count,
            )

    @contextmanager
    def image_operation(self, image_manager):
        with self._drain_guard:
            if self._drain.draining:
                raise SandboxAdmissionClosedError("builder node admission is closed")
            operation = image_manager.image_operation()
            operation.__enter__()
        try:
            yield
        finally:
            operation.__exit__(None, None, None)

    def heartbeat_snapshot(self, *, active_build_count) -> NodeDrainSnapshot:
        with self._drain_guard:
            return self._heartbeat_snapshot_locked(
                active_build_count=active_build_count,
            )

    def _heartbeat_snapshot_locked(self, *, active_build_count) -> NodeDrainSnapshot:
        activity = SandboxActivitySnapshot(
            records=(),
            active_sandboxes=0,
            used_resources=ResourceQuantity(),
            reserved_resources=ResourceQuantity(),
            activity_revision=0,
        )
        return NodeDrainSnapshot(
            activity=activity,
            drain=self._drain,
            active_image_builds=max(0, active_build_count()),
        )
