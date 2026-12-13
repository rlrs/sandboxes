"""Gateway-side managed-process data contract.

Worker-side managed-process execution and host state reading live in Rust
(``runtime/noded/src/jobs/``) and Go (``runtime/managed_process/``).
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any

from .models import parse_iso_datetime


MAX_LOG_READ_BYTES = 1024 * 1024
MANAGED_JOB_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")


@dataclass(frozen=True)
class ManagedProcessRecord:
    sandbox_id: str
    sandbox_generation: int
    job_id: str
    spec_sha256: str
    state: str
    pid: int = 0
    started_at: str = ""
    completed_at: str = ""
    exit_code: int | None = None
    signal: int = 0
    stdout_bytes: int = 0
    stderr_bytes: int = 0
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    sequence: int = 0
    updated_at: str = ""

    @classmethod
    def from_dict(cls, raw: object) -> "ManagedProcessRecord":
        if not isinstance(raw, dict):
            raise ValueError("managed process record must be a JSON object")
        result = cls(
            sandbox_id=str(raw.get("sandbox_id") or ""),
            sandbox_generation=int(raw.get("sandbox_generation") or 0),
            job_id=str(raw.get("job_id") or ""),
            spec_sha256=str(raw.get("spec_sha256") or ""),
            state=str(raw.get("state") or ""),
            pid=max(0, int(raw.get("pid") or 0)),
            started_at=str(raw.get("started_at") or ""),
            completed_at=str(raw.get("completed_at") or ""),
            exit_code=(
                int(raw["exit_code"]) if raw.get("exit_code") is not None else None
            ),
            signal=max(0, int(raw.get("signal") or 0)),
            stdout_bytes=max(0, int(raw.get("stdout_bytes") or 0)),
            stderr_bytes=max(0, int(raw.get("stderr_bytes") or 0)),
            stdout_truncated=bool(raw.get("stdout_truncated", False)),
            stderr_truncated=bool(raw.get("stderr_truncated", False)),
            sequence=max(0, int(raw.get("sequence") or 0)),
            updated_at=str(raw.get("updated_at") or ""),
        )
        result.validate()
        return result

    def validate(self) -> None:
        if not self.sandbox_id or self.sandbox_generation < 1:
            raise ValueError("managed process sandbox identity is invalid")
        if not MANAGED_JOB_ID_RE.fullmatch(self.job_id):
            raise ValueError("managed process job identity is invalid")
        if not re.fullmatch(r"[0-9a-f]{64}", self.spec_sha256):
            raise ValueError("managed process spec digest is invalid")
        if self.state not in {"starting", "running", "exited", "signaled", "failed"}:
            raise ValueError("managed process state is invalid")
        for value in (self.started_at, self.completed_at, self.updated_at):
            if value and parse_iso_datetime(value) is None:
                raise ValueError("managed process timestamp is invalid")
        if self.sequence < 1:
            raise ValueError("managed process sequence is invalid")

    @property
    def terminal(self) -> bool:
        return self.state in {"exited", "signaled", "failed"}

    def to_dict(self) -> dict[str, Any]:
        return {
            "sandbox_id": self.sandbox_id,
            "sandbox_generation": self.sandbox_generation,
            "job_id": self.job_id,
            "spec_sha256": self.spec_sha256,
            "state": self.state,
            "pid": self.pid,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "exit_code": self.exit_code,
            "signal": self.signal,
            "stdout_bytes": self.stdout_bytes,
            "stderr_bytes": self.stderr_bytes,
            "stdout_truncated": self.stdout_truncated,
            "stderr_truncated": self.stderr_truncated,
            "sequence": self.sequence,
            "updated_at": self.updated_at,
        }
