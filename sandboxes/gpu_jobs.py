"""Serverless GPU job queue (Mode B) for pooled single-node GPU execution.

Agents running in cheap CPU sandboxes submit bounded GPU commands to this
service (directly or via the ``gpu-run`` CLI). The service stores durable job
state, issues short-lived presigned archive URLs (so CPU sandboxes and GPU
workers never hold cloud storage credentials), coordinates optional CPU-sandbox
park/wake hooks mirroring ``model_relay.py``, and exposes queue depth to
``sandboxes.pools.gpu_job_queue_demand`` so ``gpu_job_worker`` pools scale
0 -> N -> 0 automatically.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
from threading import Lock
from typing import Any, Callable, Mapping, Protocol
from uuid import uuid4

from .models import GpuSpec, utc_now

TERMINAL_GPU_JOB_STATES = frozenset({"succeeded", "failed", "cancelled", "timed_out"})
ACTIVE_GPU_JOB_STATES = frozenset({"queued", "leased"})
DEFAULT_GPU_JOB_TIMEOUT_SECONDS = 1800
MAX_GPU_JOB_TIMEOUT_SECONDS = 24 * 3600
DEFAULT_GPU_JOB_LEASE_SECONDS = 60
DEFAULT_GPU_JOB_MAX_ATTEMPTS = 2
GPU_JOBS_SCHEMA_PATH = (
    Path(__file__).resolve().parent / "shared_control" / "gpu_jobs_schema.sql"
)


class GpuJobError(Exception):
    """Base error for serverless GPU job queue operations."""


class GpuJobNotFoundError(GpuJobError):
    """Raised when a referenced GPU job does not exist."""


class GpuJobConflictError(GpuJobError):
    """Raised when an idempotency key collides with a different job spec."""


class GpuJobLeaseError(GpuJobError):
    """Raised when a worker attempts a transition with a stale or invalid lease."""


@dataclass(frozen=True)
class GpuJobSpec:
    """Client submission specification for one serverless GPU job."""

    command: tuple[str, ...]
    gpu: GpuSpec = field(default_factory=GpuSpec)
    pool_name: str = ""
    image: str = ""
    workdir: str = "/workspace"
    env: Mapping[str, str] = field(default_factory=dict)
    allow_egress: bool = False
    timeout_seconds: int = DEFAULT_GPU_JOB_TIMEOUT_SECONDS
    output_paths: tuple[str, ...] = ()
    has_input_archive: bool = False
    max_attempts: int = DEFAULT_GPU_JOB_MAX_ATTEMPTS
    caller_sandbox_id: str = ""
    caller_sandbox_generation: int = 0
    idempotency_key: str = ""

    def __post_init__(self) -> None:
        if not self.command or any(
            not isinstance(part, str) or not part for part in self.command
        ):
            raise ValueError("gpu job command must be a non-empty list of strings")
        if (
            isinstance(self.timeout_seconds, bool)
            or not isinstance(self.timeout_seconds, int)
            or not 1 <= self.timeout_seconds <= MAX_GPU_JOB_TIMEOUT_SECONDS
        ):
            raise ValueError(
                f"timeout_seconds must be in [1, {MAX_GPU_JOB_TIMEOUT_SECONDS}]"
            )
        if (
            isinstance(self.max_attempts, bool)
            or not isinstance(self.max_attempts, int)
            or not 1 <= self.max_attempts <= 10
        ):
            raise ValueError("max_attempts must be in [1, 10]")
        if not self.workdir or not self.workdir.startswith("/"):
            raise ValueError("workdir must be an absolute path")

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "GpuJobSpec":
        raw_cmd = raw.get("command")
        if not isinstance(raw_cmd, list) or not raw_cmd:
            raise ValueError("command must be a non-empty list of strings")
        raw_gpu = raw.get("gpu")
        gpu = GpuSpec.from_dict(raw_gpu) if isinstance(raw_gpu, Mapping) else GpuSpec()
        raw_env = raw.get("env") or {}
        if not isinstance(raw_env, Mapping):
            raise ValueError("env must be a JSON object")
        raw_outputs = raw.get("output_paths") or []
        if not isinstance(raw_outputs, list) or any(
            not isinstance(item, str) or not item.strip() for item in raw_outputs
        ):
            raise ValueError("output_paths must be a list of non-empty strings")
        return cls(
            command=tuple(str(part) for part in raw_cmd),
            gpu=gpu,
            pool_name=str(raw.get("pool") or raw.get("pool_name") or "").strip(),
            image=str(raw.get("image") or "").strip(),
            workdir=str(raw.get("workdir") or "/workspace").strip(),
            env={str(k): str(v) for k, v in raw_env.items()},
            allow_egress=bool(raw.get("allow_egress", False)),
            timeout_seconds=int(
                raw.get("timeout_seconds", DEFAULT_GPU_JOB_TIMEOUT_SECONDS)
            ),
            output_paths=tuple(item.strip() for item in raw_outputs),
            has_input_archive=bool(raw.get("has_input_archive", False)),
            max_attempts=int(raw.get("max_attempts", DEFAULT_GPU_JOB_MAX_ATTEMPTS)),
            caller_sandbox_id=str(raw.get("caller_sandbox_id") or "").strip(),
            caller_sandbox_generation=int(raw.get("caller_sandbox_generation") or 0),
            idempotency_key=str(raw.get("idempotency_key") or "").strip(),
        )

    def digest(self) -> str:
        canonical = json.dumps(
            {
                "command": list(self.command),
                "gpu": self.gpu.to_dict(),
                "pool_name": self.pool_name,
                "image": self.image,
                "workdir": self.workdir,
                "env": dict(sorted(self.env.items())),
                "allow_egress": self.allow_egress,
                "timeout_seconds": self.timeout_seconds,
                "output_paths": list(self.output_paths),
                "has_input_archive": self.has_input_archive,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class GpuJobEvent:
    seq: int
    stream: str
    data: str
    created_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "stream": self.stream,
            "data": self.data,
            "created_at": self.created_at.isoformat(),
        }


@dataclass(frozen=True)
class GpuJobRecord:
    job_id: str
    deployment_id: str
    pool_name: str
    caller_sandbox_id: str
    caller_sandbox_generation: int
    idempotency_key: str
    request_digest: str
    gpu: GpuSpec
    image: str
    command: tuple[str, ...]
    workdir: str
    env: Mapping[str, str]
    allow_egress: bool
    timeout_seconds: int
    input_archive_ref: str
    output_archive_ref: str
    output_paths: tuple[str, ...]
    state: str
    attempt: int
    max_attempts: int
    worker_id: str
    lease_token: str
    lease_expires_at: datetime | None
    exit_code: int | None
    stdout_tail: str
    error: str
    output_uploaded: bool
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None

    @property
    def is_terminal(self) -> bool:
        return self.state in TERMINAL_GPU_JOB_STATES

    def to_public_dict(
        self,
        *,
        input_upload_url: str = "",
        output_download_url: str = "",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "job_id": self.job_id,
            "pool": self.pool_name,
            "state": self.state,
            "gpu": self.gpu.to_dict(),
            "image": self.image,
            "command": list(self.command),
            "workdir": self.workdir,
            "allow_egress": self.allow_egress,
            "timeout_seconds": self.timeout_seconds,
            "output_paths": list(self.output_paths),
            "attempt": self.attempt,
            "max_attempts": self.max_attempts,
            "worker_id": self.worker_id,
            "exit_code": self.exit_code,
            "stdout_tail": self.stdout_tail,
            "error": self.error,
            "output_uploaded": self.output_uploaded,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
        }
        if input_upload_url:
            payload["input_upload_url"] = input_upload_url
        if output_download_url:
            payload["output_download_url"] = output_download_url
        return payload

    def to_worker_claim_dict(
        self,
        *,
        input_download_url: str = "",
        output_upload_url: str = "",
    ) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "attempt": self.attempt,
            "lease_token": self.lease_token,
            "command": list(self.command),
            "workdir": self.workdir,
            "env": dict(self.env),
            "image": self.image,
            "timeout_seconds": self.timeout_seconds,
            "input_download_url": input_download_url,
            "output_upload_url": output_upload_url,
            "output_paths": list(self.output_paths),
            "allow_egress": self.allow_egress,
            "gpu_count": self.gpu.count,
        }


class ArtifactUrlSigner(Protocol):
    """Issues short-lived presigned URLs for job input/output tarballs."""

    def sign_upload(self, object_ref: str, *, ttl_seconds: int = 3600) -> str: ...
    def sign_download(self, object_ref: str, *, ttl_seconds: int = 3600) -> str: ...


class PrefixArtifactUrlSigner:
    """Deterministic URL signer for gateway-hosted or test artifact stores."""

    def __init__(self, base_url: str) -> None:
        self._base = base_url.rstrip("/")

    def sign_upload(self, object_ref: str, *, ttl_seconds: int = 3600) -> str:
        return f"{self._base}/{object_ref.lstrip('/')}?op=put&ttl={ttl_seconds}"

    def sign_download(self, object_ref: str, *, ttl_seconds: int = 3600) -> str:
        return f"{self._base}/{object_ref.lstrip('/')}?op=get&ttl={ttl_seconds}"


class S3ArtifactUrlSigner:
    """Issues S3v4 presigned PUT/GET URLs for serverless GPU job tarballs."""

    def __init__(
        self,
        *,
        bucket: str,
        prefix: str = "",
        endpoint: str = "",
        region: str = "",
        access_key_id: str = "",
        secret_access_key: str = "",
        session_token: str = "",
        force_path_style: bool = False,
        s3_client: Any | None = None,
    ) -> None:
        self.bucket = bucket.strip()
        if not self.bucket:
            raise ValueError("S3 bucket is required for GPU job artifact signing")
        self.prefix = prefix.strip("/")
        if s3_client is not None:
            self._client = s3_client
            return
        import boto3
        from botocore.config import Config
        from .config import normalize_s3_endpoint

        normalized_endpoint = (
            normalize_s3_endpoint(endpoint, bucket=self.bucket, region=region)
            if endpoint
            else None
        )
        self._client = boto3.client(
            "s3",
            endpoint_url=normalized_endpoint,
            region_name=region or None,
            aws_access_key_id=access_key_id or None,
            aws_secret_access_key=secret_access_key or None,
            aws_session_token=session_token or None,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path" if force_path_style else "virtual"},
            ),
        )

    def _object_key(self, object_ref: str) -> str:
        rel = object_ref.lstrip("/")
        if not rel or any(part in {"", ".", ".."} for part in rel.split("/")):
            raise ValueError(f"invalid artifact object_ref {object_ref!r}")
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def sign_upload(self, object_ref: str, *, ttl_seconds: int = 3600) -> str:
        return str(
            self._client.generate_presigned_url(
                "put_object",
                Params={
                    "Bucket": self.bucket,
                    "Key": self._object_key(object_ref),
                    "ContentType": "application/gzip",
                },
                ExpiresIn=max(60, int(ttl_seconds)),
                HttpMethod="PUT",
            )
        )

    def sign_download(self, object_ref: str, *, ttl_seconds: int = 3600) -> str:
        return str(
            self._client.generate_presigned_url(
                "get_object",
                Params={
                    "Bucket": self.bucket,
                    "Key": self._object_key(object_ref),
                },
                ExpiresIn=max(60, int(ttl_seconds)),
                HttpMethod="GET",
            )
        )


def artifact_signer_from_snapshot_store(
    snapshot_store: Any | None,
    *,
    environ: Mapping[str, str] | None = None,
) -> S3ArtifactUrlSigner | None:
    """Build an ``S3ArtifactUrlSigner`` from ``SnapshotStoreConfig`` if S3 credentials exist."""

    import os

    if snapshot_store is None or getattr(snapshot_store, "kind", "") != "s3":
        return None
    env = os.environ if environ is None else environ
    access_key = str(env.get(snapshot_store.access_key_id_env, "")).strip()
    secret_key = str(env.get(snapshot_store.secret_access_key_env, "")).strip()
    if not access_key or not secret_key:
        return None
    session_token = str(env.get(snapshot_store.security_token_env, "")).strip()
    return S3ArtifactUrlSigner(
        bucket=snapshot_store.bucket,
        prefix=snapshot_store.prefix,
        endpoint=snapshot_store.endpoint,
        region=snapshot_store.region,
        access_key_id=access_key,
        secret_access_key=secret_key,
        session_token=session_token,
    )


def worker_matches_gpu_job(
    job: GpuJobRecord,
    *,
    pool_name: str = "",
    gpu_model: str = "",
    gpu_count: int = 1,
    gpu_vram_mb: int = 0,
) -> bool:
    """Pure decision: whether a worker with given GPU shape can claim ``job``."""

    if job.pool_name and pool_name and job.pool_name != pool_name:
        return False
    if job.pool_name and not pool_name:
        return False
    if gpu_count < job.gpu.count:
        return False
    if job.gpu.model and gpu_model and job.gpu.model.lower() != gpu_model.lower():
        return False
    if job.gpu.model and not gpu_model:
        return False
    if job.gpu.min_vram_mb > 0 and gpu_vram_mb < job.gpu.min_vram_mb:
        return False
    return True


class InMemoryGpuJobStore:
    """Thread-safe in-memory store with the exact semantics of PostgreSQL."""

    def __init__(self, deployment_id: str = "default") -> None:
        self.deployment_id = deployment_id
        self._lock = Lock()
        self._jobs: dict[str, GpuJobRecord] = {}
        self._events: dict[str, list[GpuJobEvent]] = {}
        self._idempotency: dict[tuple[str, str], str] = {}

    def submit(self, spec: GpuJobSpec, *, now: datetime) -> tuple[GpuJobRecord, bool]:
        digest = spec.digest()
        with self._lock:
            if spec.idempotency_key:
                key = (spec.caller_sandbox_id, spec.idempotency_key)
                existing_id = self._idempotency.get(key)
                if existing_id is not None:
                    existing = self._jobs[existing_id]
                    if existing.request_digest != digest:
                        raise GpuJobConflictError(
                            f"idempotency_key {spec.idempotency_key!r} already used with a different spec"
                        )
                    return existing, False
            job_id = f"gpujob-{uuid4().hex[:16]}"
            input_ref = (
                f"gpu-jobs/{self.deployment_id}/{job_id}/input.tar.gz"
                if spec.has_input_archive
                else ""
            )
            output_ref = f"gpu-jobs/{self.deployment_id}/{job_id}/output.tar.gz"
            record = GpuJobRecord(
                job_id=job_id,
                deployment_id=self.deployment_id,
                pool_name=spec.pool_name,
                caller_sandbox_id=spec.caller_sandbox_id,
                caller_sandbox_generation=spec.caller_sandbox_generation,
                idempotency_key=spec.idempotency_key,
                request_digest=digest,
                gpu=spec.gpu,
                image=spec.image,
                command=spec.command,
                workdir=spec.workdir,
                env=dict(spec.env),
                allow_egress=spec.allow_egress,
                timeout_seconds=spec.timeout_seconds,
                input_archive_ref=input_ref,
                output_archive_ref=output_ref,
                output_paths=spec.output_paths,
                state="queued",
                attempt=0,
                max_attempts=spec.max_attempts,
                worker_id="",
                lease_token="",
                lease_expires_at=None,
                exit_code=None,
                stdout_tail="",
                error="",
                output_uploaded=False,
                created_at=now,
                updated_at=now,
            )
            self._jobs[job_id] = record
            self._events[job_id] = []
            if spec.idempotency_key:
                self._idempotency[(spec.caller_sandbox_id, spec.idempotency_key)] = job_id
            return record, True

    def get(self, job_id: str) -> GpuJobRecord | None:
        with self._lock:
            return self._jobs.get(job_id)

    def claim(
        self,
        worker_id: str,
        *,
        pool_name: str = "",
        gpu_model: str = "",
        gpu_count: int = 1,
        gpu_vram_mb: int = 0,
        lease_seconds: int = DEFAULT_GPU_JOB_LEASE_SECONDS,
        now: datetime,
    ) -> GpuJobRecord | None:
        with self._lock:
            candidates = sorted(
                (job for job in self._jobs.values() if job.state == "queued"),
                key=lambda item: (item.created_at, item.job_id),
            )
            for job in candidates:
                if not worker_matches_gpu_job(
                    job,
                    pool_name=pool_name,
                    gpu_model=gpu_model,
                    gpu_count=gpu_count,
                    gpu_vram_mb=gpu_vram_mb,
                ):
                    continue
                leased = replace(
                    job,
                    state="leased",
                    attempt=job.attempt + 1,
                    worker_id=worker_id,
                    lease_token=uuid4().hex,
                    lease_expires_at=now + timedelta(seconds=lease_seconds),
                    started_at=job.started_at or now,
                    updated_at=now,
                )
                self._jobs[job.job_id] = leased
                return leased
            return None

    def heartbeat(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        lease_seconds: int = DEFAULT_GPU_JOB_LEASE_SECONDS,
        now: datetime,
    ) -> GpuJobRecord:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
            if (
                job.state != "leased"
                or job.worker_id != worker_id
                or job.lease_token != lease_token
            ):
                raise GpuJobLeaseError("gpu job lease is no longer held by this worker")
            updated = replace(
                job,
                lease_expires_at=now + timedelta(seconds=lease_seconds),
                updated_at=now,
            )
            self._jobs[job_id] = updated
            return updated

    def append_event(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        stream: str,
        data: str,
        now: datetime,
    ) -> GpuJobEvent:
        if stream not in {"stdout", "stderr", "status"}:
            raise ValueError(f"invalid event stream {stream!r}")
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
            if (
                job.state != "leased"
                or job.worker_id != worker_id
                or job.lease_token != lease_token
            ):
                raise GpuJobLeaseError("gpu job lease is no longer held by this worker")
            events = self._events[job_id]
            ev = GpuJobEvent(seq=len(events) + 1, stream=stream, data=data, created_at=now)
            events.append(ev)
            self._jobs[job_id] = replace(job, updated_at=now)
            return ev

    def events(self, job_id: str, *, after: int = 0) -> list[GpuJobEvent]:
        with self._lock:
            if job_id not in self._jobs:
                raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
            return [ev for ev in self._events[job_id] if ev.seq > after]

    def commit(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        status: str,
        exit_code: int | None,
        stdout_tail: str = "",
        error: str = "",
        output_uploaded: bool = False,
        now: datetime,
    ) -> GpuJobRecord:
        if status not in {"succeeded", "failed", "timed_out"}:
            raise ValueError(f"invalid terminal gpu job status {status!r}")
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
            if (
                job.state != "leased"
                or job.worker_id != worker_id
                or job.lease_token != lease_token
            ):
                raise GpuJobLeaseError("gpu job lease is no longer held by this worker")
            finished = replace(
                job,
                state=status,
                exit_code=exit_code,
                stdout_tail=stdout_tail[-65536:],
                error=error[:4096],
                output_uploaded=bool(output_uploaded),
                lease_token="",
                lease_expires_at=None,
                updated_at=now,
                completed_at=now,
            )
            self._jobs[job_id] = finished
            return finished

    def cancel(self, job_id: str, *, now: datetime) -> tuple[GpuJobRecord, bool]:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
            if job.is_terminal:
                return job, False
            cancelled = replace(
                job,
                state="cancelled",
                lease_token="",
                lease_expires_at=None,
                error="cancelled by caller",
                updated_at=now,
                completed_at=now,
            )
            self._jobs[job_id] = cancelled
            return cancelled, True

    def reap_expired_leases(self, *, now: datetime) -> tuple[list[GpuJobRecord], list[GpuJobRecord]]:
        """Requeue expired leases with attempts left; time out exhausted jobs."""

        requeued: list[GpuJobRecord] = []
        timed_out: list[GpuJobRecord] = []
        with self._lock:
            for job_id, job in list(self._jobs.items()):
                if (
                    job.state != "leased"
                    or job.lease_expires_at is None
                    or job.lease_expires_at > now
                ):
                    continue
                if job.attempt < job.max_attempts:
                    updated = replace(
                        job,
                        state="queued",
                        worker_id="",
                        lease_token="",
                        lease_expires_at=None,
                        updated_at=now,
                    )
                    self._jobs[job_id] = updated
                    requeued.append(updated)
                else:
                    expired = replace(
                        job,
                        state="timed_out",
                        worker_id="",
                        lease_token="",
                        lease_expires_at=None,
                        error="worker lease expired after max attempts",
                        updated_at=now,
                        completed_at=now,
                    )
                    self._jobs[job_id] = expired
                    timed_out.append(expired)
        return requeued, timed_out

    def queued_job_snapshots(self) -> list[dict[str, Any]]:
        """Return lightweight queued-job dicts consumed by ``gpu_job_queue_demand``."""

        with self._lock:
            return [
                {
                    "job_id": job.job_id,
                    "pool": job.pool_name,
                    "gpu": job.gpu,
                    "created_at": job.created_at.isoformat(),
                }
                for job in self._jobs.values()
                if job.state == "queued"
            ]

    def pool_queue_depth(self, pool_name: str, *, now: datetime) -> tuple[int, int]:
        """Return ``(active_waiting_count, oldest_age_seconds)`` for one pool."""

        with self._lock:
            queued = [
                job
                for job in self._jobs.values()
                if job.state == "queued"
                and (not pool_name or job.pool_name in ("", pool_name))
            ]
        if not queued:
            return 0, 0
        oldest = min(job.created_at for job in queued)
        age = max(0, int((now - oldest).total_seconds()))
        return len(queued), age


class GpuJobStore(Protocol):
    def submit(self, spec: GpuJobSpec, *, now: datetime) -> tuple[GpuJobRecord, bool]: ...
    def get(self, job_id: str) -> GpuJobRecord | None: ...
    def claim(
        self,
        worker_id: str,
        *,
        pool_name: str = "",
        gpu_model: str = "",
        gpu_count: int = 1,
        gpu_vram_mb: int = 0,
        lease_seconds: int = DEFAULT_GPU_JOB_LEASE_SECONDS,
        now: datetime,
    ) -> GpuJobRecord | None: ...
    def heartbeat(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        lease_seconds: int = DEFAULT_GPU_JOB_LEASE_SECONDS,
        now: datetime,
    ) -> GpuJobRecord: ...
    def append_event(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        stream: str,
        data: str,
        now: datetime,
    ) -> GpuJobEvent: ...
    def events(self, job_id: str, *, after: int = 0) -> list[GpuJobEvent]: ...
    def commit(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        status: str,
        exit_code: int | None,
        stdout_tail: str = "",
        error: str = "",
        output_uploaded: bool = False,
        now: datetime,
    ) -> GpuJobRecord: ...
    def cancel(self, job_id: str, *, now: datetime) -> tuple[GpuJobRecord, bool]: ...
    def reap_expired_leases(self, *, now: datetime) -> tuple[list[GpuJobRecord], list[GpuJobRecord]]: ...
    def queued_job_snapshots(self) -> list[dict[str, Any]]: ...
    def pool_queue_depth(self, pool_name: str, *, now: datetime) -> tuple[int, int]: ...


def _record_from_pg_row(row: Mapping[str, Any]) -> GpuJobRecord:
    cmd = row["command_json"]
    if isinstance(cmd, str):
        cmd = json.loads(cmd)
    env = row["env_json"]
    if isinstance(env, str):
        env = json.loads(env)
    outputs = row["output_paths_json"]
    if isinstance(outputs, str):
        outputs = json.loads(outputs)
    return GpuJobRecord(
        job_id=str(row["job_id"]),
        deployment_id=str(row["deployment_id"]),
        pool_name=str(row["pool_name"] or ""),
        caller_sandbox_id=str(row["caller_sandbox_id"] or ""),
        caller_sandbox_generation=int(row["caller_sandbox_generation"] or 0),
        idempotency_key=str(row["idempotency_key"] or ""),
        request_digest=str(row["request_digest"]),
        gpu=GpuSpec(
            count=int(row["gpu_count"]),
            model=str(row["gpu_model"] or ""),
            min_vram_mb=int(row["min_vram_mb"] or 0),
        ),
        image=str(row["image"] or ""),
        command=tuple(str(part) for part in cmd),
        workdir=str(row["workdir"] or "/workspace"),
        env={str(k): str(v) for k, v in dict(env or {}).items()},
        allow_egress=bool(row["allow_egress"]),
        timeout_seconds=int(row["timeout_seconds"]),
        input_archive_ref=str(row["input_archive_ref"] or ""),
        output_archive_ref=str(row["output_archive_ref"] or ""),
        output_paths=tuple(str(item) for item in (outputs or ())),
        state=str(row["state"]),
        attempt=int(row["attempt"]),
        max_attempts=int(row["max_attempts"]),
        worker_id=str(row["worker_id"] or ""),
        lease_token=str(row["lease_token"] or ""),
        lease_expires_at=row["lease_expires_at"],
        exit_code=row["exit_code"],
        stdout_tail=str(row["stdout_tail"] or ""),
        error=str(row["error"] or ""),
        output_uploaded=bool(row["output_uploaded"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        started_at=row["started_at"],
        completed_at=row["completed_at"],
    )


class PostgresGpuJobStore:
    """Durable PostgreSQL-backed GPU job queue using ``FOR UPDATE SKIP LOCKED``."""

    def __init__(
        self,
        conninfo: str,
        *,
        deployment_id: str,
        schema: str = "public",
        max_connections: int = 8,
    ) -> None:
        from psycopg import sql
        from psycopg.rows import dict_row
        from psycopg_pool import ConnectionPool

        self.deployment_id = deployment_id
        self.schema = schema
        self._sql = sql
        self._pool = ConnectionPool(
            conninfo,
            min_size=1,
            max_size=max(2, int(max_connections)),
            kwargs={"row_factory": dict_row},
            open=True,
        )
        self._ensure_schema()

    def close(self) -> None:
        self._pool.close()

    def _set_search_path(self, conn: Any) -> None:
        conn.execute(
            self._sql.SQL("SET search_path TO {}").format(
                self._sql.Identifier(self.schema)
            )
        )

    def _ensure_schema(self) -> None:
        schema_sql = GPU_JOBS_SCHEMA_PATH.read_text(encoding="utf-8")
        with self._pool.connection() as conn:
            with conn.transaction():
                conn.execute(
                    self._sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                        self._sql.Identifier(self.schema)
                    )
                )
                self._set_search_path(conn)
                conn.execute(schema_sql)

    def submit(self, spec: GpuJobSpec, *, now: datetime) -> tuple[GpuJobRecord, bool]:
        digest = spec.digest()
        job_id = f"gpujob-{uuid4().hex[:16]}"
        input_ref = (
            f"gpu-jobs/{self.deployment_id}/{job_id}/input.tar.gz"
            if spec.has_input_archive
            else ""
        )
        output_ref = f"gpu-jobs/{self.deployment_id}/{job_id}/output.tar.gz"
        with self._pool.connection() as conn:
            with conn.transaction():
                self._set_search_path(conn)
                if spec.idempotency_key:
                    existing = conn.execute(
                        """
                        SELECT * FROM gpu_jobs
                        WHERE deployment_id = %s
                          AND caller_sandbox_id = %s
                          AND idempotency_key = %s
                        """,
                        (self.deployment_id, spec.caller_sandbox_id, spec.idempotency_key),
                    ).fetchone()
                    if existing is not None:
                        rec = _record_from_pg_row(existing)
                        if rec.request_digest != digest:
                            raise GpuJobConflictError(
                                f"idempotency_key {spec.idempotency_key!r} already used with a different spec"
                            )
                        return rec, False
                row = conn.execute(
                    """
                    INSERT INTO gpu_jobs (
                        deployment_id, job_id, pool_name, caller_sandbox_id,
                        caller_sandbox_generation, idempotency_key, request_digest,
                        gpu_model, gpu_count, min_vram_mb, image, command_json,
                        workdir, env_json, allow_egress, timeout_seconds,
                        input_archive_ref, output_archive_ref, output_paths_json,
                        state, attempt, max_attempts, created_at, updated_at
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb,
                        %s, %s::jsonb, %s, %s, %s, %s, %s::jsonb,
                        'queued', 0, %s, %s, %s
                    )
                    RETURNING *
                    """,
                    (
                        self.deployment_id,
                        job_id,
                        spec.pool_name,
                        spec.caller_sandbox_id,
                        spec.caller_sandbox_generation,
                        spec.idempotency_key or None,
                        digest,
                        spec.gpu.model,
                        spec.gpu.count,
                        spec.gpu.min_vram_mb,
                        spec.image,
                        json.dumps(list(spec.command)),
                        spec.workdir,
                        json.dumps(dict(spec.env)),
                        spec.allow_egress,
                        spec.timeout_seconds,
                        input_ref,
                        output_ref,
                        json.dumps(list(spec.output_paths)),
                        spec.max_attempts,
                        now,
                        now,
                    ),
                ).fetchone()
        return _record_from_pg_row(row), True

    def get(self, job_id: str) -> GpuJobRecord | None:
        with self._pool.connection() as conn:
            self._set_search_path(conn)
            row = conn.execute(
                "SELECT * FROM gpu_jobs WHERE deployment_id = %s AND job_id = %s",
                (self.deployment_id, job_id),
            ).fetchone()
        return _record_from_pg_row(row) if row is not None else None

    def claim(
        self,
        worker_id: str,
        *,
        pool_name: str = "",
        gpu_model: str = "",
        gpu_count: int = 1,
        gpu_vram_mb: int = 0,
        lease_seconds: int = DEFAULT_GPU_JOB_LEASE_SECONDS,
        now: datetime,
    ) -> GpuJobRecord | None:
        lease_token = uuid4().hex
        lease_until = now + timedelta(seconds=lease_seconds)
        with self._pool.connection() as conn:
            with conn.transaction():
                self._set_search_path(conn)
                row = conn.execute(
                    """
                    SELECT * FROM gpu_jobs
                    WHERE deployment_id = %s
                      AND state = 'queued'
                      AND (pool_name = '' OR pool_name = %s)
                      AND (gpu_model = '' OR LOWER(gpu_model) = LOWER(%s))
                      AND gpu_count <= %s
                      AND min_vram_mb <= %s
                    ORDER BY created_at ASC, job_id ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """,
                    (self.deployment_id, pool_name, gpu_model, gpu_count, gpu_vram_mb),
                ).fetchone()
                if row is None:
                    return None
                updated = conn.execute(
                    """
                    UPDATE gpu_jobs
                    SET state = 'leased',
                        attempt = attempt + 1,
                        worker_id = %s,
                        lease_token = %s,
                        lease_expires_at = %s,
                        started_at = COALESCE(started_at, %s),
                        updated_at = %s
                    WHERE deployment_id = %s AND job_id = %s
                    RETURNING *
                    """,
                    (
                        worker_id,
                        lease_token,
                        lease_until,
                        now,
                        now,
                        self.deployment_id,
                        row["job_id"],
                    ),
                ).fetchone()
        return _record_from_pg_row(updated)

    def heartbeat(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        lease_seconds: int = DEFAULT_GPU_JOB_LEASE_SECONDS,
        now: datetime,
    ) -> GpuJobRecord:
        lease_until = now + timedelta(seconds=lease_seconds)
        with self._pool.connection() as conn:
            with conn.transaction():
                self._set_search_path(conn)
                row = conn.execute(
                    """
                    UPDATE gpu_jobs
                    SET lease_expires_at = %s, updated_at = %s
                    WHERE deployment_id = %s AND job_id = %s
                      AND state = 'leased' AND worker_id = %s AND lease_token = %s
                    RETURNING *
                    """,
                    (lease_until, now, self.deployment_id, job_id, worker_id, lease_token),
                ).fetchone()
                if row is None:
                    exists = conn.execute(
                        "SELECT 1 FROM gpu_jobs WHERE deployment_id = %s AND job_id = %s",
                        (self.deployment_id, job_id),
                    ).fetchone()
                    if exists is None:
                        raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
                    raise GpuJobLeaseError("gpu job lease is no longer held by this worker")
        return _record_from_pg_row(row)

    def append_event(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        stream: str,
        data: str,
        now: datetime,
    ) -> GpuJobEvent:
        if stream not in {"stdout", "stderr", "status"}:
            raise ValueError(f"invalid event stream {stream!r}")
        with self._pool.connection() as conn:
            with conn.transaction():
                self._set_search_path(conn)
                row = conn.execute(
                    """
                    SELECT state, worker_id, lease_token FROM gpu_jobs
                    WHERE deployment_id = %s AND job_id = %s
                    FOR UPDATE
                    """,
                    (self.deployment_id, job_id),
                ).fetchone()
                if row is None:
                    raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
                if (
                    row["state"] != "leased"
                    or row["worker_id"] != worker_id
                    or row["lease_token"] != lease_token
                ):
                    raise GpuJobLeaseError("gpu job lease is no longer held by this worker")
                seq_row = conn.execute(
                    """
                    SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq
                    FROM gpu_job_events
                    WHERE deployment_id = %s AND job_id = %s
                    """,
                    (self.deployment_id, job_id),
                ).fetchone()
                seq = int(seq_row["next_seq"])
                conn.execute(
                    """
                    INSERT INTO gpu_job_events (deployment_id, job_id, seq, stream, data, created_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (self.deployment_id, job_id, seq, stream, data, now),
                )
                conn.execute(
                    "UPDATE gpu_jobs SET updated_at = %s WHERE deployment_id = %s AND job_id = %s",
                    (now, self.deployment_id, job_id),
                )
        return GpuJobEvent(seq=seq, stream=stream, data=data, created_at=now)

    def events(self, job_id: str, *, after: int = 0) -> list[GpuJobEvent]:
        with self._pool.connection() as conn:
            self._set_search_path(conn)
            exists = conn.execute(
                "SELECT 1 FROM gpu_jobs WHERE deployment_id = %s AND job_id = %s",
                (self.deployment_id, job_id),
            ).fetchone()
            if exists is None:
                raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
            rows = conn.execute(
                """
                SELECT seq, stream, data, created_at
                FROM gpu_job_events
                WHERE deployment_id = %s AND job_id = %s AND seq > %s
                ORDER BY seq ASC
                """,
                (self.deployment_id, job_id, after),
            ).fetchall()
        return [
            GpuJobEvent(
                seq=int(r["seq"]),
                stream=str(r["stream"]),
                data=str(r["data"]),
                created_at=r["created_at"],
            )
            for r in rows
        ]

    def commit(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        status: str,
        exit_code: int | None,
        stdout_tail: str = "",
        error: str = "",
        output_uploaded: bool = False,
        now: datetime,
    ) -> GpuJobRecord:
        if status not in {"succeeded", "failed", "timed_out"}:
            raise ValueError(f"invalid terminal gpu job status {status!r}")
        with self._pool.connection() as conn:
            with conn.transaction():
                self._set_search_path(conn)
                row = conn.execute(
                    """
                    UPDATE gpu_jobs
                    SET state = %s,
                        exit_code = %s,
                        stdout_tail = %s,
                        error = %s,
                        output_uploaded = %s,
                        lease_token = '',
                        lease_expires_at = NULL,
                        updated_at = %s,
                        completed_at = %s
                    WHERE deployment_id = %s AND job_id = %s
                      AND state = 'leased' AND worker_id = %s AND lease_token = %s
                    RETURNING *
                    """,
                    (
                        status,
                        exit_code,
                        stdout_tail[-65536:],
                        error[:4096],
                        bool(output_uploaded),
                        now,
                        now,
                        self.deployment_id,
                        job_id,
                        worker_id,
                        lease_token,
                    ),
                ).fetchone()
                if row is None:
                    exists = conn.execute(
                        "SELECT 1 FROM gpu_jobs WHERE deployment_id = %s AND job_id = %s",
                        (self.deployment_id, job_id),
                    ).fetchone()
                    if exists is None:
                        raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
                    raise GpuJobLeaseError("gpu job lease is no longer held by this worker")
        return _record_from_pg_row(row)

    def cancel(self, job_id: str, *, now: datetime) -> tuple[GpuJobRecord, bool]:
        with self._pool.connection() as conn:
            with conn.transaction():
                self._set_search_path(conn)
                row = conn.execute(
                    "SELECT * FROM gpu_jobs WHERE deployment_id = %s AND job_id = %s FOR UPDATE",
                    (self.deployment_id, job_id),
                ).fetchone()
                if row is None:
                    raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
                rec = _record_from_pg_row(row)
                if rec.is_terminal:
                    return rec, False
                updated = conn.execute(
                    """
                    UPDATE gpu_jobs
                    SET state = 'cancelled',
                        lease_token = '',
                        lease_expires_at = NULL,
                        error = 'cancelled by caller',
                        updated_at = %s,
                        completed_at = %s
                    WHERE deployment_id = %s AND job_id = %s
                    RETURNING *
                    """,
                    (now, now, self.deployment_id, job_id),
                ).fetchone()
        return _record_from_pg_row(updated), True

    def reap_expired_leases(self, *, now: datetime) -> tuple[list[GpuJobRecord], list[GpuJobRecord]]:
        with self._pool.connection() as conn:
            with conn.transaction():
                self._set_search_path(conn)
                requeued_rows = conn.execute(
                    """
                    UPDATE gpu_jobs
                    SET state = 'queued',
                        worker_id = '',
                        lease_token = '',
                        lease_expires_at = NULL,
                        updated_at = %s
                    WHERE deployment_id = %s
                      AND state = 'leased'
                      AND lease_expires_at <= %s
                      AND attempt < max_attempts
                    RETURNING *
                    """,
                    (now, self.deployment_id, now),
                ).fetchall()
                timed_out_rows = conn.execute(
                    """
                    UPDATE gpu_jobs
                    SET state = 'timed_out',
                        worker_id = '',
                        lease_token = '',
                        lease_expires_at = NULL,
                        error = 'worker lease expired after max attempts',
                        updated_at = %s,
                        completed_at = %s
                    WHERE deployment_id = %s
                      AND state = 'leased'
                      AND lease_expires_at <= %s
                      AND attempt >= max_attempts
                    RETURNING *
                    """,
                    (now, now, self.deployment_id, now),
                ).fetchall()
        return (
            [_record_from_pg_row(r) for r in requeued_rows],
            [_record_from_pg_row(r) for r in timed_out_rows],
        )

    def queued_job_snapshots(self) -> list[dict[str, Any]]:
        with self._pool.connection() as conn:
            self._set_search_path(conn)
            rows = conn.execute(
                """
                SELECT job_id, pool_name, gpu_model, gpu_count, min_vram_mb, created_at
                FROM gpu_jobs
                WHERE deployment_id = %s AND state = 'queued'
                ORDER BY created_at ASC
                """,
                (self.deployment_id,),
            ).fetchall()
        return [
            {
                "job_id": str(r["job_id"]),
                "pool": str(r["pool_name"] or ""),
                "gpu": GpuSpec(
                    count=int(r["gpu_count"]),
                    model=str(r["gpu_model"] or ""),
                    min_vram_mb=int(r["min_vram_mb"] or 0),
                ),
                "created_at": r["created_at"].isoformat(),
            }
            for r in rows
        ]

    def pool_queue_depth(self, pool_name: str, *, now: datetime) -> tuple[int, int]:
        with self._pool.connection() as conn:
            self._set_search_path(conn)
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt, MIN(created_at) AS oldest
                FROM gpu_jobs
                WHERE deployment_id = %s
                  AND state = 'queued'
                  AND (%s = '' OR pool_name = '' OR pool_name = %s)
                """,
                (self.deployment_id, pool_name, pool_name),
            ).fetchone()
        cnt = int(row["cnt"] or 0)
        if cnt == 0 or row["oldest"] is None:
            return 0, 0
        age = max(0, int((now - row["oldest"]).total_seconds()))
        return cnt, age


class GpuJobService:
    """High-level coordinator adding URL signing and CPU-sandbox park/wake hooks."""

    def __init__(
        self,
        store: GpuJobStore,
        *,
        signer: ArtifactUrlSigner | None = None,
        lease_seconds: int = DEFAULT_GPU_JOB_LEASE_SECONDS,
        accepted_notifier: Callable[[GpuJobRecord], None] | None = None,
        result_notifier: Callable[[GpuJobRecord], None] | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.store = store
        self.signer = signer
        self.lease_seconds = max(5, int(lease_seconds))
        self.accepted_notifier = accepted_notifier
        self.result_notifier = result_notifier
        self._clock = clock

    def submit(
        self,
        spec: GpuJobSpec,
        *,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        ts = now or self._clock()
        record, created = self.store.submit(spec, now=ts)
        if created and self.accepted_notifier is not None and record.caller_sandbox_id:
            self.accepted_notifier(record)
        upload_url = (
            self.signer.sign_upload(record.input_archive_ref)
            if self.signer is not None and record.input_archive_ref
            else ""
        )
        return record.to_public_dict(input_upload_url=upload_url)

    def get(self, job_id: str) -> dict[str, Any]:
        record = self.store.get(job_id)
        if record is None:
            raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
        download_url = (
            self.signer.sign_download(record.output_archive_ref)
            if self.signer is not None and record.output_uploaded and record.output_archive_ref
            else ""
        )
        return record.to_public_dict(output_download_url=download_url)

    def claim(
        self,
        worker_id: str,
        *,
        pool_name: str = "",
        gpu_model: str = "",
        gpu_count: int = 1,
        gpu_vram_mb: int = 0,
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        ts = now or self._clock()
        record = self.store.claim(
            worker_id,
            pool_name=pool_name,
            gpu_model=gpu_model,
            gpu_count=gpu_count,
            gpu_vram_mb=gpu_vram_mb,
            lease_seconds=self.lease_seconds,
            now=ts,
        )
        if record is None:
            return None
        input_url = (
            self.signer.sign_download(record.input_archive_ref)
            if self.signer is not None and record.input_archive_ref
            else ""
        )
        output_url = (
            self.signer.sign_upload(record.output_archive_ref)
            if self.signer is not None and record.output_archive_ref
            else ""
        )
        return record.to_worker_claim_dict(
            input_download_url=input_url,
            output_upload_url=output_url,
        )

    def heartbeat(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        ts = now or self._clock()
        record = self.store.heartbeat(
            job_id,
            worker_id=worker_id,
            lease_token=lease_token,
            lease_seconds=self.lease_seconds,
            now=ts,
        )
        return record.to_public_dict()

    def append_event(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        stream: str,
        data: str,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        ts = now or self._clock()
        event = self.store.append_event(
            job_id,
            worker_id=worker_id,
            lease_token=lease_token,
            stream=stream,
            data=data,
            now=ts,
        )
        return event.to_dict()

    def events(self, job_id: str, *, after: int = 0) -> list[dict[str, Any]]:
        return [ev.to_dict() for ev in self.store.events(job_id, after=after)]

    def commit(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: str,
        status: str,
        exit_code: int | None,
        stdout_tail: str = "",
        error: str = "",
        output_uploaded: bool = False,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        ts = now or self._clock()
        record = self.store.commit(
            job_id,
            worker_id=worker_id,
            lease_token=lease_token,
            status=status,
            exit_code=exit_code,
            stdout_tail=stdout_tail,
            error=error,
            output_uploaded=output_uploaded,
            now=ts,
        )
        if self.result_notifier is not None and record.caller_sandbox_id:
            self.result_notifier(record)
        download_url = (
            self.signer.sign_download(record.output_archive_ref)
            if self.signer is not None and record.output_uploaded and record.output_archive_ref
            else ""
        )
        return record.to_public_dict(output_download_url=download_url)

    def cancel(self, job_id: str, *, now: datetime | None = None) -> dict[str, Any]:
        ts = now or self._clock()
        record, transitioned = self.store.cancel(job_id, now=ts)
        if transitioned and self.result_notifier is not None and record.caller_sandbox_id:
            self.result_notifier(record)
        return record.to_public_dict()

    def reap_expired_leases(
        self,
        *,
        now: datetime | None = None,
    ) -> tuple[int, int]:
        ts = now or self._clock()
        requeued, timed_out = self.store.reap_expired_leases(now=ts)
        if self.result_notifier is not None:
            for record in timed_out:
                if record.caller_sandbox_id:
                    self.result_notifier(record)
        return len(requeued), len(timed_out)

    def queued_job_snapshots(self) -> list[dict[str, Any]]:
        return self.store.queued_job_snapshots()

    def pool_queue_depth(
        self,
        pool_name: str,
        *,
        now: datetime | None = None,
    ) -> tuple[int, int]:
        return self.store.pool_queue_depth(pool_name, now=now or self._clock())
