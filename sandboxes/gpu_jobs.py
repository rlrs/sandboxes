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

from dataclasses import dataclass, field, fields
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
from typing import Annotated, Any, Callable, Mapping, Protocol
from uuid import uuid4

from pydantic import AfterValidator, ConfigDict, Field, StrictBool, StrictInt, StrictStr
from pydantic.dataclasses import dataclass as pydantic_dataclass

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


_StrTuple = Annotated[list[StrictStr] | tuple[StrictStr, ...], AfterValidator(tuple)]
_CleanStr = Annotated[StrictStr, AfterValidator(str.strip)]


@pydantic_dataclass(frozen=True, config=ConfigDict(extra="ignore", arbitrary_types_allowed=True))
class GpuJobSpec:
    """Client submission specification for one serverless GPU job."""

    command: _StrTuple
    gpu: GpuSpec = field(default_factory=GpuSpec)
    pool_name: _CleanStr = ""
    image: _CleanStr = ""
    workdir: _CleanStr = "/workspace"
    env: dict[StrictStr, StrictStr] = field(default_factory=dict)
    allow_egress: StrictBool = False
    timeout_seconds: StrictInt = Field(default=DEFAULT_GPU_JOB_TIMEOUT_SECONDS, ge=1, le=MAX_GPU_JOB_TIMEOUT_SECONDS)
    output_paths: _StrTuple = ()
    has_input_archive: StrictBool = False
    max_attempts: StrictInt = Field(default=DEFAULT_GPU_JOB_MAX_ATTEMPTS, ge=1, le=10)
    caller_sandbox_id: _CleanStr = ""
    caller_sandbox_generation: StrictInt = 0
    idempotency_key: _CleanStr = ""

    def __post_init__(self) -> None:
        if not self.command or any(not part for part in self.command):
            raise ValueError("gpu job command must be a non-empty list of strings")
        if any(not item.strip() for item in self.output_paths):
            raise ValueError("output_paths must be a list of non-empty strings")
        if not self.workdir or not self.workdir.startswith("/"):
            raise ValueError("workdir must be an absolute path")

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "GpuJobSpec":
        if not isinstance(raw, Mapping):
            raise ValueError("gpu job payload must be a JSON object")
        cleaned = {k: v for k, v in raw.items() if v is not None}
        if "pool" in cleaned and "pool_name" not in cleaned:
            cleaned["pool_name"] = cleaned.pop("pool")
        if "gpu" in cleaned:
            cleaned["gpu"] = GpuSpec.from_dict(cleaned["gpu"]) if isinstance(cleaned["gpu"], Mapping) else GpuSpec()
        if "output_paths" in cleaned and isinstance(cleaned["output_paths"], list):
            cleaned["output_paths"] = [s.strip() if isinstance(s, str) else s for s in cleaned["output_paths"]]
        return cls(**cleaned)

    def digest(self) -> str:
        # Retry policy and caller identity are independent of the command's identity.
        payload = _command_payload(self) | {
            "gpu": self.gpu.to_dict(), "pool_name": self.pool_name, "env": self.env,
            "has_input_archive": self.has_input_archive,
        }
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _command_payload(job):
    """Fields shared by the submission fingerprint, public status and worker claim."""
    return {
        "command": list(job.command), "image": job.image, "workdir": job.workdir,
        "allow_egress": job.allow_egress, "timeout_seconds": job.timeout_seconds,
        "output_paths": list(job.output_paths),
    }


@dataclass(frozen=True)
class GpuJobEvent:
    seq: int
    stream: str
    data: str
    created_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {**vars(self), "created_at": self.created_at.isoformat()}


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

    def to_public_dict(self, *, input_upload_url="", output_download_url="") -> dict[str, Any]:
        # Explicit allowlist keeps worker credentials, environment and caller details private.
        payload = _command_payload(self) | {
            "job_id": self.job_id, "pool": self.pool_name, "state": self.state, "gpu": self.gpu.to_dict(),
            "attempt": self.attempt, "max_attempts": self.max_attempts, "worker_id": self.worker_id,
            "exit_code": self.exit_code, "stdout_tail": self.stdout_tail, "error": self.error,
            "output_uploaded": self.output_uploaded,
        }
        for key in ("created_at", "updated_at", "started_at", "completed_at"):
            value = getattr(self, key)
            payload[key] = value.isoformat() if value else None
        if input_upload_url:
            payload["input_upload_url"] = input_upload_url
        if output_download_url:
            payload["output_download_url"] = output_download_url
        return payload

    def to_worker_claim_dict(self, *, input_download_url="", output_upload_url="") -> dict[str, Any]:
        return _command_payload(self) | {
            "job_id": self.job_id, "attempt": self.attempt, "lease_token": self.lease_token,
            "env": dict(self.env), "input_download_url": input_download_url,
            "output_upload_url": output_upload_url, "gpu_count": self.gpu.count,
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

    def _sign(self, object_ref: str, ttl_seconds: int, *, upload: bool) -> str:
        rel = object_ref.lstrip("/")
        if not rel or any(part in {"", ".", ".."} for part in rel.split("/")):
            raise ValueError(f"invalid artifact object_ref {object_ref!r}")
        params = {"Bucket": self.bucket, "Key": f"{self.prefix}/{rel}" if self.prefix else rel}
        if upload:
            params["ContentType"] = "application/gzip"
        return str(self._client.generate_presigned_url(
            "put_object" if upload else "get_object", Params=params,
            ExpiresIn=max(60, int(ttl_seconds)), HttpMethod="PUT" if upload else "GET",
        ))

    def sign_upload(self, object_ref: str, *, ttl_seconds: int = 3600) -> str:
        return self._sign(object_ref, ttl_seconds, upload=True)

    def sign_download(self, object_ref: str, *, ttl_seconds: int = 3600) -> str:
        return self._sign(object_ref, ttl_seconds, upload=False)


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


# psycopg decodes timestamps, booleans and JSONB. Only the structured columns
# and nullable idempotency key differ from the job record.
_JOB_COLUMNS = tuple(f.name for f in fields(GpuJobRecord)
                     if f.name not in {"gpu", "command", "env", "output_paths", "idempotency_key"})


def _gpu(row):
    return GpuSpec(count=row["gpu_count"], model=row["gpu_model"], min_vram_mb=row["min_vram_mb"])


def _record_from_pg_row(row: Mapping[str, Any]) -> GpuJobRecord:
    return GpuJobRecord(
        **{key: row[key] for key in _JOB_COLUMNS}, idempotency_key=row["idempotency_key"] or "",
        gpu=_gpu(row), command=tuple(row["command_json"]), env=row["env_json"],
        output_paths=tuple(row["output_paths_json"]),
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
        from .shared_control.pg_queue import SyncSchemaPool

        self.deployment_id = deployment_id
        self.schema = schema
        self._db = SyncSchemaPool(conninfo, schema=schema, max_connections=max_connections)
        self._db.ensure_schema(GPU_JOBS_SCHEMA_PATH)

    def close(self) -> None:
        self._db.close()

    def _raise_missing_or_lease_error(self, conn: Any, job_id: str) -> None:
        exists = conn.execute(
            "SELECT 1 FROM gpu_jobs WHERE deployment_id = %s AND job_id = %s",
            (self.deployment_id, job_id),
        ).fetchone()
        if exists is None:
            raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
        raise GpuJobLeaseError("gpu job lease is no longer held by this worker")

    def submit(self, spec: GpuJobSpec, *, now: datetime) -> tuple[GpuJobRecord, bool]:
        digest = spec.digest()
        job_id = f"gpujob-{uuid4().hex[:16]}"
        base = f"gpu-jobs/{self.deployment_id}/{job_id}"
        with self._db.transaction() as conn:
            # Let the unique index arbitrate simultaneous retries. Only the
            # winning transaction schedules the caller's acceptance hook.
            row = conn.execute(
                """
                INSERT INTO gpu_jobs (
                    deployment_id, job_id, pool_name, caller_sandbox_id, caller_sandbox_generation,
                    idempotency_key, request_digest, gpu_model, gpu_count, min_vram_mb,
                    image, command_json, workdir, env_json, allow_egress, timeout_seconds,
                    input_archive_ref, output_archive_ref, output_paths_json, state, max_attempts, created_at, updated_at
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s::jsonb, %s, %s::jsonb, %s, %s, %s, %s, %s::jsonb, 'queued', %s, %s, %s
                ) ON CONFLICT (deployment_id, caller_sandbox_id, idempotency_key)
                  WHERE idempotency_key IS NOT NULL AND idempotency_key <> '' DO NOTHING
                RETURNING *
                """,
                (self.deployment_id, job_id, spec.pool_name, spec.caller_sandbox_id, spec.caller_sandbox_generation,
                 spec.idempotency_key or None, digest, spec.gpu.model, spec.gpu.count, spec.gpu.min_vram_mb,
                 spec.image, json.dumps(spec.command), spec.workdir, json.dumps(spec.env), spec.allow_egress,
                 spec.timeout_seconds, f"{base}/input.tar.gz" if spec.has_input_archive else "", f"{base}/output.tar.gz",
                 json.dumps(spec.output_paths), spec.max_attempts, now, now),
            ).fetchone()
            created = row is not None
            if not created:
                row = conn.execute(
                    "SELECT * FROM gpu_jobs WHERE deployment_id = %s AND caller_sandbox_id = %s AND idempotency_key = %s",
                    (self.deployment_id, spec.caller_sandbox_id, spec.idempotency_key),
                ).fetchone()
                if row["request_digest"] != digest:
                    raise GpuJobConflictError(f"idempotency_key {spec.idempotency_key!r} already used with a different spec")
        return _record_from_pg_row(row), created

    def get(self, job_id: str) -> GpuJobRecord | None:
        with self._db.read() as conn:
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
        with self._db.transaction() as conn:
            updated = conn.execute(
                """
                WITH due AS (
                    SELECT deployment_id, job_id FROM gpu_jobs
                    WHERE deployment_id = %s
                      AND state = 'queued'
                      AND (pool_name = '' OR pool_name = %s)
                      AND (gpu_model = '' OR LOWER(gpu_model) = LOWER(%s))
                      AND gpu_count <= %s
                      AND min_vram_mb <= %s
                    ORDER BY created_at ASC, job_id ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE gpu_jobs j
                SET state = 'leased',
                    attempt = j.attempt + 1,
                    worker_id = %s,
                    lease_token = %s,
                    lease_expires_at = %s,
                    started_at = COALESCE(j.started_at, %s),
                    updated_at = %s
                FROM due
                WHERE (j.deployment_id, j.job_id) = (due.deployment_id, due.job_id)
                RETURNING j.*
                """,
                (self.deployment_id, pool_name, gpu_model, gpu_count, gpu_vram_mb,
                 worker_id, lease_token, lease_until, now, now),
            ).fetchone()
        return _record_from_pg_row(updated) if updated is not None else None

    def _update_leased(self, conn, job_id, worker_id, lease_token, changes, values, *, returning="*"):
        """Every worker write must match the current owner and attempt."""
        row = conn.execute(
            f"UPDATE gpu_jobs SET {changes} WHERE deployment_id = %s AND job_id = %s "
            f"AND state = 'leased' AND worker_id = %s AND lease_token = %s RETURNING {returning}",
            (*values, self.deployment_id, job_id, worker_id, lease_token),
        ).fetchone()
        if row is None:
            self._raise_missing_or_lease_error(conn, job_id)
        return row

    def heartbeat(self, job_id: str, *, worker_id: str, lease_token: str, now: datetime,
                  lease_seconds: int = DEFAULT_GPU_JOB_LEASE_SECONDS) -> GpuJobRecord:
        with self._db.transaction() as conn:
            row = self._update_leased(conn, job_id, worker_id, lease_token,
                                      "lease_expires_at = %s, updated_at = %s", (now + timedelta(seconds=lease_seconds), now))
        return _record_from_pg_row(row)

    def append_event(self, job_id: str, *, worker_id: str, lease_token: str, stream: str,
                     data: str, now: datetime) -> GpuJobEvent:
        if stream not in {"stdout", "stderr", "status"}:
            raise ValueError(f"invalid event stream {stream!r}")
        with self._db.transaction() as conn:
            # The job row serializes sequence allocation across concurrent appends.
            self._update_leased(conn, job_id, worker_id, lease_token, "updated_at = %s", (now,), returning="job_id")
            row = conn.execute(
                """
                INSERT INTO gpu_job_events (deployment_id, job_id, seq, stream, data, created_at)
                SELECT %s, %s, COALESCE(MAX(seq), 0) + 1, %s, %s, %s FROM gpu_job_events
                WHERE deployment_id = %s AND job_id = %s RETURNING seq, stream, data, created_at
                """, (self.deployment_id, job_id, stream, data, now, self.deployment_id, job_id),
            ).fetchone()
        return GpuJobEvent(**row)

    def events(self, job_id: str, *, after: int = 0) -> list[GpuJobEvent]:
        with self._db.read() as conn:
            if not conn.execute("SELECT 1 FROM gpu_jobs WHERE deployment_id = %s AND job_id = %s",
                                (self.deployment_id, job_id)).fetchone():
                raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
            rows = conn.execute(
                "SELECT seq, stream, data, created_at FROM gpu_job_events "
                "WHERE deployment_id = %s AND job_id = %s AND seq > %s ORDER BY seq",
                (self.deployment_id, job_id, after),
            ).fetchall()
        return [GpuJobEvent(**row) for row in rows]

    def commit(self, job_id: str, *, worker_id: str, lease_token: str, status: str, exit_code: int | None,
               stdout_tail: str = "", error: str = "", output_uploaded: bool = False, now: datetime) -> GpuJobRecord:
        if status not in {"succeeded", "failed", "timed_out"}:
            raise ValueError(f"invalid terminal gpu job status {status!r}")
        with self._db.transaction() as conn:
            row = self._update_leased(
                conn, job_id, worker_id, lease_token,
                "state = %s, exit_code = %s, stdout_tail = %s, error = %s, output_uploaded = %s, "
                "lease_token = '', lease_expires_at = NULL, updated_at = %s, completed_at = %s",
                (status, exit_code, stdout_tail[-65536:], error[:4096], bool(output_uploaded), now, now),
            )
        return _record_from_pg_row(row)

    def cancel(self, job_id: str, *, now: datetime) -> tuple[GpuJobRecord, bool]:
        with self._db.transaction() as conn:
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
        with self._db.transaction() as conn:
            rows = conn.execute(
                """
                UPDATE gpu_jobs SET worker_id = '', lease_token = '', lease_expires_at = NULL, updated_at = %s,
                    state = CASE WHEN attempt < max_attempts THEN 'queued' ELSE 'timed_out' END,
                    error = CASE WHEN attempt < max_attempts THEN error ELSE 'worker lease expired after max attempts' END,
                    completed_at = CASE WHEN attempt < max_attempts THEN completed_at ELSE %s END
                WHERE deployment_id = %s AND state = 'leased' AND lease_expires_at <= %s
                RETURNING *
                """, (now, now, self.deployment_id, now),
            ).fetchall()
        requeued, timed_out = [], []
        for row in rows:
            record = _record_from_pg_row(row)
            (timed_out if record.is_terminal else requeued).append(record)
        return requeued, timed_out

    def queued_job_snapshots(self) -> list[dict[str, Any]]:
        with self._db.read() as conn:
            rows = conn.execute(
                """
                SELECT job_id, pool_name, gpu_model, gpu_count, min_vram_mb, created_at
                FROM gpu_jobs
                WHERE deployment_id = %s AND state = 'queued'
                ORDER BY created_at ASC
                """,
                (self.deployment_id,),
            ).fetchall()
        return [{"job_id": row["job_id"], "pool": row["pool_name"], "gpu": _gpu(row),
                 "created_at": row["created_at"].isoformat()} for row in rows]

    def pool_queue_depth(self, pool_name: str, *, now: datetime) -> tuple[int, int]:
        with self._db.read() as conn:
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
        store: PostgresGpuJobStore,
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

    def _notify(self, callback, record):
        if callback is not None and record.caller_sandbox_id:
            callback(record)

    def _upload(self, ref):
        return self.signer.sign_upload(ref) if ref and self.signer else ""

    def _download(self, ref):
        return self.signer.sign_download(ref) if ref and self.signer else ""

    def _result(self, record):
        url = self._download(record.output_archive_ref) if record.output_uploaded else ""
        return record.to_public_dict(output_download_url=url)

    def submit(self, spec: GpuJobSpec, *, now: datetime | None = None) -> dict[str, Any]:
        record, created = self.store.submit(spec, now=now or self._clock())
        if created:
            self._notify(self.accepted_notifier, record)
        return record.to_public_dict(input_upload_url=self._upload(record.input_archive_ref))

    def get(self, job_id: str) -> dict[str, Any]:
        record = self.store.get(job_id)
        if record is None:
            raise GpuJobNotFoundError(f"gpu job {job_id!r} not found")
        return self._result(record)

    def claim(self, worker_id: str, *, pool_name: str = "", gpu_model: str = "", gpu_count: int = 1,
              gpu_vram_mb: int = 0, now: datetime | None = None) -> dict[str, Any] | None:
        record = self.store.claim(
            worker_id, pool_name=pool_name, gpu_model=gpu_model, gpu_count=gpu_count, gpu_vram_mb=gpu_vram_mb,
            lease_seconds=self.lease_seconds, now=now or self._clock(),
        )
        if record is None:
            return None
        return record.to_worker_claim_dict(input_download_url=self._download(record.input_archive_ref),
                                           output_upload_url=self._upload(record.output_archive_ref))

    def heartbeat(self, job_id: str, *, worker_id: str, lease_token: str, now=None) -> dict[str, Any]:
        return self.store.heartbeat(
            job_id, worker_id=worker_id, lease_token=lease_token, lease_seconds=self.lease_seconds, now=now or self._clock(),
        ).to_public_dict()

    def append_event(self, job_id: str, *, worker_id: str, lease_token: str, stream: str, data: str, now=None) -> dict[str, Any]:
        return self.store.append_event(
            job_id, worker_id=worker_id, lease_token=lease_token, stream=stream, data=data, now=now or self._clock(),
        ).to_dict()

    def events(self, job_id: str, *, after: int = 0) -> list[dict[str, Any]]:
        return [ev.to_dict() for ev in self.store.events(job_id, after=after)]

    def commit(self, job_id: str, *, worker_id: str, lease_token: str, status: str, exit_code: int | None,
               stdout_tail: str = "", error: str = "", output_uploaded: bool = False, now=None) -> dict[str, Any]:
        record = self.store.commit(
            job_id, worker_id=worker_id, lease_token=lease_token, status=status, exit_code=exit_code,
            stdout_tail=stdout_tail, error=error, output_uploaded=output_uploaded, now=now or self._clock(),
        )
        self._notify(self.result_notifier, record)
        return self._result(record)

    def cancel(self, job_id: str, *, now: datetime | None = None) -> dict[str, Any]:
        record, transitioned = self.store.cancel(job_id, now=now or self._clock())
        if transitioned:
            self._notify(self.result_notifier, record)
        return record.to_public_dict()

    def reap_expired_leases(self, *, now: datetime | None = None) -> tuple[int, int]:
        requeued, timed_out = self.store.reap_expired_leases(now=now or self._clock())
        for record in timed_out:
            self._notify(self.result_notifier, record)
        return len(requeued), len(timed_out)

    def queued_job_snapshots(self) -> list[dict[str, Any]]:
        return self.store.queued_job_snapshots()

    def pool_queue_depth(self, pool_name: str, *, now: datetime | None = None) -> tuple[int, int]:
        return self.store.pool_queue_depth(pool_name, now=now or self._clock())
