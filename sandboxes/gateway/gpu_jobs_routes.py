"""HTTP route dispatcher for serverless GPU jobs (/v1/gpu-jobs*)."""

from __future__ import annotations

from http import HTTPStatus
import json
from typing import Any, Callable
from urllib.parse import parse_qs, unquote

from ..gpu_jobs import (
    GpuJobConflictError,
    GpuJobError,
    GpuJobLeaseError,
    GpuJobNotFoundError,
    GpuJobService,
    GpuJobSpec,
)

GPU_JOBS_PREFIX = "/v1/gpu-jobs"


def _parse_int(raw: object, default: int = 0) -> int:
    if raw in (None, ""):
        return default
    if isinstance(raw, bool):
        raise ValueError("expected integer, got boolean")
    return int(raw)  # type: ignore[arg-type]


def dispatch_gpu_jobs_request(
    service: GpuJobService,
    method: str,
    path: str,
    query_string: str,
    read_json_body: Callable[[], dict[str, Any]],
) -> tuple[HTTPStatus, dict[str, Any] | None] | None:
    """Handle ``/v1/gpu-jobs*`` routes.

    Returns ``None`` if ``path`` does not belong to the GPU jobs API.
    Returns ``(HTTPStatus.NO_CONTENT, None)`` when ``:claim`` finds no queued job.
    """

    if path != GPU_JOBS_PREFIX and not path.startswith(GPU_JOBS_PREFIX + "/") and path != "/v1/gpu-jobs:claim":
        return None
    method = method.upper()
    try:
        if method == "POST" and path == GPU_JOBS_PREFIX:
            body = read_json_body()
            spec = GpuJobSpec.from_dict(body)
            return HTTPStatus.CREATED, service.submit(spec)

        if method == "POST" and path == "/v1/gpu-jobs:claim":
            body = read_json_body()
            worker_id = str(body.get("worker_id") or "").strip()
            if not worker_id:
                return HTTPStatus.BAD_REQUEST, {"error": "worker_id is required"}
            claimed = service.claim(
                worker_id,
                pool_name=str(body.get("pool") or body.get("pool_name") or "").strip(),
                gpu_model=str(body.get("gpu_model") or "").strip(),
                gpu_count=_parse_int(body.get("gpu_count"), 1),
                gpu_vram_mb=_parse_int(body.get("gpu_vram_mb"), 0),
            )
            if claimed is None:
                return HTTPStatus.NO_CONTENT, None
            return HTTPStatus.OK, {"job": claimed}

        if method == "GET" and path == "/v1/gpu-jobs/queue":
            return HTTPStatus.OK, {"queued_jobs": service.queued_job_snapshots()}

        if not path.startswith(GPU_JOBS_PREFIX + "/"):
            return HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method not allowed"}

        rest = path[len(GPU_JOBS_PREFIX) + 1 :]
        raw_parts = rest.split("/")
        if not raw_parts or any(not p for p in raw_parts):
            return HTTPStatus.NOT_FOUND, {"error": "not found"}
        parts = [unquote(p) for p in raw_parts]
        if any("/" in p for p in parts):
            return HTTPStatus.BAD_REQUEST, {"error": "invalid job id"}
        job_id = parts[0]

        if len(parts) == 1 and method == "GET":
            return HTTPStatus.OK, service.get(job_id)

        if len(parts) == 2:
            action = parts[1]
            if action == "events" and method == "GET":
                params = parse_qs(query_string)
                after = _parse_int((params.get("after") or ["0"])[0], 0)
                return HTTPStatus.OK, {
                    "job_id": job_id,
                    "events": service.events(job_id, after=after),
                }
            if action == "cancel" and method == "POST":
                return HTTPStatus.OK, service.cancel(job_id)
            if action == "heartbeat" and method == "POST":
                body = read_json_body()
                return HTTPStatus.OK, service.heartbeat(
                    job_id,
                    worker_id=str(body.get("worker_id") or "").strip(),
                    lease_token=str(body.get("lease_token") or "").strip(),
                )
            if action == "events" and method == "POST":
                body = read_json_body()
                ev = service.append_event(
                    job_id,
                    worker_id=str(body.get("worker_id") or "").strip(),
                    lease_token=str(body.get("lease_token") or "").strip(),
                    stream=str(body.get("stream") or "stdout").strip(),
                    data=str(body.get("data") or ""),
                )
                return HTTPStatus.OK, {"ok": True, "event": ev}
            if action == "commit" and method == "POST":
                body = read_json_body()
                raw_exit = body.get("exit_code")
                exit_code = None if raw_exit is None else _parse_int(raw_exit)
                return HTTPStatus.OK, service.commit(
                    job_id,
                    worker_id=str(body.get("worker_id") or "").strip(),
                    lease_token=str(body.get("lease_token") or "").strip(),
                    status=str(body.get("status") or "").strip(),
                    exit_code=exit_code,
                    stdout_tail=str(body.get("stdout_tail") or ""),
                    error=str(body.get("error") or ""),
                    output_uploaded=bool(body.get("output_uploaded", False)),
                )
        return HTTPStatus.NOT_FOUND, {"error": "not found"}
    except (ValueError, json.JSONDecodeError) as exc:
        return HTTPStatus.BAD_REQUEST, {"error": str(exc)}
    except GpuJobNotFoundError as exc:
        return HTTPStatus.NOT_FOUND, {"error": str(exc), "error_code": "gpu_job_not_found"}
    except GpuJobConflictError as exc:
        return HTTPStatus.CONFLICT, {"error": str(exc), "error_code": "gpu_job_conflict"}
    except GpuJobLeaseError as exc:
        return HTTPStatus.CONFLICT, {"error": str(exc), "error_code": "gpu_job_lease_mismatch"}
    except GpuJobError as exc:
        return HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)}
