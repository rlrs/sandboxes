"""Client CLI (``gpu-run``) for dispatching serverless GPU jobs from CPU sandboxes.

Runs inside an unprivileged CPU sandbox with zero cloud or S3 credentials:
it talks only to the gateway's ``/v1/gpu-jobs`` endpoints using the sandbox
bearer token, uploads/downloads workspace archives via short-lived presigned
URLs, streams stdout/stderr live, and exits with the remote GPU command's code.
"""

from __future__ import annotations

import argparse
import io
import json
import os
from pathlib import Path
import sys
import tarfile
import time
from typing import Any, Sequence
from urllib import error, request

DEFAULT_EXCLUDED_DIRS = frozenset({".git", "__pycache__", ".venv", "node_modules", ".mypy_cache"})


def parse_gpu_flag(raw: str) -> dict[str, Any]:
    """Parse ``--gpu`` specs like ``b200-mig-1g``, ``b200:2``, or ``2``."""

    value = raw.strip()
    if not value:
        return {"count": 1}
    if value.isdigit():
        count = int(value)
        if count <= 0:
            raise ValueError("GPU count must be positive")
        return {"count": count}
    if ":" in value:
        model, raw_count = value.rsplit(":", 1)
        count = int(raw_count)
        if count <= 0:
            raise ValueError("GPU count must be positive")
        result: dict[str, Any] = {"count": count}
        if model.strip():
            result["model"] = model.strip()
        return result
    return {"model": value, "count": 1}


def pack_workspace_tar_gz(
    directory: Path,
    *,
    exclude_dirs: frozenset[str] = DEFAULT_EXCLUDED_DIRS,
) -> bytes:
    """Pack ``directory`` into a deterministic in-memory ``.tar.gz`` archive."""

    root = directory.resolve()
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for current, dirs, files in os.walk(root):
            dirs[:] = sorted(d for d in dirs if d not in exclude_dirs)
            for filename in sorted(files):
                full_path = Path(current) / filename
                rel_path = full_path.relative_to(root).as_posix()
                tar.add(full_path, arcname=rel_path, recursive=False)
    return buf.getvalue()


def extract_workspace_tar_gz(archive_bytes: bytes, destination: Path) -> list[str]:
    """Safely extract ``archive_bytes`` into ``destination`` with zip-slip checks."""

    root = destination.resolve()
    root.mkdir(parents=True, exist_ok=True)
    extracted: list[str] = []
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:*") as tar:
        for member in tar.getmembers():
            if not member.isfile():
                continue
            target = (root / member.name.lstrip("/")).resolve()
            if target != root and root not in target.parents:
                raise ValueError(f"archive member escapes destination: {member.name!r}")
            target.parent.mkdir(parents=True, exist_ok=True)
            handle = tar.extractfile(member)
            if handle is not None:
                target.write_bytes(handle.read())
                extracted.append(member.name)
    return extracted


def _http_json(
    url: str,
    *,
    method: str = "GET",
    token: str = "",
    payload: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = request.Request(url, data=data, headers=headers, method=method)
    try:
        with request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {url} failed ({exc.code}): {detail}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gpu-run",
        description="Run a bounded command on the serverless GPU worker pool.",
    )
    parser.add_argument(
        "--gateway-url",
        default=os.environ.get("UCLOUD_GPU_RELAY_URL") or os.environ.get("UCLOUD_SANDBOX_URL") or "",
        help="Gateway base URL (defaults to UCLOUD_GPU_RELAY_URL or UCLOUD_SANDBOX_URL)",
    )
    parser.add_argument(
        "--token",
        default=os.environ.get("UCLOUD_GPU_JOB_TOKEN") or os.environ.get("UCLOUD_SANDBOX_API_TOKEN") or "",
        help="Bearer token (defaults to UCLOUD_GPU_JOB_TOKEN or UCLOUD_SANDBOX_API_TOKEN)",
    )
    parser.add_argument("--gpu", default="1", help="GPU requirement: count, model, or model:count (e.g. nvidia-b200-mig-1g:1)")
    parser.add_argument("--min-vram-mb", type=int, default=0, help="Minimum per-GPU VRAM in MiB")
    parser.add_argument("--pool", default="", help="Optional target GPU worker pool name")
    parser.add_argument("--image", default="", help="Optional container image reference")
    parser.add_argument("--sync", default="", help="Local workspace directory to upload before run and sync outputs back into")
    parser.add_argument("--out", action="append", default=[], help="Relative output path to sync back (repeatable)")
    parser.add_argument("--timeout", type=int, default=1800, help="Remote job timeout in seconds")
    parser.add_argument("--allow-egress", action="store_true", help="Allow direct internet egress inside GPU job")
    parser.add_argument("--idempotency-key", default="", help="Optional idempotency key for safe retries")
    parser.add_argument("--poll-interval", type=float, default=1.0, help="Seconds between status/event polls")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="Command to execute on GPU (prefix with --)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    cmd = list(args.command)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        print("gpu-run: a command is required (e.g. gpu-run --gpu nvidia-b200-mig-1g -- python train.py)", file=sys.stderr)
        return 2
    base_url = args.gateway_url.rstrip("/")
    if not base_url:
        print("gpu-run: --gateway-url or UCLOUD_SANDBOX_URL is required", file=sys.stderr)
        return 2

    gpu_spec = parse_gpu_flag(args.gpu)
    if args.min_vram_mb > 0:
        gpu_spec["min_vram_mb"] = args.min_vram_mb

    sync_dir = Path(args.sync).resolve() if args.sync else None
    archive_bytes = pack_workspace_tar_gz(sync_dir) if sync_dir is not None else b""

    job = _http_json(
        f"{base_url}/v1/gpu-jobs",
        method="POST",
        token=args.token,
        payload={
            "command": cmd,
            "gpu": gpu_spec,
            "pool": args.pool,
            "image": args.image,
            "timeout_seconds": args.timeout,
            "output_paths": list(args.out),
            "has_input_archive": bool(archive_bytes),
            "allow_egress": bool(args.allow_egress),
            "idempotency_key": args.idempotency_key,
        },
    )
    job_id = str(job["job_id"])
    upload_url = str(job.get("input_upload_url") or "")
    if archive_bytes:
        if not upload_url:
            print(
                f"gpu-run: gateway did not return an input_upload_url for job {job_id}; "
                "configure S3 artifact signing on the gateway to use --sync",
                file=sys.stderr,
            )
            return 2
        put_req = request.Request(
            upload_url,
            data=archive_bytes,
            headers={"Content-Type": "application/gzip"},
            method="PUT",
        )
        with request.urlopen(put_req, timeout=300):
            pass

    last_seq = 0
    while True:
        ev_resp = _http_json(
            f"{base_url}/v1/gpu-jobs/{job_id}/events?after={last_seq}",
            token=args.token,
        )
        for ev in ev_resp.get("events", []):
            last_seq = max(last_seq, int(ev["seq"]))
            stream = sys.stderr if ev.get("stream") == "stderr" else sys.stdout
            stream.write(str(ev.get("data") or ""))
            stream.flush()

        status = _http_json(f"{base_url}/v1/gpu-jobs/{job_id}", token=args.token)
        state = str(status.get("state") or "")
        if state in {"succeeded", "failed", "cancelled", "timed_out"}:
            dl_url = str(status.get("output_download_url") or "")
            if sync_dir is not None and dl_url and status.get("output_uploaded"):
                with request.urlopen(dl_url, timeout=300) as resp:
                    extract_workspace_tar_gz(resp.read(), sync_dir)
            if state == "succeeded":
                return int(status.get("exit_code") or 0)
            if status.get("error"):
                print(f"gpu-run: job {job_id} {state}: {status['error']}", file=sys.stderr)
            return int(status.get("exit_code") if status.get("exit_code") is not None else 1)
        time.sleep(max(0.1, float(args.poll_interval)))


if __name__ == "__main__":
    raise SystemExit(main())
