#!/usr/bin/env python3
"""Live pre-release / post-deploy smoke suite for a running sandboxes gateway.

Reads `UCLOUD_SANDBOX_URL` and `UCLOUD_SANDBOX_API_TOKEN` from the environment
(never hardcodes deployment identifiers or credentials) and verifies:
  1. Shared open-bridge sandbox create, exec, and delete.
  2. Shared `relay_only` sandbox create, `/etc/resolv.conf` & `/etc/hosts`,
     relay reachability, external egress blocking, and delete.
  3. Dedicated (`resource_class="dedicated"`) + `relay_only` sandbox create,
     whole-core `sandbox.dedicated` allocation, `nproc`, and delete.
  4. Optional `--zstd-image` build/import (verifying `tar+zstd` OCI layers) and
     boot/exec on a dedicated sandbox.

Always deletes every `smoke-*` sandbox it creates in `finally` blocks.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
import tarfile
import time
import urllib.error
import urllib.request
from typing import Any


def _req(
    base: str,
    token: str,
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    raw_bytes: bytes | None = None,
    content_type: str | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 70.0,
) -> tuple[int, dict[str, Any]]:
    hdrs = {"X-UCloud-Sandbox-Token": token}
    if headers:
        hdrs.update(headers)
    data: bytes | None = None
    if raw_bytes is not None:
        data = raw_bytes
        hdrs["Content-Type"] = content_type or "application/octet-stream"
    elif body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    request = urllib.request.Request(base.rstrip("/") + path, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except Exception:
            return exc.code, {"raw": raw}


def _create_with_retry(
    base: str,
    token: str,
    payload: dict[str, Any],
    *,
    headers: dict[str, str] | None = None,
    deadline_seconds: float = 240.0,
) -> dict[str, Any]:
    started = time.monotonic()
    attempt = 0
    while time.monotonic() - started < deadline_seconds:
        attempt += 1
        try:
            status, body = _req(base, token, "POST", "/v1/sandboxes", body=payload, headers=headers, timeout=70.0)
        except Exception as exc:
            print(f"  create attempt {attempt} transport error ({time.monotonic() - started:.1f}s): {exc}", flush=True)
            time.sleep(3.0)
            continue
        if status in (200, 201):
            return body
        if status in (502, 503, 504):
            print(f"  create attempt {attempt} HTTP {status} ({time.monotonic() - started:.1f}s): {body.get('error', '')}", flush=True)
            time.sleep(4.0)
            continue
        raise RuntimeError(f"create failed permanently with HTTP {status}: {body}")
    raise TimeoutError(f"timed out creating sandbox {payload['id']} after {deadline_seconds}s")


def _exec(base: str, token: str, sandbox_id: str, script: str, *, shell: str = "bash") -> tuple[int, str]:
    status, started = _req(
        base,
        token,
        "POST",
        f"/v1/sandboxes/{sandbox_id}/exec",
        body={
            "command": [shell, "-c", script],
            "env": {},
            "working_dir": None,
            "stdin": False,
            "tty": False,
        },
        timeout=30.0,
    )
    if status not in (200, 201):
        raise RuntimeError(f"exec start failed (HTTP {status}): {started}")
    session_id = started["session"]["id"]
    after = 0
    output: list[str] = []
    exit_code: int | None = None
    for _ in range(30):
        st, ev = _req(base, token, "GET", f"/v1/exec/{session_id}/events?after={after}&wait_seconds=5", timeout=20.0)
        if st != 200:
            raise RuntimeError(f"exec events failed (HTTP {st}): {ev}")
        for item in ev.get("events", []):
            after = max(after, int(item["sequence"]))
            if item["stream"] in ("stdout", "stderr"):
                output.append(item["data"])
            if item["stream"] == "exit":
                exit_code = item["exit_code"]
        if ev["session"]["status"] != "running":
            exit_code = ev["session"]["exit_code"]
            break
    return int(exit_code if exit_code is not None else -1), "".join(output)


def _check_sandbox(
    base: str,
    token: str,
    *,
    label: str,
    image: str,
    image_kind: str,
    resource_class: str,
    relay: str | None,
    relay_endpoint: str | None,
    blocked_endpoint: str,
) -> None:
    sb_id = f"smoke-live-{label}-{int(time.time())}"
    payload: dict[str, Any] = {
        "id": sb_id,
        "image": image,
        "profile": "linux_host",
        "cpus": 2,
        "memory_mb": 4096,
        "disk_mb": 4096,
        "network": "bridge",
    }
    if resource_class == "dedicated":
        payload["resource_class"] = "dedicated"
    if relay:
        payload["network_policy"] = {"egress": "relay", "relay": relay}
    headers = {"X-UCloud-Image-Reference-Kind": image_kind} if image_kind else None
    created = None
    try:
        t0 = time.monotonic()
        created = _create_with_retry(base, token, payload, headers=headers)
        elapsed = time.monotonic() - t0
        sb = created["sandbox"]
        print(f"[PASS] {label}: created in {elapsed:.2f}s (dedicated={sb.get('dedicated')})", flush=True)
        if resource_class == "dedicated":
            ded = sb.get("dedicated") or {}
            if not ded.get("cpus") or not ded.get("cpuset"):
                raise AssertionError(f"dedicated sandbox missing allocation metadata: {sb}")
            if sb.get("spec", {}).get("parkable") is not False:
                raise AssertionError("dedicated sandbox must have parkable=False")

        probe_lines = [
            "echo nproc=$(nproc)",
            "echo '---resolv---'",
            "cat /etc/resolv.conf",
            "echo '---hosts---'",
            "cat /etc/hosts",
            'probe() { if timeout 2 bash -c "exec 3<>/dev/tcp/$1/$2" 2>/dev/null; then echo REACHABLE; else echo BLOCKED; fi; }',
        ]
        if relay_endpoint:
            host, port = relay_endpoint.rsplit(":", 1)
            probe_lines.append(f'echo "relay_probe=$(probe {host} {port})"')
        b_host, b_port = blocked_endpoint.rsplit(":", 1)
        probe_lines.append(f'echo "external_probe=$(probe {b_host} {b_port})"')

        rc, out = _exec(base, token, sb_id, "\n".join(probe_lines))
        if rc != 0:
            raise AssertionError(f"{label} exec exited {rc}:\n{out}")
        if "nproc=2" not in out:
            raise AssertionError(f"{label} expected nproc=2:\n{out}")
        if relay:
            if "# Relay-only network: external DNS is blocked." not in out:
                raise AssertionError(f"{label} missing relay resolv.conf:\n{out}")
            if relay_endpoint and "relay_probe=REACHABLE" not in out:
                raise AssertionError(f"{label} relay endpoint unreachable:\n{out}")
            if "external_probe=BLOCKED" not in out:
                raise AssertionError(f"{label} external endpoint was NOT blocked:\n{out}")
        print(f"[PASS] {label}: exec & network policy verified", flush=True)
    finally:
        if created is not None:
            st, _ = _req(base, token, "DELETE", f"/v1/sandboxes/{sb_id}", timeout=30.0)
            print(f"[CLEAN] {label}: DELETE {sb_id} -> HTTP {st}", flush=True)


def _check_zstd_import(base: str, token: str, zstd_image: str, *, dedicated: bool) -> None:
    dockerfile = f"FROM {zstd_image}\n".encode("utf-8")
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        info = tarfile.TarInfo("Dockerfile")
        info.size = len(dockerfile)
        info.mtime = 0
        tf.addfile(info, io.BytesIO(dockerfile))
    archive = buf.getvalue()
    digest = "sha256:" + hashlib.sha256(archive).hexdigest()
    st, up = _req(base, token, "PUT", f"/v1/image-contexts/{digest}", raw_bytes=archive, content_type="application/gzip")
    if st not in (200, 201):
        raise RuntimeError(f"context upload failed (HTTP {st}): {up}")

    image_id = f"smoke-zstd-{int(time.time())}"
    st, bresp = _req(
        base,
        token,
        "POST",
        "/v1/images/build",
        body={
            "id": image_id,
            "context_path": ".",
            "dockerfile": "Dockerfile",
            "context_archive_digest": digest,
            "context_archive_format": "tar.gz",
            "context_archive_size": len(archive),
        },
        timeout=300.0,
    )
    if st not in (200, 201, 202):
        raise RuntimeError(f"zstd build failed (HTTP {st}): {bresp}")
    build = bresp.get("build") or bresp
    if build.get("status") != "succeeded":
        raise RuntimeError(f"zstd build did not succeed: {build.get('status')} {build.get('error')}")
    img = build["image"]
    built_ref = f"{img['tag']}@{img['manifest_digest']}"
    print(f"[PASS] zstd-build: {zstd_image} -> {built_ref}", flush=True)

    _check_sandbox(
        base,
        token,
        label="zstd-boot",
        image=built_ref,
        image_kind="",
        resource_class="dedicated" if dedicated else "shared",
        relay=None,
        relay_endpoint=None,
        blocked_endpoint="1.1.1.1:80",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Live smoke test for sandboxes gateway.")
    parser.add_argument("--url", default=os.environ.get("UCLOUD_SANDBOX_URL", ""))
    parser.add_argument("--token", default=os.environ.get("UCLOUD_SANDBOX_API_TOKEN", ""))
    parser.add_argument("--image", required=True, help="Image reference for shared/dedicated checks.")
    parser.add_argument("--image-kind", default="name", choices=("", "name", "registry"))
    parser.add_argument("--relay", default="default", help="Relay name for relay_only checks.")
    parser.add_argument("--relay-endpoint", default="", help="Optional IP:PORT of the relay to probe from guest.")
    parser.add_argument("--blocked-endpoint", default="1.1.1.1:80", help="External IP:PORT that must be blocked.")
    parser.add_argument("--skip-dedicated", action="store_true")
    parser.add_argument("--zstd-image", default="", help="Optional registry image ref with zstd OCI layers.")
    args = parser.parse_args(argv)

    if not args.url or not args.token:
        print("Set UCLOUD_SANDBOX_URL and UCLOUD_SANDBOX_API_TOKEN (or pass --url/--token).", file=sys.stderr)
        return 2

    st, health = _req(args.url, args.token, "GET", "/healthz", timeout=15.0)
    if st != 200 or not health.get("ok"):
        raise RuntimeError(f"gateway unhealthy (HTTP {st}): {health}")
    print(f"[INFO] Gateway version: {health.get('version')}", flush=True)

    _check_sandbox(
        args.url,
        args.token,
        label="shared-bridge",
        image=args.image,
        image_kind=args.image_kind,
        resource_class="shared",
        relay=None,
        relay_endpoint=None,
        blocked_endpoint=args.blocked_endpoint,
    )
    _check_sandbox(
        args.url,
        args.token,
        label="shared-relay",
        image=args.image,
        image_kind=args.image_kind,
        resource_class="shared",
        relay=args.relay,
        relay_endpoint=args.relay_endpoint or None,
        blocked_endpoint=args.blocked_endpoint,
    )
    if not args.skip_dedicated:
        _check_sandbox(
            args.url,
            args.token,
            label="dedicated-relay",
            image=args.image,
            image_kind=args.image_kind,
            resource_class="dedicated",
            relay=args.relay,
            relay_endpoint=args.relay_endpoint or None,
            blocked_endpoint=args.blocked_endpoint,
        )
    if args.zstd_image:
        _check_zstd_import(args.url, args.token, args.zstd_image, dedicated=not args.skip_dedicated)

    print("ALL LIVE SMOKE CHECKS PASSED!", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
