#!/usr/bin/env python3
"""Build a digest-pinned control-plane/store release directory for Ansible upgrades.

Produces one self-contained output directory containing:
  - sandboxes-<version>-py3-none-any.whl
  - ucloud-gatewayd (static Linux Go binary from runtime/gatewayd)
  - ucloud-chunk-serve (static Linux Go binary from runtime/chunk_serve)
  - ucloud-stored (static Linux Go binary from runtime/stored)
  - manifest.json (version, git sha, SHA-256 digests)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess


REPO_ROOT = Path(__file__).resolve().parents[2]


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _run(cmd: list[str], *, cwd: Path, env: dict[str, str] | None = None) -> None:
    subprocess.run(cmd, cwd=str(cwd), env=env, check=True)


def _git_sha() -> str:
    result = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    return result.stdout.strip() or "unknown"


def build_release(
    out_dir: Path,
    *,
    goarch: str = "amd64",
    skip_wheel: bool = False,
    skip_go: bool = False,
) -> dict[str, object]:
    out = out_dir.resolve()
    out.mkdir(parents=True, exist_ok=True)
    artifacts: dict[str, dict[str, object]] = {}

    if not skip_wheel:
        wheel_tmp = out / ".wheel-build"
        if wheel_tmp.exists():
            shutil.rmtree(wheel_tmp)
        wheel_tmp.mkdir(parents=True)
        _run(["uv", "build", "--wheel", "--out-dir", str(wheel_tmp)], cwd=REPO_ROOT)
        wheels = sorted(wheel_tmp.glob("*.whl"))
        if len(wheels) != 1:
            raise RuntimeError(f"expected 1 wheel in {wheel_tmp}, found {len(wheels)}")
        target_wheel = out / wheels[0].name
        shutil.copy2(wheels[0], target_wheel)
        shutil.rmtree(wheel_tmp)
        artifacts["wheel"] = {
            "filename": target_wheel.name,
            "sha256": _sha256(target_wheel),
            "bytes": target_wheel.stat().st_size,
        }

    if not skip_go:
        go_env = {
            **os.environ,
            "CGO_ENABLED": "0",
            "GOOS": "linux",
            "GOARCH": goarch,
            "GOTOOLCHAIN": "local",
        }
        for name, rel_dir in (
            ("ucloud-gatewayd", "runtime/gatewayd"),
            ("ucloud-chunk-serve", "runtime/chunk_serve"),
            ("ucloud-stored", "runtime/stored"),
        ):
            target = out / name
            _run(
                ["go", "build", "-trimpath", "-ldflags=-s -w", "-o", str(target), "."],
                cwd=REPO_ROOT / rel_dir,
                env=go_env,
            )
            target.chmod(0o755)
            artifacts[name] = {
                "filename": name,
                "sha256": _sha256(target),
                "bytes": target.stat().st_size,
                "goarch": goarch,
            }

    manifest: dict[str, object] = {
        "schema": 1,
        "git_sha": _git_sha(),
        "artifacts": artifacts,
    }
    (out / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="Output release directory")
    parser.add_argument("--goarch", default="amd64", help="Target Linux GOARCH (default: amd64)")
    parser.add_argument("--skip-wheel", action="store_true")
    parser.add_argument("--skip-go", action="store_true")
    args = parser.parse_args(argv)
    manifest = build_release(
        args.out,
        goarch=args.goarch,
        skip_wheel=args.skip_wheel,
        skip_go=args.skip_go,
    )
    print(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
