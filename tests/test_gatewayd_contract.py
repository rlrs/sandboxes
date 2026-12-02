"""Contract tests for the Go ucloud-gatewayd front door in front of LocalFleet."""

from __future__ import annotations

from http.client import HTTPConnection
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
from tempfile import TemporaryDirectory
import unittest
from urllib.parse import urlparse

from tests.harness import LocalFleet
from tests.support import wait_until

TEST_TIER = "contract"
REPO_ROOT = Path(__file__).resolve().parents[1]
GATEWAYD_DIR = REPO_ROOT / "runtime" / "gatewayd"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _http_call(
    base_url: str,
    method: str,
    path: str,
    *,
    token: str = "",
    body: bytes | None = None,
    content_type: str = "application/json",
    timeout: float = 30.0,
) -> tuple[int, dict[str, str], bytes]:
    parsed = urlparse(base_url)
    conn = HTTPConnection(parsed.hostname, parsed.port, timeout=timeout)
    headers: dict[str, str] = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if body is not None:
        headers["Content-Type"] = content_type
        headers["Content-Length"] = str(len(body))
    try:
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, resp.read()
    finally:
        conn.close()


@unittest.skipUnless(shutil.which("go") is not None, "Go toolchain required")
class GatewaydContractTests(unittest.TestCase):
    def test_fast_path_exec_files_jobs_and_eviction_over_real_local_fleet(self) -> None:
        with TemporaryDirectory() as raw_dir:
            root = Path(raw_dir)
            binary = root / "ucloud-gatewayd"
            build = subprocess.run(
                ["go", "build", "-o", str(binary), "."],
                cwd=str(GATEWAYD_DIR),
                env={**os.environ, "CGO_ENABLED": "0", "GOTOOLCHAIN": "local"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(build.returncode, 0, build.stdout + build.stderr)

            with LocalFleet(nodes=1) as fleet:
                gw_tok = root / "gateway.token"
                sb_tok = root / "sandbox.token"
                nc_tok = root / "node-control.token"
                gw_tok.write_text(fleet.tokens.gateway, encoding="utf-8")
                sb_tok.write_text(fleet.tokens.sandbox_api, encoding="utf-8")
                nc_tok.write_text(fleet.tokens.node_control, encoding="utf-8")

                port = _free_port()
                gd_url = f"http://127.0.0.1:{port}"
                proc = subprocess.Popen(
                    [
                        str(binary),
                        "--listen", f"127.0.0.1:{port}",
                        "--upstream", fleet.gateway_url,
                        "--gateway-token-file", str(gw_tok),
                        "--sandbox-api-token-file", str(sb_tok),
                        "--node-control-token-file", str(nc_tok),
                        "--heartbeat-ttl", "45s",
                        "--route-cache-ttl", "30s",
                        "--seed-interval", "2s",
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
                try:
                    def ready() -> bool:
                        try:
                            st, _, raw = _http_call(gd_url, "GET", "/_gatewayd/stats", token=fleet.tokens.gateway)
                            return st == 200 and json.loads(raw).get("fresh_workers", 0) >= 1
                        except OSError:
                            return False

                    wait_until(ready, timeout=15.0, message="ucloud-gatewayd did not seed fresh workers")

                    # 1. Create sandbox through gatewayd -> populates route cache, strips internal route header.
                    create_body = json.dumps({
                        "id": "gd-e2e-1",
                        "image": fleet.image,
                        "cpus": 1,
                        "memory_mb": 256,
                        "disk_mb": 1024,
                        "network": "none",
                        "parkable": True,
                    }).encode("utf-8")
                    st, hdrs, raw = _http_call(
                        gd_url, "POST", "/v1/sandboxes",
                        token=fleet.tokens.sandbox_api, body=create_body,
                    )
                    self.assertEqual(st, 201, raw.decode(errors="replace"))
                    self.assertNotIn("x-ucloud-gateway-route", hdrs)

                    # 2. Malformed exec payload hits standalone ucloud-noded -> 400 (not 404).
                    st, _, raw = _http_call(
                        gd_url, "POST", "/v1/sandboxes/gd-e2e-1/exec",
                        token=fleet.tokens.sandbox_api,
                        body=json.dumps({"command": ["echo", "bad"]}).encode("utf-8"),
                    )
                    self.assertEqual(st, 400, raw.decode(errors="replace"))

                    # 3. Valid exec start + events poll both run on the Go fast path.
                    exec_payload = json.dumps({
                        "command": ["echo", "hello-gatewayd"],
                        "env": {},
                        "working_dir": None,
                        "stdin": False,
                        "tty": False,
                    }).encode("utf-8")
                    st, _, raw = _http_call(
                        gd_url, "POST", "/v1/sandboxes/gd-e2e-1/exec",
                        token=fleet.tokens.sandbox_api, body=exec_payload,
                    )
                    self.assertEqual(st, 201, raw.decode(errors="replace"))
                    session_id = json.loads(raw)["session"]["id"]

                    st, _, raw = _http_call(
                        gd_url, "GET", f"/v1/exec/{session_id}/events?after=0&wait_seconds=5",
                        token=fleet.tokens.sandbox_api,
                    )
                    self.assertEqual(st, 200, raw.decode(errors="replace"))

                    # 4. File PUT + GET both stream directly on the Go fast path.
                    file_bytes = b"streamed-via-gatewayd\n"
                    st, _, raw = _http_call(
                        gd_url, "PUT", "/v1/sandboxes/gd-e2e-1/files?path=%2Fworkspace%2Fgd.txt",
                        token=fleet.tokens.sandbox_api, body=file_bytes,
                        content_type="application/octet-stream",
                    )
                    self.assertIn(st, (200, 201, 204), raw.decode(errors="replace"))

                    st, _, got_bytes = _http_call(
                        gd_url, "GET", "/v1/sandboxes/gd-e2e-1/files?path=%2Fworkspace%2Fgd.txt",
                        token=fleet.tokens.sandbox_api,
                    )
                    self.assertEqual(st, 200, got_bytes.decode(errors="replace"))
                    self.assertEqual(got_bytes, file_bytes)

                    # Verify Go fast-path counters incremented across all hot paths.
                    st, _, stats_raw = _http_call(gd_url, "GET", "/_gatewayd/stats", token=fleet.tokens.gateway)
                    self.assertEqual(st, 200)
                    stats = json.loads(stats_raw)
                    self.assertGreaterEqual(stats["fast_exec_start"], 2)
                    self.assertGreaterEqual(stats["fast_exec_session"], 1)
                    self.assertGreaterEqual(stats["fast_upload"], 1)
                    self.assertGreaterEqual(stats["fast_file_get"], 1)

                    # 5. Park evicts cached route immediately; delete cleans up.
                    st, _, raw = _http_call(
                        gd_url, "POST", "/v1/sandboxes/gd-e2e-1/park",
                        token=fleet.tokens.gateway,
                        body=json.dumps({"operation_id": "park-gd-1"}).encode("utf-8"),
                    )
                    self.assertIn(st, (200, 202), raw.decode(errors="replace"))
                    st, _, stats_after_park = _http_call(gd_url, "GET", "/_gatewayd/stats", token=fleet.tokens.gateway)
                    self.assertEqual(json.loads(stats_after_park)["cached_routes"], 0)

                    st, _, raw = _http_call(
                        gd_url, "DELETE", "/v1/sandboxes/gd-e2e-1",
                        token=fleet.tokens.sandbox_api,
                    )
                    self.assertIn(st, (200, 204), raw.decode(errors="replace"))
                finally:
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
