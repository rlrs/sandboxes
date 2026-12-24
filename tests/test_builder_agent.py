from __future__ import annotations

import ast
import json
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from sandboxes.builder_agent import BuilderNodeRuntime, NodeStateStore, build_builder_node_agent_server
from sandboxes.images import DockerImageRuntime
from sandboxes.models import ResourceQuantity
from sandboxes.sandbox import SandboxConflictError

TEST_TIER = "unit"


class BuilderAgentTest(unittest.TestCase):
    def test_cancel_before_drain_is_durable_and_cannot_reopen_another_drain(self) -> None:
        with TemporaryDirectory() as tmp:
            store = NodeStateStore(Path(tmp) / "builder.json")
            runtime = BuilderNodeRuntime(store)
            for token in ("first", "second", "second"):
                ack = runtime.configure_drain(token, False, active_build_count=lambda: 0)
                self.assertEqual((ack.drain.token, ack.drain.admission_open, ack.ready), (token, True, False))
            runtime = BuilderNodeRuntime(store)
            with self.assertRaises(SandboxConflictError):
                runtime.configure_drain("second", True, active_build_count=lambda: 0)
            runtime.configure_drain("third", True, active_build_count=lambda: 0)
            with self.assertRaises(SandboxConflictError):
                runtime.configure_drain("second", False, active_build_count=lambda: 0)
            self.assertTrue(store.load_drain().draining)

    def test_builder_agent_has_no_sandbox_worker_imports(self) -> None:
        source = Path("sandboxes/builder_agent.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module)
        forbidden = {
            "direct_service",
            "direct_warden",
            "direct_provisioner",
            "direct_registry",
            "direct_oci",
            "direct_network",
            "hibernation",
            "transition_admission",
        }
        self.assertEqual(imported & forbidden, set())

    def test_builder_agent_serves_builder_routes_and_rejects_sandboxes(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            server = build_builder_node_agent_server(
                "127.0.0.1",
                0,
                state_file=root / "builder.json",
                image_file=root / "images.sqlite",
                job_id="job-builder-1",
                node_id="builder-1",
                node_url="http://127.0.0.1:8090",
                agent_version="0.1.0",
                deployment_id="dep-1",
                init_version="init-1",
                total_resources=ResourceQuantity(vcpu=8.0, memory_mb=16384, disk_mb=50000),
                image_runtime=DockerImageRuntime(dry_run=True),
                node_control_bearer_token="builder-secret",
                node_epoch="epoch-builder-1",
            )
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"
                with urlopen(f"{base}/healthz") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertTrue(json.loads(resp.read())["ok"])

                headers = {"Authorization": "Bearer builder-secret"}
                with urlopen(Request(f"{base}/v1/heartbeat", headers=headers)) as resp:
                    hb = json.loads(resp.read())["heartbeat"]
                    self.assertEqual(hb["node_id"], "builder-1")
                    self.assertIn("image-build", hb["capabilities"])
                    self.assertNotIn("sandbox", hb["capabilities"])

                with urlopen(Request(f"{base}/v1/images", headers=headers)) as resp:
                    self.assertEqual(json.loads(resp.read())["images"], [])

                with urlopen(Request(f"{base}/v1/images/builds", headers=headers)) as resp:
                    self.assertEqual(json.loads(resp.read())["builds"], [])

                drain_req = Request(
                    f"{base}/v1/drain",
                    data=json.dumps({"draining": True, "token": "drain-b1"}).encode("utf-8"),
                    headers={**headers, "Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(drain_req) as resp:
                    drain = json.loads(resp.read())["drain"]
                    self.assertTrue(drain["draining"])
                    self.assertFalse(drain["admission_open"])

                with self.assertRaises(HTTPError) as ctx:
                    urlopen(Request(f"{base}/v1/sandboxes", headers=headers))
                self.assertEqual(ctx.exception.code, 404)
                ctx.exception.close()
            finally:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
