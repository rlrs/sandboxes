from contextlib import contextmanager, ExitStack
from dataclasses import replace
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Condition, Event, Thread
import unittest
from unittest.mock import patch

from sandboxes.control_plane import build_server
from sandboxes.models import NodeHeartbeat, ResourceQuantity, utc_now
from sandboxes.routing import SandboxRoute
from tests.support import postgres_routing_file, wait_until

TEST_TIER = "contract"


@contextmanager
def running(server):
    thread = Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.005}, daemon=True
    )
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(3)


class AsyncGatewayEventTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.release = Event()
        self.entered = Condition()
        self.calls = []
        self.uploads = []
        self.upload_status = 200
        self.drop_upload = False
        parent = self

        class Node(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):
                pass

            def do_PUT(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                with parent.entered:
                    parent.uploads.append((body, dict(self.headers)))
                    parent.calls.append((self.path, self.headers.get("Authorization")))
                    parent.entered.notify_all()
                parent.release.wait(3)
                if parent.drop_upload:
                    self.close_connection = True
                    return
                response = json.dumps({"size": len(body)}).encode()
                self.send_response(parent.upload_status)
                self.send_header("Content-Length", str(len(response)))
                self.end_headers()
                try:
                    self.wfile.write(response)
                except OSError:
                    pass

            def do_GET(self):
                with parent.entered:
                    parent.calls.append((self.path, self.headers.get("Authorization")))
                    parent.entered.notify_all()
                parent.release.wait(3)
                body = b'{"events":[],"final":true}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                try:
                    self.wfile.write(body)
                except OSError:
                    pass

        self.node = ThreadingHTTPServer(("127.0.0.1", 0), Node)
        self.node.daemon_threads = True
        self.stack.enter_context(running(self.node))
        self.addCleanup(self.release.set)
        self.gateway = build_server(
            "127.0.0.1",
            0,
            self.root / "control.sqlite",
            gateway_bearer_token="operator",
            sandbox_api_token="public",
            heartbeat_bearer_token="heartbeat",
            node_control_bearer_token="node-private",
            deployment_id="test",
            routing_file=postgres_routing_file(self, self.root / "routing.sqlite"),
            image_file=self.root / "images.json",
            metrics_file=self.root / "metrics.sqlite",
            max_http_request_threads=2,
        )
        self.stack.enter_context(running(self.gateway))
        handler = self.gateway.RequestHandlerClass
        self.heartbeat = NodeHeartbeat(
            node_id="node",
            job_id="job",
            updated_at=utc_now(),
            received_at=utc_now(),
            node_url=f"http://127.0.0.1:{self.node.server_port}",
            active_sandboxes=1,
            deployment_id="test",
            total_resources=ResourceQuantity(vcpu=32, memory_mb=98304),
        )
        handler.services.heartbeats.store.receive_heartbeat(self.heartbeat)
        route = handler.routing_store.upsert_sandbox(SandboxRoute(
            sandbox_id="s", node_id="node", job_id="job", node_url=self.heartbeat.node_url,
            resources=ResourceQuantity(vcpu=1, memory_mb=1024), spec={"id": "s"},
            state="running", generation=7, create_operation_id="test-create", spec_hash="a" * 64,
        ))
        prefix = handler.exec_routing.signed_prefix(route)
        self.sessions = [f"{prefix}.{index:032x}" for index in range(8)]

    def poll(self, path=None, *, token="public", body=None):
        path = path or f"/v1/exec/{self.sessions[0]}/events"
        connection = HTTPConnection("127.0.0.1", self.gateway.server_port, timeout=3)
        self.addCleanup(connection.close)
        connection.request(
            "GET", path, body=body, headers={"Authorization": "Bearer " + token}
        )
        return connection

    def wait_calls(self, count):
        with self.entered:
            self.assertTrue(
                self.entered.wait_for(lambda: len(self.calls) >= count, timeout=2)
            )

    def upload(self, body=b"tool", *, token="public", sandbox="s"):
        connection = HTTPConnection("127.0.0.1", self.gateway.server_port, timeout=3)
        self.addCleanup(connection.close)
        connection.request(
            "PUT",
            f"/v1/sandboxes/{sandbox}/files?path=/tool",
            body=body,
            headers={
                "Authorization": "Bearer " + token,
                "X-UCloud-Sandbox-Generation": "999",
            },
        )
        return connection

    def wait_upload_release(self):
        memory = self.gateway.RequestHandlerClass.upload_memory_limiter

        def released():
            if not memory.acquire(blocking=False, weight=memory.capacity):
                return False
            memory.release(weight=memory.capacity)
            return True

        wait_until(released, message="upload body ownership leaked")

    def test_eight_blocked_uploads_release_two_handlers_and_hold_body_budget(self):
        connections = []
        body = b"x" * 65536
        for index in range(8):
            connections.append(self.upload(body))
            self.wait_calls(index + 1)
        response = self.poll("/healthz").getresponse()
        self.assertEqual(response.status, 200)
        response.read()
        memory = self.gateway.RequestHandlerClass.upload_memory_limiter
        self.assertEqual(self.gateway.active_deferred_count, 8)
        self.assertTrue(memory.acquire(blocking=False, weight=memory.capacity - 8 * len(body)))
        self.assertFalse(memory.acquire(blocking=False))
        memory.release(weight=memory.capacity - 8 * len(body))
        for payload, headers in self.uploads:
            self.assertEqual(payload, body)
            self.assertEqual(headers["Authorization"], "Bearer node-private")
            self.assertEqual(
                {key.lower(): value for key, value in headers.items()}["x-ucloud-sandbox-generation"],
                "7",
            )
        self.release.set()
        for connection in connections:
            response = connection.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(json.loads(response.read())["size"], len(body))
        self.wait_upload_release()

    def test_upload_rejections_release_body_ownership(self):
        for kwargs, status in (({"token": "wrong"}, 401), ({"sandbox": "missing"}, 404)):
            response = self.upload(**kwargs).getresponse()
            self.assertEqual(response.status, status)
            response.read()
        self.assertFalse(self.uploads)
        self.wait_upload_release()

    def test_upload_disconnect_and_worker_rejection_are_not_replayed(self):
        self.upload_status = 409
        self.release.set()
        response = self.upload().getresponse()
        self.assertEqual(response.status, 409)
        response.read()
        self.wait_upload_release()
        self.assertEqual(len(self.uploads), 1)
        self.drop_upload = True
        response = self.upload().getresponse()
        self.assertEqual(response.status, 502)
        response.read()
        self.wait_upload_release()
        self.assertEqual(len(self.uploads), 2)

    def test_client_disconnected_upload_finishes_once_and_releases_budget(self):
        connection = self.upload()
        self.wait_calls(1)
        connection.close()
        self.release.set()
        self.wait_upload_release()
        self.assertEqual(len(self.uploads), 1)

    def test_sleeping_polls_release_http_workers_and_keep_health_responsive(self):
        connections = []
        for index in range(8):
            connections.append(self.poll(f"/v1/exec/{self.sessions[index]}/events?wait=1"))
            self.wait_calls(index + 1)
        connection = self.poll("/healthz")
        response = connection.getresponse()
        self.assertEqual(response.status, 200)
        response.read()
        self.assertEqual(self.gateway.active_deferred_count, 8)
        self.release.set()
        for connection in connections:
            response = connection.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.headers["Connection"], "close")
            self.assertTrue(json.loads(response.read())["final"])
        self.assertEqual({token for _, token in self.calls}, {"Bearer node-private"})

    def test_auth_body_and_missing_route_rejections_never_dispatch(self):
        for kwargs, status in (
            ({"token": "wrong"}, 401),
            ({"body": b"unexpected"}, 400),
            ({"path": "/v1/exec/missing/events"}, 404),
        ):
            with self.subTest(kwargs=kwargs):
                response = self.poll(**kwargs).getresponse()
                self.assertEqual(response.status, status)
                response.read()
        self.assertEqual(self.calls, [])

    def test_stale_worker_has_same_retry_boundary(self):
        from datetime import timedelta

        self.gateway.RequestHandlerClass.services.heartbeats.store.receive_heartbeat(
            replace(
                self.heartbeat,
                received_at=utc_now() - timedelta(seconds=500),
                updated_at=utc_now() - timedelta(seconds=500),
            )
        )
        self.release.set()
        with patch.object(
            self.gateway.RequestHandlerClass.services.fleet.store,
            "get_heartbeat",
            return_value=replace(
                self.heartbeat,
                updated_at=utc_now() - timedelta(seconds=500),
                received_at=utc_now() - timedelta(seconds=500),
            ),
        ):
            response = self.poll().getresponse()
            self.assertEqual(response.status, 503)
            self.assertEqual(
                json.loads(response.read())["error_code"], "sandbox_worker_unreachable"
            )
        self.assertEqual(self.calls, [("/v1/heartbeat", "Bearer node-private")])
