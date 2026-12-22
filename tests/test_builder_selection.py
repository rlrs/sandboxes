import io
import json
import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

from sandboxes.build_admission import BUILD_ADMISSION_CAPACITY_LABEL, build_admission_capacity
from sandboxes.gateway.node_rpc import ProxiedResponse
from sandboxes.deployment import package_version
from sandboxes.models import NodeHeartbeat, ResourceQuantity, utc_now
from sandboxes.registry import heartbeat_to_dict
from tests.gateway_support import gateway_services


class BuilderSelectionTests(unittest.TestCase):
    def setUp(self):
        self.busy = NodeHeartbeat(
            node_id="a-busy",
            job_id="1",
            updated_at=utc_now(),
            active_sandboxes=0,
            active_image_builds=4,
            node_url="http://busy",
            agent_version=package_version(),
            deployment_id="test-deployment",
            capabilities=("image-build",),
            total_resources=ResourceQuantity(vcpu=16, memory_mb=49152, disk_mb=204800),
            physical_disk_free_mb=60000,
        )
        self.idle = replace(
            self.busy,
            node_id="b-idle",
            job_id="2",
            node_url="http://idle",
            active_image_builds=0,
            physical_disk_free_mb=240000,
        )
        self.handler = SimpleNamespace(
            services=gateway_services(),
            proxy_request=Mock(side_effect=self.probe),
        )
        self.handler.services.fleet.ready_heartbeats = Mock(return_value=[self.busy, self.idle])

    def probe(self, url, path, **kwargs):
        if path == "/v1/heartbeat":
            node = self.busy if url == self.busy.node_url else self.idle
            return self.response(200, {"heartbeat": heartbeat_to_dict(node)})
        return self.response(404)

    @staticmethod
    def response(status, payload=None):
        return ProxiedResponse(status, {}, json.dumps(payload or {}).encode())

    def test_unknown_owner_does_not_dispatch_duplicate_build(self):
        self.handler.proxy_request.side_effect = None
        for response in (self.response(503), self.response(200, {"build": {}})):
            with self.subTest(response=response.status):
                self.handler.proxy_request.return_value = response
                self.assertIsNone(
                    self.handler.services.builds.select_builder_node(self.handler, image_id="existing")
                )

    def test_registry_failure_releases_the_only_builder_slot(self):
        self.idle = replace(self.idle, labels={BUILD_ADMISSION_CAPACITY_LABEL: "1"})
        usage = Mock()
        usage.touch_image.side_effect = [OSError(), "recorded"]
        builds = gateway_services(
            store=SimpleNamespace(load_heartbeats=lambda: {"2": self.idle}),
            routing_store=Mock(), registry_url="http://registry.example",
            registry_worker_url="http://registry.example", usage_store=usage,
        ).builds
        self.handler.build_context_store = SimpleNamespace(
            size=lambda digest: 1, touch=lambda digest: None, open=lambda digest: io.BytesIO(b"x"),
        )

        def respond(url, path, **kwargs):
            if kwargs["method"] in {"PUT", "POST"}:
                return self.response(200)
            return self.probe(url, path, **kwargs)

        self.handler.proxy_request = respond
        payload = {
            "id": "test", "context_path": ".", "context_archive_format": "tar.gz",
            "context_archive_digest": "sha256:" + "a" * 64, "context_archive_size": 1,
        }
        self.assertEqual(builds.dispatch_build(self.handler, payload).status, 503)
        self.assertEqual(builds.dispatch_build(self.handler, payload).status, 200)

    def test_terminal_build_keeps_its_owner_until_cleanup_releases_admission(self):
        for status in ("succeeded", "failed"):
            for phase in ("preparing_solving", "finishing"):
                with self.subTest(status=status, phase=phase):
                    self.handler.proxy_request.reset_mock()
                    self.handler.proxy_request.side_effect = None
                    self.handler.proxy_request.return_value = self.response(
                        200, {"build": {"status": status, "admission_phase": phase}})
                    self.assertEqual(
                        self.handler.services.builds.select_builder_node(self.handler, image_id="existing"), self.busy)
                    self.assertEqual(self.handler.proxy_request.call_count, 1)

    def test_live_capacity_can_reopen_or_close_a_periodically_full_builder(self):
        stale = replace(self.busy, labels={BUILD_ADMISSION_CAPACITY_LABEL: "4"})
        self.handler.services.fleet.ready_heartbeats.return_value = [stale]
        self.busy = replace(self.busy, labels={BUILD_ADMISSION_CAPACITY_LABEL: "6"})
        self.assertEqual(self.handler.services.builds.select_builder_node(self.handler, image_id="new"), self.busy)
        for capacity in ("4", "0", "bad"):
            with self.subTest(capacity=capacity):
                self.busy = replace(self.busy, labels={BUILD_ADMISSION_CAPACITY_LABEL: capacity})
                self.assertIsNone(self.handler.services.builds.select_builder_node(self.handler, image_id="new"))

    def test_capacity_hint_must_be_present_and_canonical(self):
        for value, capacity in (("6", 6), ("0", 0), (None, 0), ("06", 0), ("bad", 0), ("4294967296", 0)):
            with self.subTest(value=value):
                labels = {} if value is None else {BUILD_ADMISSION_CAPACITY_LABEL: value}
                self.assertEqual(build_admission_capacity(labels), capacity)

    def test_live_draining_or_restarted_builder_is_not_selected(self):
        for changed in (
            replace(self.idle, draining=True),
            replace(self.idle, node_epoch="new"),
        ):
            with self.subTest(node=changed):
                self.handler.proxy_request.side_effect = [
                    self.response(404),
                    self.response(404),
                    self.probe(self.busy.node_url, "/v1/heartbeat"),
                    self.response(200, {"heartbeat": heartbeat_to_dict(changed)}),
                ]
                self.assertIsNone(self.handler.services.builds.select_builder_node(self.handler, image_id="new"))
