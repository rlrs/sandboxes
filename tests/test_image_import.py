from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from http import HTTPStatus
import gzip
import io
import tarfile
from threading import Event, Thread
import unittest
from unittest.mock import Mock

from sandboxes.image_import import (
    ImageImportSubmitter,
    import_build_context,
    import_image_id,
)

from sandboxes.builder_agent import build_builder_node_agent_server
from sandboxes.capabilities import DIRECT_RAFS_IMPORT_CAPABILITY
from sandboxes.images import DockerImageRuntime
from sandboxes.managed_registry import registry_repository_tag_from_image_ref
from sandboxes.registry import heartbeat_to_dict
from sandboxes.sandbox import CommandResult
from tests.harness import LocalFleet
from tests.gateway_support import gateway_services
from tests.support import wait_until

TEST_TIER = "contract"

EXTERNAL = "aweaiteam/scaleswe:materialsvirtuallab_monty_pr152"
MANAGED = "registry.internal:5000/ucloud-managed/import-x-1234:latest@sha256:" + "a" * 64


class ImageImportHelperTests(unittest.TestCase):
    def test_import_identity_and_context_are_deterministic(self):
        self.assertEqual(import_image_id(EXTERNAL), import_image_id(" " + EXTERNAL + " "))
        self.assertRegex(import_image_id(EXTERNAL), r"^import-[0-9a-f]{40}$")
        archive = import_build_context(EXTERNAL)
        self.assertEqual(archive, import_build_context(EXTERNAL))
        with tarfile.open(fileobj=io.BytesIO(gzip.decompress(archive))) as tar:
            self.assertEqual(tar.getnames(), ["Dockerfile"])
            self.assertEqual(tar.extractfile("Dockerfile").read(), f"FROM {EXTERNAL}\n".encode())

    def test_submitter_resubmits_only_after_the_interval(self):
        calls, now = [], [0.0]
        submitter = ImageImportSubmitter(
            lambda import_id, image: calls.append(import_id),
            interval_seconds=30, clock=lambda: now[0], background=False,
        )
        self.assertTrue(submitter.ensure_submitted("import-a", EXTERNAL))
        self.assertFalse(submitter.ensure_submitted("import-a", EXTERNAL))
        now[0] = 31
        self.assertTrue(submitter.ensure_submitted("import-a", EXTERNAL))
        self.assertEqual(calls, ["import-a", "import-a"])

    def test_long_running_import_suppresses_retries_until_submission_ends(self):
        entered, resume = Event(), Event()
        now = [0.0]

        def submit(import_id, image):
            entered.set()
            resume.wait(5)

        submitter = ImageImportSubmitter(submit, clock=lambda: now[0], background=False)
        with ThreadPoolExecutor(1) as pool:
            first = pool.submit(submitter.ensure_submitted, "import-a", EXTERNAL)
            try:
                self.assertTrue(entered.wait(5))
                now[0] = 60.0
                self.assertFalse(submitter.ensure_submitted("import-a", EXTERNAL))
            finally:
                resume.set()
            self.assertTrue(first.result())
        self.assertTrue(submitter.ensure_submitted("import-a", EXTERNAL))

    def test_failed_submission_allows_a_later_retry(self):
        def fail(*_):
            raise RuntimeError("registry down")

        submitter = ImageImportSubmitter(fail, background=False, interval_seconds=0)
        self.assertTrue(submitter.ensure_submitted("import-a", EXTERNAL))
        self.assertTrue(submitter.ensure_submitted("import-a", EXTERNAL))


def handler(*, resolved=None, failure=""):
    from types import SimpleNamespace
    from sandboxes.gateway.state import GatewayState

    subject = SimpleNamespace(
        services=gateway_services(
            registry_url="http://registry.internal:5000",
            registry_worker_url="http://registry.internal:5000",
        ),
        image_import_submitter=Mock(),
        image_import_failure=Mock(return_value=failure),
    )
    subject.services.images.resolve = Mock(return_value=(
        (resolved, None) if resolved else ("x", {"error_code": "image_id_not_found"})
    ))
    subject.external_image_import = lambda image, *, wait: GatewayState.external_image_import(
        subject, image, wait=wait,
    )
    return subject


class ExternalImageImportTests(unittest.TestCase):
    def test_without_immutable_workers_images_pass_through(self):
        subject = handler()
        subject.image_import_submitter = None
        self.assertEqual(subject.external_image_import(EXTERNAL, wait=True), (EXTERNAL, None))

    def test_managed_images_are_not_imported(self):
        subject = handler()
        self.assertEqual(subject.external_image_import(MANAGED, wait=True), (MANAGED, None))
        subject.image_import_submitter.ensure_submitted.assert_not_called()

    def test_a_published_import_replaces_the_external_reference(self):
        subject = handler(resolved=MANAGED)
        self.assertEqual(subject.external_image_import(EXTERNAL, wait=True), (MANAGED, None))
        subject.services.images.resolve.assert_called_once_with(
            subject, import_image_id(EXTERNAL), reference_kind="name",
        )
        subject.image_import_submitter.ensure_submitted.assert_not_called()

    def test_creates_wait_for_an_import_and_preparation_does_not(self):
        subject = handler()
        image, pending = subject.external_image_import(EXTERNAL, wait=True)
        self.assertEqual((image, pending["error_code"], pending["retryable"]),
                         (EXTERNAL, "image_import_pending", True))
        subject.image_import_submitter.ensure_submitted.assert_called_with(
            import_image_id(EXTERNAL), EXTERNAL,
        )
        self.assertEqual(subject.external_image_import(EXTERNAL, wait=False), (EXTERNAL, None))

    def test_a_failed_import_is_reported_and_resubmitted(self):
        subject = handler(failure="manifest unknown")
        _, error = subject.external_image_import(EXTERNAL, wait=True)
        self.assertEqual(error["error_code"], "image_import_failed")
        self.assertFalse(error["retryable"])
        self.assertIn("manifest unknown", error["error"])
        subject.image_import_submitter.ensure_submitted.assert_called_once()


class GatewayImportTests(unittest.TestCase):
    def test_external_image_create_queues_an_import_build_and_retries(self):
        with LocalFleet(gateway_options={"import_external_images": True,
                                         "registry_worker_url": "http://registry.example:5000"}) as fleet:
            response = fleet.request("POST", "/v1/sandboxes", payload={
                "id": "imported", "image": EXTERNAL, "cpus": 1, "memory_mb": 512,
            })
            self.assertEqual(response.status, HTTPStatus.SERVICE_UNAVAILABLE)
            self.assertEqual(response.json()["error_code"], "image_import_pending")
            self.assertEqual({k.lower(): v for k, v in response.headers.items()}["retry-after"], "5")
            store = fleet.gateway.RequestHandlerClass.routing_store
            self.assertEqual(wait_until(store.pending_image_build_count), 1)
            self.assertIn(import_image_id(EXTERNAL), store.load().image_builds)

    def test_import_retries_share_one_build_and_negotiate_direct_publication(self):
        manifest, root, source = ("sha256:" + digit * 64 for digit in "123")

        class Runtime(DockerImageRuntime):
            def build(self, spec, *, push=False, on_output=None, oci_output=None):
                if oci_output:
                    oci_output.write_bytes(b"oci")
                return CommandResult(argv=self.build_command(spec, push=push, oci_output=oci_output), exit_code=0)

        class Publisher:
            def __call__(self, spec):
                return manifest

            def publish_oci_tar(self, spec, archive):
                return {"image_manifest": manifest, "environment_root": root, "source_image": source}

        with LocalFleet(gateway_options={"registry_worker_url": "http://registry.example:5000",
                                         "environment_registry": object()}) as fleet:
            gateway = fleet.gateway.RequestHandlerClass
            with build_builder_node_agent_server(
                "127.0.0.1", 0, state_file=fleet.root / "builder.json", image_file=fleet.root / "builds.sqlite",
                job_id="builder", node_id="builder", deployment_id=fleet.deployment_id,
                node_control_bearer_token=fleet.tokens.node_control, image_runtime=Runtime(buildx_direct_push=True),
                environment_publisher=Publisher(),
            ) as builder:
                Thread(target=builder.serve_forever, daemon=True).start()
                try:
                    node = replace(builder.state.node_heartbeat(), node_url=f"http://127.0.0.1:{builder.server_port}")
                    self.assertIn(DIRECT_RAFS_IMPORT_CAPABILITY, node.capabilities)
                    for direct in (False, True):
                        advertised = node if direct else replace(node, capabilities=("image-build",))
                        self.assertTrue(gateway.services.heartbeats.receive(heartbeat_to_dict(advertised)).accepted)
                        external = f"example/image:{int(direct)}"
                        key = import_image_id(external)
                        with ThreadPoolExecutor(2) as pool:
                            list(pool.map(gateway.submit_image_import, [key, key], [external, external]))
                        image = gateway.image_manager.get_image(key)
                        self.assertEqual(image.manifest_digest, manifest)
                        repository, _ = registry_repository_tag_from_image_ref(image.tag)
                        roots = gateway.services.images.image_roots
                        self.assertEqual(roots.dispatch_root(repository, manifest), root if direct else None)
                        records = [r for r in builder.state.image_manager.list_builds() if r.image_id == key]
                        self.assertEqual(len(records), 1)
                        self.assertEqual("--push" in records[0].command, not direct)
                        self.assertEqual(gateway.routing_store.pending_image_build_count(), 0)
                        path = f"/v1/images/builds/{records[0].build_id}"
                        self.assertEqual(fleet.request("GET", path).json()["build"]["image"], image.to_dict())
                        cancelled = fleet.request("POST", path + ":cancel")
                        self.assertEqual(cancelled.status, HTTPStatus.CONFLICT)
                        self.assertEqual(cancelled.json()["build"]["status"], "succeeded")
                finally:
                    builder.shutdown()


if __name__ == "__main__":
    unittest.main()
