"""Chunk store on the gateway: the image_roots table and journal, the
resolver's dispatched root, and placement's capability requirement."""
from types import SimpleNamespace
import unittest
from unittest import mock

# Import the module, not the TestCase: discovery would rerun it here.
from tests import test_environment_artifact as artifact_fixtures
from tests.harness import LocalFleet
from sandboxes.capabilities import ENVIRONMENT_RAFS_CAPABILITY, ENVIRONMENT_ROOT_CAPABILITY
from sandboxes.environment_artifact import OCI_IMAGE, attach_environment_to_image, canonical_bytes, publish_environment
from sandboxes.environment_dependencies import EnvironmentDependencyResolver
from sandboxes.environment_manifest import EnvironmentManifest
from sandboxes.gateway.image_roots import ImageRootsStore, retention_view
from sandboxes.gateway.placement import sandbox_required_capabilities
from sandboxes.sandbox import SandboxSpec

TEST_TIER = "contract"
D = {name: "sha256:" + name * 64 for name in "123456789"}


class ImageRootsTests(artifact_fixtures.EnvironmentArtifactTests):
    def store(self):
        return ImageRootsStore(self.root / "image-roots.sqlite3")

    def test_rows_move_converted_switched_released_and_journal_every_step(self):
        store = self.store()
        row = dict(config_digest=D["2"], old_root=D["3"], new_root=D["4"], wave="1", build_input=False)
        store.record_converted("managed/a", D["1"], **row)
        self.assertIsNone(store.dispatch_root("managed/a", D["1"]))  # Converted: the annotation decides.
        self.assertEqual(store.live_roots(), {D["4"]})
        store.transition("managed/a", D["1"], "switched")
        self.assertEqual(store.dispatch_root("managed/a", D["1"]), D["4"])
        with self.assertRaisesRegex(ValueError, "revert it first"):
            store.record_converted("managed/a", D["1"], **row)
        store.transition("managed/a", D["1"], "reverted")
        self.assertIsNone(store.dispatch_root("managed/a", D["1"]))
        self.assertEqual(store.live_roots(), {D["4"]})  # Kept, so it can switch again.
        store.transition("managed/a", D["1"], "switched")
        store.transition("managed/a", D["1"], "released")
        with self.assertRaisesRegex(ValueError, "cannot become"):
            store.transition("managed/a", D["1"], "reverted")
        self.assertEqual([entry[5] for entry in store.journal("managed/a")],
                         ["converted", "switched", "reverted", "switched", "released"])
        with self.assertRaises(KeyError):
            store.transition("managed/b", D["1"], "switched")
        self.assertEqual(ImageRootsStore(self.root / "image-roots.sqlite3").get("managed/a", D["1"])["state"],
                         "released")  # Reopening an existing file keeps it.
        # Retention keeps converted, switched and released roots, and stops counting
        # a dispatched image's annotation; it needs no table to exist.
        store.record_converted("managed/c", D["5"], config_digest=D["2"], old_root=D["6"], new_root=D["7"],
                               wave="1", build_input=True)
        self.assertEqual(retention_view(self.root / "images.sqlite"), ({D["4"], D["7"]}, {("managed/a", D["1"])}))
        self.assertEqual(retention_view(self.root / "elsewhere" / "images.sqlite"), (set(), set()))

    def test_the_resolver_dispatches_a_switched_root_and_its_closure(self):
        manifest, source = EnvironmentManifest(self.digest), self.component.source_image
        old = publish_environment(self.registry, source_image=source, environment=manifest,
                                  image_config={}, signing_key=self.key, tag="old",
                                  source_diff_ids=self.component.source_layers)
        new = publish_environment(self.registry, source_image=source, environment=manifest,
                                  image_config={"Cmd": ["/bin/new"]}, signing_key=self.key, tag="new",
                                  source_diff_ids=self.component.source_layers)
        self.client.manifests["image"] = canonical_bytes({"schemaVersion": 2, "mediaType": OCI_IMAGE,
                                                          "config": {"digest": source}, "layers": []})
        annotated = attach_environment_to_image(self.registry, image_repository="managed/a",
                                                image_reference="image", environment_digest=old)
        image = "registry.example/managed/a:latest@" + annotated
        roots = self.store()
        resolver = EnvironmentDependencyResolver(self.registry, image_roots=roots)
        self.assertEqual(resolver.root(image), old)
        roots.record_converted("managed/a", annotated, config_digest=source, old_root=old, new_root=new, wave="1",
                               build_input=False)
        self.assertEqual(resolver.root(image), old)
        roots.transition("managed/a", annotated, "switched")
        self.assertEqual(resolver.root(image), new)  # The cache never serves the closure from before.
        self.assertEqual({identity for *_, identity in resolver(image)}, {new, self.digest})
        roots.transition("managed/a", annotated, "reverted")
        self.assertEqual(resolver.root(image), old)

    def test_a_dispatched_root_requires_both_worker_capabilities(self):
        spec = SandboxSpec(id="s", image="r/a@" + D["1"], cpus=1, memory_mb=512)
        self.assertEqual(sandbox_required_capabilities(spec.to_dict()), ())
        pinned = SandboxSpec(id="s", image="r/a@" + D["1"], cpus=1, memory_mb=512, environment_root=D["2"])
        self.assertEqual(sandbox_required_capabilities(pinned.to_dict()),
                         (ENVIRONMENT_ROOT_CAPABILITY, ENVIRONMENT_RAFS_CAPABILITY))


class GatewayDispatchTests(unittest.TestCase):
    SPEC = {"cpus": 1, "memory_mb": 256, "disk_mb": 1024, "network": "none"}

    def test_a_create_with_its_dispatched_root_skips_the_node_pull(self):
        # The node's pull resolves the annotation: after release, the deleted
        # old root. A create pinned to the dispatched root attaches it itself.
        from sandboxes.control_plane import ControlPlaneHandler
        roots = SimpleNamespace(dispatch_root=lambda repository, digest: D["5"] if repository == "managed/a" else None)
        pulls = []
        handler = SimpleNamespace(
            services=SimpleNamespace(registry_refs=SimpleNamespace(
                dependency_resolver=SimpleNamespace(image_roots=roots), requires_digest_identity=lambda image: False)),
            create_image_pull_tasks=SimpleNamespace(run=lambda key, pull: pulls.append(key)),
            dispatch_environment_roots=True)
        handler._dispatched_root = lambda image: ControlPlaneHandler._dispatched_root(handler, image)
        heartbeat = SimpleNamespace(job_id="j", node_epoch="e", node_url="http://n", images=[], image_cache=None)
        image = "10.42.0.2:5000/managed/a@" + D["1"]
        self.assertIsNone(ControlPlaneHandler._ensure_image_for_create(handler, heartbeat, image, D["5"]))
        self.assertEqual(pulls, [])
        with mock.patch("sandboxes.control_plane.heartbeat_has_image", return_value=False):
            ControlPlaneHandler._ensure_image_for_create(handler, heartbeat, image, D["6"])  # Not its dispatched root.
            ControlPlaneHandler._ensure_image_for_create(handler, heartbeat, image)
        self.assertEqual(len(pulls), 2)

    def test_clients_cannot_choose_a_root_and_only_capable_workers_take_one(self):
        with LocalFleet(nodes=1) as fleet:
            handler = fleet.gateway.RequestHandlerClass
            mapped = {fleet.image: D["7"]}
            handler.dispatch_environment_roots = True
            handler.services.registry_refs.dependency_resolver = SimpleNamespace(
                root=lambda image: next((root for name, root in mapped.items() if image.startswith(name)), None))
            chosen = fleet.request("POST", "/v1/sandboxes", token="sandbox", payload={
                "id": "chosen", "image": fleet.image, "environment_root": D["8"], **self.SPEC})
            self.assertEqual(chosen.status, 400, chosen.body)
            self.assertIn("set by the gateway", chosen.json()["error"])
            # A dispatched root needs a worker that reads RAFS components. Harness
            # workers do not, so none is capable.
            pinned = fleet.request("POST", "/v1/sandboxes", token="sandbox", payload={
                "id": "pinned", "image": fleet.image, **self.SPEC})
            self.assertEqual(pinned.status, 503, pinned.body)
            self.assertTrue(pinned.json()["retryable"])
            self.assertEqual(pinned.json()["error_code"], "no_ready_node", pinned.body)
            self.assertIsNone(fleet.route("pinned"))
            mapped.clear()  # No environment: nothing is pinned and nothing is required.
            plain = fleet.request("POST", "/v1/sandboxes", token="sandbox", payload={
                "id": "plain", "image": fleet.image, **self.SPEC})
            self.assertEqual(plain.status, 201, plain.body)
            self.assertNotIn("environment_root", fleet.route("plain").spec)


if __name__ == "__main__":
    unittest.main()
