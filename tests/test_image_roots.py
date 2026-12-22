"""Chunk store on the gateway: the image_roots table and journal, the
resolver's dispatched root, and placement's capability requirement."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest import mock

# Import the module, not the TestCase: discovery would rerun it here.
from tests import test_environment_artifact as artifact_fixtures
from tests.harness import LocalFleet
from tests.support import postgres_routing_file
from sandboxes.capabilities import ENVIRONMENT_RAFS_CAPABILITY, ENVIRONMENT_ROOT_CAPABILITY
from sandboxes.environment_artifact import OCI_IMAGE, attach_environment_to_image, canonical_bytes, publish_environment
from sandboxes.environment_dependencies import EnvironmentDependencyResolver
from sandboxes.environment_manifest import EnvironmentManifest
from sandboxes.gateway.image_roots import ImageRootsStore, retention_view
from sandboxes.gateway.placement import sandbox_required_capabilities
from sandboxes.sandbox import SandboxSpec

TEST_TIER = "contract"
D = {name: "sha256:" + name * 64 for name in "123456789"}


class ImagePublicationTests(unittest.TestCase):
    def test_stale_cleanup_keeps_a_replacement_with_the_same_id_and_tag(self):
        from dataclasses import replace
        from sandboxes.gateway.image_resolution import GatewayImageStore
        from sandboxes.image_models import ImageRecord
        from sandboxes.models import utc_now

        root = self.enterContext(TemporaryDirectory())
        catalog = GatewayImageStore(postgres_routing_file(self, Path(root) / "routes.sqlite"))
        now = utc_now()
        original = catalog.upsert(ImageRecord("a", "registry.example/a:latest", "build:a", "available",
                                              now, now, pushed=True, manifest_digest=D["1"]))
        replacement = catalog.upsert(replace(original, manifest_digest=D["2"]))
        self.assertEqual(catalog.delete_unchanged([original]), [])
        self.assertEqual(catalog.get("a"), replacement)

    def test_concurrent_publications_keep_both_tags_and_one_release(self):
        root = self.enterContext(TemporaryDirectory())
        store = ImageRootsStore(postgres_routing_file(self, Path(root) / "routes.sqlite"))
        key = "managed/import", D["1"]

        def publish(tag):
            return store.publish(*key, root=D["2"], config_digest=D["3"], wave="import", direct_tag=tag)

        with ThreadPoolExecutor(max_workers=4) as pool:
            self.assertTrue(all(pool.map(publish, ["latest", "stable"] * 4)))
        self.assertEqual(store.dispatch_root(*key), D["2"])
        for tag in ("latest", "stable"):
            self.assertEqual(store.released_digest(key[0], tag), D["1"])
        self.assertEqual(store.oci_released(), {key: 0})
        self.assertEqual([entry[5] for entry in store.journal(key[0])],
                         ["converted", "switched", "released", "released"])


class ImageRootsTests(artifact_fixtures.EnvironmentArtifactTests):
    def store(self):
        return ImageRootsStore(postgres_routing_file(self, self.root / "routes.sqlite"))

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
        self.assertFalse(store.publish("managed/a", D["1"], root=D["3"], config_digest=D["2"], wave="recipe"))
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
        self.assertEqual(ImageRootsStore(self.root / "routes.sqlite").get("managed/a", D["1"])["state"],
                         "released")  # Reopening an existing routing authority keeps it.
        # Retention keeps converted, switched and released roots, and stops counting
        # a dispatched image's annotation; it needs no table to exist.
        store.record_converted("managed/c", D["5"], config_digest=D["2"], old_root=D["6"], new_root=D["7"],
                               wave="1", build_input=True)
        self.assertEqual(retention_view(self.root / "routes.sqlite"), ({D["4"], D["7"]}, {("managed/a", D["1"])}))
        self.assertEqual(retention_view(self.root / "elsewhere" / "routes.sqlite"), (set(), set()))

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

    def test_migrate_imports_legacy_gateway_sqlite_stores_idempotently(self):
        from contextlib import closing
        import json
        import sqlite3
        from sandboxes.gateway.image_recipes import ImageRecipeStore
        from sandboxes.gateway.image_resolution import GatewayImageStore
        from sandboxes.gateway.toolkits import ToolkitStore
        from sandboxes.images import ImageRecord
        from sandboxes.managed_registry import RegistryUsageStore
        from sandboxes.models import utc_now
        from sandboxes.routing import open_routing_store

        now = utc_now()
        with closing(sqlite3.connect(self.root / "registry-usage.sqlite")) as db, db:
            db.executescript("""
                CREATE TABLE registry_meta (singleton INTEGER PRIMARY KEY, generation INTEGER NOT NULL);
                CREATE TABLE registry_images (image_ref TEXT, repository TEXT, tag TEXT, last_used_at TEXT);
                CREATE TABLE registry_leases (repository TEXT, tag TEXT, owner TEXT, acquired_at TEXT,
                                              renewed_at TEXT, expires_at TEXT, digest TEXT);
            """)
            db.execute("INSERT INTO registry_meta VALUES (1, 7)")
            db.execute("INSERT INTO registry_images VALUES (?, ?, ?, ?)",
                       ("r/a:v1", "a", "v1", now.isoformat()))
            db.execute("INSERT INTO registry_leases VALUES (?, ?, ?, ?, ?, ?, ?)",
                       ("a", "v1", "owner:1", now.isoformat(), now.isoformat(), "", D["1"]))
        with closing(sqlite3.connect(self.root / "image-roots.sqlite3")) as db, db:
            db.executescript("""
                CREATE TABLE image_roots (repository TEXT, manifest_digest TEXT, config_digest TEXT,
                    old_root TEXT, new_root TEXT, wave TEXT, state TEXT, build_input INTEGER, updated REAL);
                CREATE TABLE image_roots_journal (seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL,
                    repository TEXT, manifest_digest TEXT, from_state TEXT, to_state TEXT, new_root TEXT, detail TEXT);
                CREATE TABLE image_tags (repository TEXT, tag TEXT, manifest_digest TEXT, recorded REAL);
                CREATE TABLE image_oci_releases (repository TEXT, manifest_digest TEXT, layer_bytes INTEGER, released REAL);
            """)
            db.execute("INSERT INTO image_roots VALUES (?, ?, ?, ?, ?, '1', 'released', 0, 1.0)",
                       ("managed/a", D["1"], D["2"], D["3"], D["4"]))
            db.execute("INSERT INTO image_tags VALUES ('managed/a', 'v1', ?, 1.0)", (D["1"],))
            db.execute("INSERT INTO image_roots_journal (at, repository, manifest_digest, from_state, to_state, "
                       "new_root, detail) VALUES (1.0, 'managed/a', ?, NULL, 'released', ?, 'seed')", (D["1"], D["4"]))
        with closing(sqlite3.connect(self.root / "toolkits.sqlite3")) as db, db:
            db.executescript("""
                CREATE TABLE toolkits (name TEXT, tag TEXT, root TEXT, recorded REAL);
                CREATE TABLE toolkit_roots (name TEXT, root TEXT, recorded REAL);
                CREATE TABLE toolkit_compositions (image_root TEXT, toolkits TEXT, root TEXT, recorded REAL);
            """)
            db.execute("INSERT INTO toolkits VALUES ('vf-agents', 'latest', ?, 1.0)", (D["5"],))
            db.execute("INSERT INTO toolkit_roots VALUES ('vf-agents', ?, 1.0)", (D["5"],))
        with closing(sqlite3.connect(self.root / "image-recipes.sqlite3")) as db, db:
            db.executescript("""
                CREATE TABLE recipes (name TEXT, image_id TEXT, retention TEXT, registered REAL, environment TEXT, source TEXT);
                CREATE TABLE recipe_images (image_id TEXT, recipe_sha256 TEXT, recipe TEXT, state TEXT, build_id TEXT,
                    error TEXT, attempts INTEGER, changed REAL, oci TEXT, kind TEXT, base TEXT);
                CREATE TABLE name_tasks (environment TEXT, task_id TEXT, name TEXT);
            """)
            db.execute("INSERT INTO recipe_images VALUES ('prepared-1', 'abc', '{\"reference\":\"m/a@sha256:1\"}', "
                       "'ready', NULL, NULL, 0, 1.0, 'present', 'prepared', NULL)")
            db.execute("INSERT INTO recipes VALUES ('demo:1', 'prepared-1', 'cached', 1.0, 'env1', '{}')")
            db.execute("INSERT INTO name_tasks VALUES ('env1', 't1', 'demo:1')")
        rec = ImageRecord(id="img-1", tag="r/a:v1", source="build:1", state="available",
                          created_at=now, updated_at=now, pushed=True)
        with closing(sqlite3.connect(self.root / "images.sqlite")) as db, db:
            db.execute("CREATE TABLE image_state_v1_images (record_id TEXT PRIMARY KEY, record_json TEXT NOT NULL)")
            db.execute("INSERT INTO image_state_v1_images VALUES (?, ?)", (rec.id, json.dumps(rec.to_dict())))

        routing_file = postgres_routing_file(self, self.root / "routes.sqlite")
        # Running migrate a second time stays idempotent (no duplicate journal rows).
        open_routing_store(routing_file).migrate()
        usage = RegistryUsageStore(routing_file).snapshot()
        self.assertEqual(usage.generation, 7)
        self.assertIn(("a", "v1", "owner:1"), usage.leases)
        roots = ImageRootsStore(routing_file)
        self.assertEqual(roots.dispatch_root("managed/a", D["1"]), D["4"])
        self.assertEqual(roots.released_digest("managed/a", "v1"), D["1"])
        self.assertEqual(len(roots.journal("managed/a")), 1)
        self.assertEqual(ToolkitStore(routing_file).resolve("vf-agents", "latest"), D["5"])
        self.assertEqual(ImageRecipeStore(routing_file).task_ids("env1"), (["t1"], {}))
        self.assertEqual(GatewayImageStore(routing_file).get("img-1").tag, "r/a:v1")


class GatewayDispatchTests(unittest.TestCase):
    SPEC = {"cpus": 1, "memory_mb": 256, "disk_mb": 1024, "network": "none"}

    def test_a_create_with_its_dispatched_root_skips_the_node_pull(self):
        # The node's pull resolves the annotation: after release, the deleted
        # old root. A create pinned to the dispatched root attaches it itself.
        from sandboxes.gateway.state import GatewayState
        roots = SimpleNamespace(dispatch_root=lambda repository, digest: D["5"] if repository == "managed/a" else None)
        pulls = []
        state = SimpleNamespace(
            services=SimpleNamespace(registry_refs=SimpleNamespace(
                dependency_resolver=SimpleNamespace(image_roots=roots), requires_digest_identity=lambda image: False)),
            create_image_pull_tasks=SimpleNamespace(run=lambda key, pull: pulls.append(key)),
            dispatch_environment_roots=True)
        state.dispatched_root = lambda image: GatewayState.dispatched_root(state, image)
        heartbeat = SimpleNamespace(job_id="j", node_epoch="e", node_url="http://n", images=[], image_cache=None)
        image = "10.42.0.2:5000/managed/a@" + D["1"]
        self.assertIsNone(GatewayState.ensure_image_for_create(state, heartbeat, image, D["5"]))
        self.assertEqual(pulls, [])
        with mock.patch("sandboxes.gateway.fleet.heartbeat_has_image", return_value=False):
            GatewayState.ensure_image_for_create(state, heartbeat, image, D["6"])  # Not its dispatched root.
            GatewayState.ensure_image_for_create(state, heartbeat, image)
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
