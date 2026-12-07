"""The converter and packer: dedupe, idempotency, crash injection at every
write-path step (design §3), granularity, and the tree verifier."""
import dataclasses
import hashlib
import json
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from tests.chunk_store_support import (REPOSITORY, ChunkStoreFixture, layer, pseudo_random, push_image,
                                       sample_images, signing)
from sandboxes import chunk_convert, chunk_index, chunk_store
from sandboxes.chunk_convert import (STEPS, compare_trees, expected_tree, overlay_whiteouts,
                                            path_ordered_layer, strip_environment_annotation)
from sandboxes.environment_artifact import (ENVIRONMENT_ANNOTATION, RafsEnvironmentComponent, load_image_environment,
                                                   load_environment)

TEST_TIER = "contract"


class Crash(Exception):
    pass


CONFIG = {"Entrypoint": [], "Cmd": [], "Env": [], "WorkingDir": "", "User": ""}


def commit_layer(root):
    """A filtered commit layer (uncompressed, sorted) over sample image A."""
    path = Path(root) / "commit.tar"
    blob, diff_id = layer([("etc", "dir"), ("etc/.wh.hosts", b""), ("opt", "dir"), ("opt/.wh..wh..opq", b""),
                           ("opt/fresh", pseudo_random("fresh", 40_000))], compress=False)
    path.write_bytes(blob)
    return path, diff_id


class ConverterTests(unittest.TestCase):
    def setUp(self):
        self.signer = signing()

    def store(self, **kwargs):
        store = ChunkStoreFixture(self, signer=self.signer, **kwargs)
        self.images = sample_images(store.client)
        return store

    def test_conversion_publishes_a_signed_root_and_dedupes_across_images(self):
        store = self.store()
        first = store.converter.convert(REPOSITORY, "a")
        environment = load_environment(store.registry, first["root"])
        self.assertEqual(environment.source_image, self.images[0][1])
        base = store.registry.load(environment.environment.base)
        self.assertIsInstance(base, RafsEnvironmentComponent)
        self.assertEqual((base.format["layout"], environment.environment.toolkits), ("image", ()))
        self.assertEqual(len(store.roots()), 1)
        packs_after_a, new_a = store.packs(), first["metrics"]["chunks_new"]
        store.converter.metrics.clear()
        second = store.converter.convert(REPOSITORY, "b")
        # The base layer is reused through the layer cache; of B's top layer
        # only the chunks of its own file are new (the shared file is known).
        self.assertEqual(second["metrics"]["layers_reused"], 1)
        self.assertEqual(second["metrics"]["chunks_new"], 1)
        self.assertEqual(len(store.packs()), len(packs_after_a) + 1)
        self.assertGreater(new_a, 5)
        self.assertNotEqual(first["root"], second["root"])

    def test_a_layer_extends_a_chunk_store_root_without_any_oci(self):
        store = self.store()
        parent = store.converter.convert(REPOSITORY, "a")["root"]
        base = store.registry.load(load_environment(store.registry, parent).environment.base)
        tar, diff_id = commit_layer(store.root)
        config = {"Entrypoint": [], "Cmd": ["bash"], "Env": ["PATH=/bin", "A=1"], "WorkingDir": "/app", "User": ""}
        store.converter.metrics.clear()
        tags_before = set(store.client.tags)
        result = store.converter.extend(parent, tar, diff_id, image_config=config, repository="ucloud-managed/x")
        environment = load_environment(store.registry, result["root"])
        component = store.registry.load(environment.environment.base)
        self.assertEqual(component.source_layers, (*base.source_layers, diff_id))
        self.assertEqual((environment.source_image, environment.image_config), (result["config"], config))
        self.assertEqual(environment.environment.toolkits, ())
        written = json.loads(store.client.blobs[result["config"]])
        self.assertEqual(written["rootfs"]["diff_ids"], [*base.source_layers, diff_id])
        # Only the new file's chunk is packed; the parent's bootstrap is the merge's base.
        self.assertEqual(store.converter.metrics.get("chunks_new"), 1)
        devices = chunk_store.parse_bootstrap(self.bootstrap(store, component)).devices
        parent_devices = chunk_store.parse_bootstrap(self.bootstrap(store, base)).devices
        self.assertEqual([d[0] for d in devices[:-1]], [d[0] for d in parent_devices])
        # No image manifest: the new tags are the component's and the root's.
        self.assertEqual(sorted(tag.split("-")[0] + "-" + tag.split("-")[1] if tag.startswith("rafs-root") else
                                tag.split("-")[0] for tag in set(store.client.tags) - tags_before),
                         ["rafs", "rafs-root"])
        again = store.converter.extend(parent, tar, diff_id, image_config=config, repository="ucloud-managed/x")
        self.assertEqual(again["root"], result["root"])

    def test_a_layer_without_file_data_extends_a_root(self):
        # Directories and deletions only: no blob, so nydus-image merge writes its
        # 1 MiB default chunk size; the root keeps the parent's 256 KiB.
        store = self.store()
        parent = store.converter.convert(REPOSITORY, "a")["root"]
        path = Path(store.root) / "metadata-only.tar"
        blob, diff_id = layer([("opt", "dir"), ("opt/app", "dir"), ("etc/.wh.hosts", b"")], compress=False)
        path.write_bytes(blob)
        config = {"Entrypoint": [], "Cmd": ["bash"], "Env": [], "WorkingDir": "/", "User": ""}
        result = store.converter.extend(parent, path, diff_id, image_config=config, repository="ucloud-managed/x")
        component = store.registry.load(load_environment(store.registry, result["root"]).environment.base)
        bootstrap = self.bootstrap(store, component)
        self.assertEqual(chunk_store.bootstrap_chunk_size(bootstrap), chunk_store.CHUNK_BYTES)
        self.assertEqual(component.source_layers[-1], diff_id)

    def test_only_whole_image_chunk_store_roots_are_extended(self):
        store = ChunkStoreFixture(self, signer=self.signer, layout="layer")
        sample_images(store.client)
        parent = store.converter.convert(REPOSITORY, "a")["root"]
        tar, diff_id = commit_layer(store.root)
        with self.assertRaises(ValueError):
            store.converter.extend(parent, tar, diff_id, image_config=CONFIG, repository="ucloud-managed/x")

    @staticmethod
    def bootstrap(store, component):
        key = chunk_store.bootstrap_key(store.index.store.prefix, component.bootstrap["digest"][7:])
        compressed = store.objects.objects[key]
        return chunk_store.zstd_decompress(compressed, chunk_store.zstd_content_size(compressed, 1 << 30))

    def test_a_rerun_converges_on_the_same_root_without_new_packs(self):
        store = self.store()
        first = store.converter.convert(REPOSITORY, "a")
        objects = dict(store.objects.objects)
        store.converter.metrics.clear()
        again = store.converter.convert(REPOSITORY, "a")
        self.assertEqual(again["root"], first["root"])
        self.assertEqual(store.objects.objects, objects)
        self.assertNotIn("chunks_new", again["metrics"])

    def test_a_crash_at_every_step_leaves_no_visible_image_and_a_rerun_converges(self):
        reference = self.store().converter.convert(REPOSITORY, "a")["root"]
        for step in STEPS:
            store = self.store()
            seen = []

            def crash(name, step=step, **_):
                seen.append(name)
                if name == step and seen.count(name) == 1:
                    raise Crash(step)
            store.converter.step = crash
            with self.subTest(step=step):
                with self.assertRaises(Crash):
                    store.converter.convert(REPOSITORY, "a")
                if step != "root_published":
                    self.assertEqual(store.roots(), [])
                store.converter.step = None
                self.assertEqual(store.converter.convert(REPOSITORY, "a")["root"], reference)
                # Every chunk the root needs is committed and served.
                base = load_environment(store.registry, reference).environment.base
                self.assertEqual(store.index.reader.locator(base).epoch, 1)

    def test_converters_at_once_never_pack_a_chunk_twice(self):
        # x's layer and y's layer differ but share q. y starts while x holds q
        # (one chunk per pack, one id per reservation): y waits for x's commit.
        store = self.store()
        p, q = pseudo_random("p", 200_000), pseudo_random("q", 200_000)
        push_image(store.client, "x", [layer([("data", "dir"), ("data/p", p), ("data/q", q)])])
        push_image(store.client, "y", [layer([("other", "dir"), ("other/q", q)])])
        other, ran = dataclasses.replace(store.converter, step=None, metrics={}, owner="y"), []

        def step(name, **_):
            if name == "pack_committed" and not ran:
                ran.append(threading.Thread(target=lambda: ran.append(other.convert(REPOSITORY, "y"))))
                ran[0].start()
                for _ in range(500):  # y has asked for q while x still holds it.
                    if other.metrics.get("chunks_waited"):
                        break
                    time.sleep(0.01)
        store.converter.step = step
        # One upload in flight: q's pack waits behind p's, so x still holds q when y asks.
        with patch.object(chunk_store, "MAX_PACK_BYTES", 300_000), patch.object(chunk_convert, "LOOKUP_BATCH", 1), \
                patch.object(chunk_convert, "RESERVE_RETRY_SECONDS", 0.02), \
                patch.object(chunk_convert, "UPLOADS_IN_FLIGHT", 1):
            store.converter.convert(REPOSITORY, "x")
            ran[0].join(30)
        self.assertEqual(len(ran), 2)  # y finished.
        self.assertEqual(store.converter.metrics["chunks_new"], 2)
        self.assertNotIn("chunks_new", other.metrics)
        self.assertGreaterEqual(other.metrics["chunks_waited"], 1)
        connection = store.index.index._reader()
        packs, dead = connection.execute("SELECT COUNT(*), SUM(NOT EXISTS (SELECT 1 FROM chunks c WHERE c.pack = "
                                         "p.pack)) FROM packs p").fetchone()
        self.assertEqual((packs, dead), (len(store.packs()), 0))  # No pack is dead weight.
        self.assertEqual(connection.execute("SELECT COUNT(*) FROM reservations").fetchone(), (0,))

    def test_packs_upload_while_the_next_fills(self):
        store = self.store()
        push_image(store.client, "many", [layer([("d", "dir"), *((f"d/{n}", pseudo_random(f"m{n}", 200_000))
                                                                  for n in range(6))])])
        active, peak, guard, put = [0], [0], threading.Lock(), store.index.store.put_file

        def slow_put(*args, **kwargs):
            with guard:
                active[0] += 1
                peak[0] = max(peak[0], active[0])
            time.sleep(0.2)
            try:
                return put(*args, **kwargs)
            finally:
                with guard:
                    active[0] -= 1
        with patch.object(chunk_store, "MAX_PACK_BYTES", 300_000), \
                patch.object(store.index.store, "put_file", slow_put):
            result = store.converter.convert(REPOSITORY, "many")
        self.assertGreater(peak[0], 1)
        self.assertEqual(result["metrics"]["chunks_new"], 6)
        self.assertEqual(len(store.packs()), 6)  # Every pack committed before the layer.

    def test_a_dead_builders_reservation_lapses_and_the_chunk_is_packed(self):
        store = self.store()
        q = pseudo_random("q", 200_000)
        push_image(store.client, "y", [layer([("other", "dir"), ("other/q", q)])])
        chunk_id, waits = hashlib.sha256(q).digest(), []
        self.assertEqual(store.index.index.reserve([chunk_id], "ghost"), [chunk_index.RESERVED])

        def lapse(seconds):  # The ghost died: its hold runs out while y waits.
            waits.append(seconds)
            store.index.index.reserve([chunk_id], "ghost", now=time.time() - chunk_index.CHUNK_RESERVE_SECONDS)
        # Only the converter's own sleeps lapse the hold. Patching time.sleep itself
        # also caught subprocess's wait for nydus-image to exit, which lapsed it
        # before the converter ever asked.
        clock = SimpleNamespace(**{name: getattr(time, name) for name in dir(time) if not name.startswith("_")})
        clock.sleep = lapse
        with patch.object(chunk_convert, "time", clock):
            root = store.converter.convert(REPOSITORY, "y")["root"]
        self.assertEqual((waits, store.converter.metrics["chunks_waited"]), ([1.0], 1))
        self.assertEqual(store.converter.metrics["chunks_new"], 1)
        base = load_environment(store.registry, root).environment.base
        self.assertEqual(store.index.reader.locator(base).epoch, 1)  # Every chunk is committed.

    def test_an_attached_copy_lets_workers_resolve_the_new_root(self):
        store = self.store()
        original = dict(store.client.manifests)
        result = store.converter.convert(REPOSITORY, "a", attach_tag="a-rafs")
        root, environment = load_image_environment(store.registry, REPOSITORY, result["image_manifest"])
        self.assertEqual((root, environment.source_image), (result["root"], self.images[0][1]))
        self.assertEqual(store.client.tags["a"], self.images[0][0])  # The source tag is untouched.
        self.assertTrue(set(original) <= set(store.client.manifests))

    def test_layer_granularity_publishes_one_shared_component_per_layer(self):
        store = self.store(layout="layer")
        first = store.converter.convert(REPOSITORY, "a")
        second = store.converter.convert(REPOSITORY, "b")
        self.assertEqual(len(first["components"]), 2)
        self.assertEqual(first["components"][0], second["components"][0])  # The shared base layer.
        for digest in first["components"]:
            component = store.registry.load(digest)
            self.assertEqual((component.format["layout"], component.source_image), ("layer", None))

    def test_images_that_differ_from_their_config_are_refused(self):
        store = self.store()
        store.client.blobs[next(iter(store.client.blobs))] = b"tampered"
        with self.assertRaises(ValueError):
            for tag in ("a", "b"):
                store.converter.convert(REPOSITORY, tag)

    def test_zstd_oci_layers_convert_and_deduplicate_with_gzip(self):
        from compression import zstd as zstd_stream

        store = self.store()
        entries = [("etc", "dir"), ("etc/apex", b"payload " * 20_000), ("opt", "dir"), ("opt/bin", b"elf")]
        tar_bytes, diff_id = layer(entries, compress=False)
        gzip_blob, _ = layer(entries, compress=True)
        zstd_blob = zstd_stream.compress(tar_bytes)
        push_image(
            store.client,
            "apex-zstd",
            [(zstd_blob, diff_id)],
            media_type="application/vnd.oci.image.layer.v1.tar+zstd",
        )
        push_image(store.client, "apex-gzip", [(gzip_blob, diff_id)])

        first = store.converter.convert(REPOSITORY, "apex-zstd")
        base_zstd = load_environment(store.registry, first["root"]).environment.base
        self.assertEqual(store.registry.load(base_zstd).source_layers, (diff_id,))

        store.converter.metrics.clear()
        second = store.converter.convert(REPOSITORY, "apex-gzip")
        self.assertEqual(second["metrics"].get("layers_reused"), 1)
        self.assertNotIn("chunks_new", second["metrics"])
        self.assertEqual(
            load_environment(store.registry, second["root"]).environment.base,
            base_zstd,
        )

        # Corrupt zstd payload whose blob digest matches still fails cleanly.
        push_image(
            store.client,
            "apex-zstd-corrupt",
            [(b"not-a-zstd-frame", "sha256:" + "1" * 64)],
            media_type="application/vnd.oci.image.layer.v1.tar+zstd",
        )
        with self.assertRaises(ValueError):
            store.converter.convert(REPOSITORY, "apex-zstd-corrupt")

        # Valid zstd payload with wrong diff_id is refused.
        push_image(
            store.client,
            "apex-zstd-bad-diff",
            [(zstd_blob, "sha256:" + "0" * 64)],
            media_type="application/vnd.oci.image.layer.v1.tar+zstd",
        )
        with self.assertRaises(ValueError):
            store.converter.convert(REPOSITORY, "apex-zstd-bad-diff")


def read(path):
    with tarfile.open(path) as reader:
        return {member.name: member for member in reader}


class TreeTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def tars(self, *layers):
        paths = []
        for index, (blob, _) in enumerate(layers):
            paths.append(self.root / f"{index}.tar.gz")
            paths[-1].write_bytes(blob)
        return paths

    def test_expected_tree_applies_whiteouts_opaques_and_hardlinks(self):
        tars = self.tars(layer([("d/x", b"1"), ("d/y", b"2"), ("e/z", b"3"), ("f", b"4")]),
                         layer([("d/.wh.x", b""), ("e/.wh..wh..opq", b""), ("e/new", b"5"), ("g", ("link", "f"))]))
        tree = expected_tree(tars)
        self.assertEqual(sorted(tree), ["d/y", "e/new", "f", "g"])
        self.assertIsNotNone(tree["g"][-1])
        self.assertEqual(tree["g"][-1], tree["f"][-1])
        actual = {name: value[:-1] + (None,) for name, value in tree.items()}
        actual["g"] = actual["g"][:-1] + ("f",)
        actual["f"] = actual["f"][:-1] + ("f",)
        self.assertEqual(compare_trees(tree, actual), [])
        unlinked = {**actual, "g": actual["g"][:-1] + (None,)}
        self.assertEqual(compare_trees(tree, unlinked), ["hardlink groups differ: f,g"])
        broken = dict(actual)
        broken["d/y"] = ("file", 0o600) + broken["d/y"][2:]
        del broken["e/new"]
        self.assertEqual(len(compare_trees(tree, broken)), 2)

    def test_a_replaced_hardlink_member_leaves_its_group(self):
        # conda: lib/x.pyc is a link into pkgs/; a later layer rewrites lib/x.pyc.
        tars = self.tars(layer([("pkgs/x.pyc", b"old"), ("lib/x.pyc", ("link", "pkgs/x.pyc")),
                                ("pkgs/y", b"y"), ("lib/y", ("link", "pkgs/y")), ("lib/y2", ("link", "pkgs/y"))]),
                         layer([("lib/x.pyc", b"new"), ("pkgs/.wh.y", b"")]),
                         layer([("pkgs/z", b"z"), ("lib/z", ("link", "pkgs/z"))]))
        tree = expected_tree(tars)
        self.assertIsNone(tree["lib/x.pyc"][-1])
        self.assertEqual(tree["lib/y"][-1], tree["lib/y2"][-1])
        self.assertNotEqual(tree["lib/y"][-1], tree["lib/z"][-1])
        actual = {name: value[:-1] + (None,) for name, value in tree.items()}
        for name, label in (("lib/y", "lib/y"), ("lib/y2", "lib/y"), ("pkgs/z", "lib/z"), ("lib/z", "lib/z")):
            actual[name] = actual[name][:-1] + (label,)
        self.assertEqual(compare_trees(tree, actual), [])

    def test_a_layer_out_of_path_order_is_rewritten_in_order_with_the_same_tree(self):
        # OpenSWE's slim layers: whiteouts first, then './' directories, then a return to r/.
        lower = self.tars(layer([("r/a/X/f", b"x"), ("r/a/Y/g", b"y"), ("t/keep", b"k")]))
        upper = self.tars(layer([("t/.wh.keep", b""), ("./t", "dir"), ("r/a/.wh.X", b""), ("./r", "dir"),
                                 ("z/data", b"d"), ("q/link", ("link", "z/data")), ("z/late", ("link", "z/data"))]))[0]
        ordered = self.root / "ordered.tar"
        self.assertTrue(path_ordered_layer(upper, ordered))
        members = read(ordered)
        self.assertEqual(list(members), ["q/link", "./r", "r/a/.wh.X", "./t", "t/.wh.keep", "z/data", "z/late"])
        self.assertTrue(members["q/link"].isfile() and members["z/data"].linkname == "q/link")
        self.assertEqual(members["z/late"].linkname, "q/link")
        self.assertEqual(expected_tree(lower + [ordered]), expected_tree(lower + [upper]))
        self.assertFalse(path_ordered_layer(ordered, self.root / "again.tar"))
        self.assertFalse((self.root / "again.tar").exists())

    def test_overlay_whiteouts_for_per_layer_stacking(self):
        source = self.tars(layer([("d/.wh.x", b""), ("e/.wh..wh..opq", b""), ("e/new", b"5")], compress=False))[0]
        overlay_whiteouts(source, self.root / "overlay.tar")
        members = read(self.root / "overlay.tar")
        self.assertTrue(members["d/x"].ischr() and (members["d/x"].devmajor, members["d/x"].devminor) == (0, 0))
        self.assertEqual(members["e"].pax_headers.get("SCHILY.xattr.trusted.overlay.opaque"), "y")
        self.assertNotIn("e/.wh..wh..opq", members)

    def test_derived_manifests_drop_the_old_root_annotation(self):
        document = {"schemaVersion": 2, "annotations": {ENVIRONMENT_ANNOTATION: "sha256:" + "1" * 64, "keep": "1"}}
        self.assertEqual(strip_environment_annotation(document), {"schemaVersion": 2, "annotations": {"keep": "1"}})
        self.assertEqual(strip_environment_annotation({"annotations": {ENVIRONMENT_ANNOTATION: "x"}}), {})


if __name__ == "__main__":
    unittest.main()
