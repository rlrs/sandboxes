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
from sandboxes.chunk_convert import STEPS, overlay_whiteouts, path_ordered_layer
from sandboxes.environment_artifact import (
    ENVIRONMENT_ANNOTATION, RafsEnvironmentComponent, annotated_image_manifest, load_environment, load_image_environment,
)

TEST_TIER = "contract"


class Crash(Exception):
    pass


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

    def test_repeated_uncompressed_blob_must_match_each_declared_diff_id(self):
        store = self.store()
        blob, diff_id = layer([("data", b"uncompressed")], compress=False)
        media_type = "application/vnd.oci.image.layer.v1.tar"
        push_image(store.client, "invalid", [(blob, diff_id), (blob, "sha256:" + "0" * 64)], media_type=media_type)
        with self.assertRaises(ValueError):
            store.converter.convert(REPOSITORY, "invalid")
        self.assertEqual(store.roots(), [])
        push_image(store.client, "valid", [(blob, diff_id)], media_type=media_type)
        result = store.converter.convert(REPOSITORY, "valid")
        self.assertEqual(load_environment(store.registry, result["root"]).source_image, result["source_image"])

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

    def test_convert_oci_tar_publishes_rafs_without_registry_oci_push(self):
        import io
        from sandboxes.environment_artifact import OCI_IMAGE, canonical_bytes, content_digest
        from sandboxes.images import DockerImageRuntime, ImageBuildSpec

        store = self.store()
        layer_blob, diff_id = layer([("hello/world.txt", b"direct rafs payload\n")])
        layer_digest = content_digest(layer_blob)
        config_bytes = canonical_bytes(
            {
                "architecture": "amd64",
                "os": "linux",
                "config": {"Cmd": ["/bin/sh"]},
                "rootfs": {"type": "layers", "diff_ids": [diff_id]},
            }
        )
        config_digest = content_digest(config_bytes)
        manifest_bytes = canonical_bytes(
            {
                "schemaVersion": 2,
                "mediaType": OCI_IMAGE,
                "config": {
                    "mediaType": "application/vnd.oci.image.config.v1+json",
                    "digest": config_digest,
                    "size": len(config_bytes),
                },
                "layers": [
                    {
                        "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                        "digest": layer_digest,
                        "size": len(layer_blob),
                    }
                ],
            }
        )
        manifest_digest = content_digest(manifest_bytes)
        index_bytes = canonical_bytes(
            {
                "schemaVersion": 2,
                "manifests": [
                    {
                        "mediaType": OCI_IMAGE,
                        "digest": manifest_digest,
                        "size": len(manifest_bytes),
                        "platform": {"os": "linux", "architecture": "amd64"},
                    }
                ],
            }
        )

        oci_tar = store.root / "image.oci.tar"
        with tarfile.open(oci_tar, "w") as writer:
            for name, data in (
                ("oci-layout", b'{"imageLayoutVersion":"1.0.0"}'),
                ("index.json", index_bytes),
                ("blobs/sha256/" + manifest_digest[7:], manifest_bytes),
                ("blobs/sha256/" + config_digest[7:], config_bytes),
                ("blobs/sha256/" + layer_digest[7:], layer_blob),
            ):
                info = tarfile.TarInfo(name)
                info.size = len(data)
                writer.addfile(info, io.BytesIO(data))

        result = store.converter.convert_oci_tar(oci_tar)
        self.assertEqual(result["source_image"], config_digest)
        self.assertTrue(result["root"].startswith("sha256:"))
        self.assertTrue(result["image_manifest"].startswith("sha256:"))
        # No OCI blobs or manifests were pushed to the image repository.
        self.assertEqual(store.client.tags.get(REPOSITORY, {}), {})
        self.assertNotIn(layer_digest, store.client.blobs)
        # A registry-backed build of the same input must have the same immutable identities.
        store.client.blobs[config_digest] = config_bytes
        store.client.blobs[layer_digest] = layer_blob
        store.client.put_manifest(REPOSITORY, "original", manifest_bytes, media_type=OCI_IMAGE)
        attached = store.converter.convert(REPOSITORY, "original", attach_tag="copy")
        for field in ("root", "image_manifest", "source_image", "components"):
            self.assertEqual(attached[field], result[field])

        # BuildKit command for direct-RAFS exports local OCI tar without --push.
        rt = DockerImageRuntime(dry_run=True, buildx_direct_push=True, buildx_builder="ucloud")
        cmd = rt.build_command(
            ImageBuildSpec(id="import-test", context_path="/tmp/ctx", tag="10.42.0.2:5000/ucloud-managed/import-test:latest"),
            push=False,
            oci_output=oci_tar,
        )
        self.assertIn("--output", cmd)
        self.assertIn(f"type=oci,dest={oci_tar}", cmd)
        self.assertNotIn("--push", cmd)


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

    def test_a_layer_out_of_path_order_is_rewritten_in_order(self):
        # OpenSWE's slim layers: whiteouts first, then './' directories, then a return to r/.
        upper = self.tars(layer([("t/.wh.keep", b""), ("./t", "dir"), ("r/a/.wh.X", b""), ("./r", "dir"),
                                 ("z/data", b"d"), ("q/link", ("link", "z/data")), ("z/late", ("link", "z/data"))]))[0]
        ordered = self.root / "ordered.tar"
        self.assertTrue(path_ordered_layer(upper, ordered))
        members = read(ordered)
        self.assertEqual(list(members), ["q/link", "./r", "r/a/.wh.X", "./t", "t/.wh.keep", "z/data", "z/late"])
        self.assertTrue(members["q/link"].isfile() and members["z/data"].linkname == "q/link")
        self.assertEqual(members["z/late"].linkname, "q/link")
        self.assertFalse(path_ordered_layer(ordered, self.root / "again.tar"))
        self.assertFalse((self.root / "again.tar").exists())

    def test_path_ordered_layer_rewrites_long_pax_hardlink_headers(self):
        # Paths >100 bytes carry PAX 'path'/'linkpath' headers; swapping a hardlink
        # ahead of its target must clear stale PAX headers so tar readers and
        # nydus-image resolve the swapped primary and link targets accurately.
        long_target = (
            "bingo/node_modules/.pnpm/istanbul-reports@3.1.7/node_modules/"
            "istanbul-reports/lib/html-spa/assets/sort-arrow-sprite.png"
        )
        long_link = (
            "bingo/node_modules/.pnpm/istanbul-reports@3.1.7/node_modules/"
            "istanbul-reports/lib/html/assets/sort-arrow-sprite.png"
        )
        self.assertGreater(len(long_target), 100)
        self.assertGreater(len(long_link), 100)
        source = self.tars(layer([(long_target, b"png-bytes"), (long_link, ("link", long_target))]))[0]
        ordered = self.root / "ordered-long.tar"
        self.assertTrue(path_ordered_layer(source, ordered))
        with tarfile.open(ordered) as reader:
            members = reader.getmembers()
            self.assertEqual([m.name for m in members], [long_link, long_target])
            self.assertTrue(members[0].isfile())
            self.assertEqual(reader.extractfile(members[0]).read(), b"png-bytes")
            self.assertTrue(members[1].islnk())
            self.assertEqual(members[1].linkname, long_link)
        self.assertFalse(path_ordered_layer(ordered, self.root / "ordered-long-again.tar"))

    def test_failed_layer_conversion_releases_claim_and_reports_stderr(self):
        store = ChunkStoreFixture(self, signer=signing())
        images = sample_images(store.client)
        bad_script = self.root / "fake-nydus-fail.sh"
        bad_script.write_text("#!/bin/sh\necho 'synthetic nydus failure detail' >&2\nexit 1\n")
        bad_script.chmod(0o755)
        failing = dataclasses.replace(store.converter, nydus_image=str(bad_script), owner="builder-a")
        with self.assertRaises(RuntimeError) as raised:
            failing.convert(REPOSITORY, "a")
        self.assertIn("synthetic nydus failure detail", str(raised.exception))
        # Another builder can claim the same layer immediately instead of waiting out the lease.
        other = dataclasses.replace(store.converter, owner="builder-b")
        result = other.convert(REPOSITORY, "a")
        self.assertEqual(result["source_image"], images[0][1])

    def test_overlay_whiteouts_for_per_layer_stacking(self):
        source = self.tars(layer([("d/.wh.x", b""), ("e/.wh..wh..opq", b""), ("e/new", b"5")], compress=False))[0]
        overlay_whiteouts(source, self.root / "overlay.tar")
        members = read(self.root / "overlay.tar")
        self.assertTrue(members["d/x"].ischr() and (members["d/x"].devmajor, members["d/x"].devminor) == (0, 0))
        self.assertEqual(members["e"].pax_headers.get("SCHILY.xattr.trusted.overlay.opaque"), "y")
        self.assertNotIn("e/.wh..wh..opq", members)

    def test_derived_manifests_drop_the_old_root_annotation(self):
        document = {"schemaVersion": 2, "annotations": {ENVIRONMENT_ANNOTATION: "sha256:" + "1" * 64, "keep": "1"}}
        root = "sha256:" + "2" * 64
        derived = json.loads(annotated_image_manifest(document, root))
        self.assertEqual(derived, {"schemaVersion": 2, "annotations": {"keep": "1", ENVIRONMENT_ANNOTATION: root}})
        self.assertEqual(document["annotations"][ENVIRONMENT_ANNOTATION], "sha256:" + "1" * 64)


if __name__ == "__main__":
    unittest.main()
