"""The nydusd spike's store side: blob-toc conversions keep nydus's chunk bytes
and blob tails, and Go ``ucloud-stored`` rebuilds every blob byte-for-byte from packs."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest import mock
from urllib import request as urllib_request

from sandboxes.chunk_index import MissingChunks, http_range, http_request
from sandboxes.chunk_store_node import ChunkStoreClient, locator_objects
from sandboxes.environment_artifact import load_environment
from sandboxes.managed_registry import RegistryRequestError
from tests.chunk_store_support import NYDUS, REPOSITORY, ChunkStoreFixture, sample_images
from tests.support import REPO_ROOT, wait_until

TEST_TIER = "contract"
READ, WRITE = "r" * 32, "w" * 32


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _build_stored() -> tuple[TemporaryDirectory[str], Path]:
    tmp = TemporaryDirectory()
    binary = Path(tmp.name) / "ucloud-stored"
    env = {**os.environ, "CGO_ENABLED": "0", "GOTOOLCHAIN": "local"}
    res = subprocess.run(
        ["go", "build", "-o", str(binary), "."],
        cwd=str(REPO_ROOT / "runtime" / "stored"),
        env=env,
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        tmp.cleanup()
        raise RuntimeError(f"go build ucloud-stored failed:\n{res.stdout}\n{res.stderr}")
    return tmp, binary


def _start_stored_for_fixture(test: unittest.TestCase, binary: Path, store: ChunkStoreFixture, *, index_url: str = "") -> str:
    root = store.root / f"stored-{_free_port()}"
    root.mkdir(parents=True, exist_ok=True)
    read_tok, write_tok = root / "read.token", root / "write.token"
    for p, val in ((read_tok, READ), (write_tok, WRITE)):
        p.write_text(val + "\n", encoding="ascii")
        p.chmod(0o600)
    port = _free_port()
    cfg = {
        "endpoint": store.objects.endpoint,
        "bucket": store.objects.bucket,
        "region": store.objects.presigner.region,
        "prefix": "test/chunks",
        "access_key_id_env": "TEST_STORED_AK",
        "secret_access_key_env": "TEST_STORED_SK",
        "force_path_style": True,
        "index_url": index_url,
        "index_listen": "127.0.0.1:1",
        "index_database": str(root / "unused.sqlite"),
        "read_token_file": str(read_tok),
        "write_token_file": str(write_tok),
        "url_ttl_seconds": 3600,
        "nydusd": {"path": "/usr/local/libexec/nydusd", "sha256": "0" * 64},
        "store_node": {
            "url": f"http://127.0.0.1:{port}",
            "listen": f"127.0.0.1:{port}",
            "cache_dir": str(root / "cache"),
            "cache_bytes": 64 * 1024 ** 2,
            "extent_bytes": 1024 ** 2,
            "s3_concurrency": 4,
            "serve_index": False,
        },
    }
    cfg_path = root / "chunk-store.json"
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
    proc = subprocess.Popen(
        [str(binary), "--config", str(cfg_path)],
        env={
            **os.environ,
            "TEST_STORED_AK": store.objects.presigner.access_key_id,
            "TEST_STORED_SK": store.objects.presigner.secret_access_key,
        },
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    test.addCleanup(lambda: (proc.terminate(), proc.wait(timeout=5)))
    url = f"http://127.0.0.1:{port}"

    def ready() -> bool:
        try:
            with urllib_request.urlopen(f"{url}/healthz", timeout=1) as resp:
                return resp.status == 200
        except OSError:
            return False

    wait_until(ready, timeout=10)
    return url


@unittest.skipUnless(shutil.which("go"), "requires Go toolchain")
class VirtualBlobTests(unittest.TestCase):
    nydus = None
    _tmp: TemporaryDirectory[str]
    _binary: Path

    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp, cls._binary = _build_stored()

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmp.cleanup()

    def setUp(self):
        kept = TemporaryDirectory()
        self.addCleanup(kept.cleanup)
        self.kept = Path(kept.name)
        os.environ["FAKE_NYDUS_KEEP"] = kept.name
        self.addCleanup(os.environ.pop, "FAKE_NYDUS_KEEP", None)
        nydus = None
        if self.nydus:
            nydus = self.kept / "nydus-image-keep"
            nydus.write_text(
                f'#!/bin/sh\n{self.nydus} "$@" || exit $?\nwhile [ $# -gt 0 ]; do\n'
                f'  [ "$1" = -D ] && cp "$2"/* {self.kept}/ 2>/dev/null; shift\ndone\nexit 0\n'
            )
            nydus.chmod(0o755)
        self.store = ChunkStoreFixture(self, nydus=nydus and str(nydus))
        self.store.converter.nydusd_blobs = True
        sample_images(self.store.client)
        self.roots = [self.store.converter.convert(REPOSITORY, tag)["root"] for tag in ("a", "b")]
        self.url = _start_stored_for_fixture(self, self._binary, self.store, index_url=self.store.index.url)

    def blobs_kept(self):
        component = load_environment(self.store.registry, self.roots[0]).components[0][7:]
        return [(component, path.name) for path in sorted(self.kept.iterdir()) if len(path.name) == 64]

    def get(self, component, blob, start, length, token=READ, url=None):
        return http_range(
            f"{url or self.url}/v2/virtual/{component}/blobs/sha256:{blob}",
            start,
            length,
            headers={"Authorization": "Bearer " + token},
        )

    def test_every_blob_is_rebuilt_byte_for_byte(self):
        blobs = self.blobs_kept()
        self.assertGreaterEqual(len(blobs), 3)
        for component, blob in blobs:
            expected = (self.kept / blob).read_bytes()
            with self.subTest(blob=blob):
                status, headers, _ = http_request(
                    "HEAD",
                    f"{self.url}/v2/virtual/{component}/blobs/sha256:{blob}",
                    headers={"Authorization": "Bearer " + READ},
                    max_bytes=0,
                )
                self.assertEqual((status, int(headers["Content-Length"])), (200, len(expected)))
                self.assertEqual(self.get(component, blob, 0, len(expected)), expected)
                for start, length in ((1, 7), (len(expected) // 3, len(expected) // 2), (len(expected) - 50, 50)):
                    self.assertEqual(self.get(component, blob, start, length), expected[start : start + length])

    def test_registration_with_a_store_node_stores_layouts_and_the_locator(self):
        service = self.store.index.service
        service.store_url = "http://store-node"
        with mock.patch.object(service.index, "locate", wraps=service.index.locate) as locate:
            for root in self.roots:
                environment = load_environment(self.store.registry, root)
                component = self.store.registry.load(environment.components[0])
                self.store.index.writer.register(
                    environment.components[0], component.bootstrap["digest"], component.chunk_map
                )
            built = locate.call_count
            service._locators.clear()
            with mock.patch.object(service.store, "get", side_effect=OSError("S3 stalled")):
                locator = self.store.index.reader.locator(environment.components[0])
        self.assertGreater(built, 0)
        self.assertEqual(locate.call_count, built)
        self.assertTrue(all(url.startswith("http://store-node/") for _, url in locator.packs))
        # A store node with no index URL serves virtual blobs purely from stored .layout + .tail objects.
        no_index_url = _start_stored_for_fixture(self, self._binary, self.store, index_url="")
        for component_hex, blob in self.blobs_kept():
            expected = (self.kept / blob).read_bytes()
            with self.subTest(blob=blob):
                self.assertEqual(self.get(component_hex, blob, 0, len(expected), url=no_index_url), expected)

    def test_nydusd_attach_loads_only_what_nydusd_reads(self):
        from dataclasses import replace
        from sandboxes.chunk_store import ChunkMap, zstd_decompress
        from sandboxes.environment_rafs import load_nydusd_image, store_access, store_prefix
        self.store.index.service.store_url = self.url
        component_digest = load_environment(self.store.registry, self.roots[0]).components[0]
        loaded = self.store.registry.load(component_digest)
        self.store.index.writer.register(component_digest, loaded.bootstrap["digest"], loaded.chunk_map)
        client = ChunkStoreClient(self.url, WRITE)
        keys = [item["key"] for item in locator_objects(self.store.index.reader.locator(component_digest), self.url)]
        self.assertEqual(client.wait(client.warm([{"key": key} for key in keys])["job"], timeout=60)["failed"], 0)
        _reader, getter = store_access(self.url, READ)
        base = store_prefix(self.url) + "meta/"
        expected_boot = zstd_decompress(
            getter(base + loaded.bootstrap["digest"][7:] + ".boot.zst", loaded.bootstrap["size"] + (1 << 20)),
            loaded.bootstrap["size"],
        )
        expected_map = ChunkMap.decode(
            getter(base + loaded.chunk_map["digest"][7:] + ".map", loaded.chunk_map["size"])
        )
        with TemporaryDirectory() as meta:
            light = load_nydusd_image(component_digest, loaded, getter=getter, meta_root=meta, origin=self.url)
            self.assertEqual(light.path.read_bytes(), expected_boot)
            self.assertEqual((light.map.regions, light.image_size), (expected_map.regions, expected_map.device_size))
            light.close()
            self.assertFalse(light.path.exists())
            wrong = replace(loaded, chunk_map={**loaded.chunk_map, "digest": loaded.bootstrap["digest"]})
            with self.assertRaises((ValueError, RegistryRequestError)):
                load_nydusd_image(component_digest, wrong, getter=getter, meta_root=meta, origin=self.url)

    def test_warming_a_component_covers_its_blob_tails_and_layouts(self):
        self.store.index.service.store_url = self.url
        component = load_environment(self.store.registry, self.roots[0]).components[0]
        loaded = self.store.registry.load(component)
        self.store.index.writer.register(component, loaded.bootstrap["digest"], loaded.chunk_map)
        locator = self.store.index.reader.locator(component)
        plain = {item["key"] for item in locator_objects(locator, self.url)}
        full = {item["key"] for item in locator_objects(locator, self.url, READ)}
        extra = full - plain
        blobs = {blob for _, blob in self.blobs_kept()}
        self.assertTrue(extra and {key.split("/")[1].split(".")[0] for key in extra} <= blobs)
        self.assertEqual({key.rsplit(".", 1)[1] for key in extra}, {"tail", "layout"})
        client = ChunkStoreClient(self.url, WRITE)
        done = client.wait(client.warm([{"key": key, "ranges": None} for key in sorted(full)])["job"], timeout=60)
        self.assertEqual((done["state"], done["failed"]), ("complete", 0))

    def test_virtual_blobs_need_the_read_token_and_a_known_blob(self):
        component, blob = self.blobs_kept()[0]
        with self.assertRaises(RegistryRequestError) as caught:
            self.get(component, blob, 0, 10, token="x" * 32)
        self.assertEqual(caught.exception.status_code, 401)
        with self.assertRaises(RegistryRequestError):
            self.get(component, "0" * 64, 0, 10)


@unittest.skipUnless(NYDUS or shutil.which("nydus-image"), "needs nydus-image v2.4.5 (UCLOUD_TEST_NYDUS_IMAGE)")
class TailLivenessTests(unittest.TestCase):
    def test_chunks_only_a_blob_tail_names_are_live_with_the_root(self):
        store = ChunkStoreFixture(self, nydus=NYDUS or shutil.which("nydus-image"))
        store.converter.nydusd_blobs = True
        sample_images(store.client)
        component = store.registry.load(
            load_environment(store.registry, store.converter.convert(REPOSITORY, "a")["root"]).components[0]
        )
        gone, service = hashlib.sha256(b"x" * 5000).digest(), store.index.service
        self.assertNotIn(gone, service.chunk_map(component.chunk_map["digest"]).ids)
        self.assertIn(gone, [chunk for _, ids in service._blob_tails(component.bootstrap["digest"]) for chunk in ids])
        store.index.index._writer.execute("UPDATE chunks SET condemned = 1 WHERE id = ?", (gone,))
        with self.assertRaises(MissingChunks):
            service.register(
                {"component": "sha256:" + "c" * 64, "bootstrap": component.bootstrap["digest"], "chunk_map": component.chunk_map}
            )


class NydusdDeviceTests(unittest.TestCase):
    def test_a_refused_device_raises_its_own_error(self):
        from types import SimpleNamespace
        from sandboxes.environment_nydusd import NydusdDevice
        with TemporaryDirectory() as directory:
            path = Path(directory, "not-a-device")
            path.write_bytes(b"")
            image = SimpleNamespace(authenticate=lambda keys: None, bootstrap=SimpleNamespace(path=path))
            with self.assertRaisesRegex(ValueError, "real Linux NBD device"):
                NydusdDevice(path, image, None, trusted_keys={})

    def test_a_shared_cache_keeps_a_blob_until_its_last_image_detaches(self):
        from sandboxes.environment_nydusd import NydusdFactory
        with TemporaryDirectory() as directory:
            binary = Path(directory, "nydusd-bin")
            binary.write_bytes(b"pinned")
            with self.assertRaisesRegex(ValueError, "pinned sha256"):
                NydusdFactory(str(binary), "0" * 64, "http://store", "token", Path(directory, "nydusd"))
            factory = NydusdFactory(
                str(binary), hashlib.sha256(b"pinned").hexdigest(), "http://store", "token", Path(directory, "nydusd")
            )
            base, top = "a" * 64, "b" * 64
            for blob in (base, top):
                for suffix in (".blob.data", ".blob.meta"):
                    (factory.cache / (blob + suffix)).write_bytes(b"x")
            factory.acquire((base, top))
            factory.acquire((base,))
            factory.release((base, top))
            self.assertEqual(sorted(path.name[:1] for path in factory.cache.iterdir()), ["a", "a"])
            self.assertGreater(factory.cache_bytes(), 0)
            factory.release((base,))
            self.assertEqual(list(factory.cache.iterdir()), [])
            self.assertEqual(factory.cache_bytes(), 0)

    def test_only_a_blobs_first_daemon_starts_alone(self):
        from sandboxes.environment_nydusd import NydusdFactory
        with TemporaryDirectory() as directory:
            binary = Path(directory, "nydusd-bin")
            binary.write_bytes(b"pinned")
            factory = NydusdFactory(
                str(binary), hashlib.sha256(b"pinned").hexdigest(), "http://store", "token", Path(directory, "nydusd")
            )
            base, a, b = "a" * 64, "b" * 64, "c" * 64

            def attempt(blobs):
                done = threading.Event()
                thread = threading.Thread(target=lambda: (factory.starting(blobs).__enter__(), done.set()))
                thread.start()
                return done.wait(0.3), thread

            with factory.starting((base, a)):
                self.assertTrue(attempt((b,))[0])
                waited, thread = attempt((base, b))
                self.assertFalse(waited)
            thread.join(2)
            self.assertTrue(attempt((base, a))[0])
            factory.acquire((base,))
            factory.release((base,))
            with factory.starting((base,)):
                self.assertFalse(attempt((base,))[0])


@unittest.skipUnless(shutil.which("go"), "requires Go toolchain")
class ReencodedChunkTests(unittest.TestCase):
    _tmp: TemporaryDirectory[str]
    _binary: Path

    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp, cls._binary = _build_stored()

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmp.cleanup()

    def setUp(self):
        from tests.chunk_store_support import layer, pseudo_random, push_image
        kept = TemporaryDirectory()
        self.addCleanup(kept.cleanup)
        self.kept = Path(kept.name)
        os.environ["FAKE_NYDUS_KEEP"] = kept.name
        self.addCleanup(os.environ.pop, "FAKE_NYDUS_KEEP", None)
        self.store = ChunkStoreFixture(self)
        barely = pseudo_random("barely", 250_000) + b"\0" * 6000
        self.shared = layer([("opt", "dir"), ("opt/shared.bin", barely)])
        push_image(self.store.client, "old", [layer([("etc", "dir"), ("etc/old", b"x")]), self.shared])
        push_image(
            self.store.client,
            "new",
            [
                layer([("etc", "dir"), ("etc/new", b"y")]),
                layer([("opt", "dir"), ("opt/shared.bin", barely), ("opt/own", pseudo_random("own", 9000))]),
            ],
        )
        push_image(self.store.client, "again", [layer([("srv", "dir"), ("srv/x", b"z")]), self.shared])
        self.store.converter.convert(REPOSITORY, "old")
        self.url = _start_stored_for_fixture(self, self._binary, self.store, index_url=self.store.index.url)
        self.store.converter.nydusd_blobs = True

    def rebuilt(self, blob: str, *, url: str | None = None) -> bytes:
        status, _, payload = http_request(
            "GET",
            f"{url or self.url}/v2/virtual/{'0' * 64}/blobs/sha256:{blob}",
            headers={"Authorization": "Bearer " + READ},
            max_bytes=16 * 1024 ** 2,
        )
        self.assertEqual(status, 200)
        return payload

    def test_a_nydusd_conversion_restores_nydus_encoding_and_old_roots_still_read(self):
        before = set(self.kept.iterdir())
        result = self.store.converter.convert(REPOSITORY, "new")
        self.assertGreaterEqual(result["metrics"].get("chunks_reencoded", 0), 1)
        for blob in sorted(set(self.kept.iterdir()) - before):
            with self.subTest(blob=blob.name):
                self.assertEqual(self.rebuilt(blob.name), blob.read_bytes())

    def test_a_reused_layer_with_a_misencoded_chunk_is_converted_again(self):
        from sandboxes.chunk_convert import RafsConverter
        self.store.index.service.store_url = "http://store-node"
        before = set(self.kept.iterdir())
        with mock.patch.object(RafsConverter, "_misencoded", return_value=set()):
            self.store.converter.convert(REPOSITORY, "again")
        broken = sorted(set(self.kept.iterdir()) - before)
        with self.assertRaises(RegistryRequestError):
            [self.rebuilt(blob.name) for blob in broken]
        self.store.converter.metrics.clear()
        self.store.converter.convert(REPOSITORY, "again")
        self.assertEqual(self.store.converter.metrics.get("layers_repaired"), 1)
        fresh_url = _start_stored_for_fixture(self, self._binary, self.store, index_url=self.store.index.url)
        self.assertTrue(all(self.store.objects.stat(f"test/chunks/meta/{blob.name}.layout") for blob in broken))
        for blob in broken:
            with self.subTest(blob=blob.name):
                self.assertEqual(self.rebuilt(blob.name, url=fresh_url), blob.read_bytes())


if __name__ == "__main__":
    unittest.main()
