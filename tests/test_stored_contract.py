"""Cross-language contract tests: Python clients & on-disk formats vs Go ucloud-stored."""

from __future__ import annotations

import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import unittest
from urllib import request as urllib_request

from sandboxes.chunk_index import (
    BUSY,
    KNOWN,
    RESERVED,
    ChunkIndex,
    ChunkIndexClient,
)
from sandboxes.chunk_store import (
    BLOCK,
    RAW,
    ChunkMap,
    PackWriter,
    bootstrap_key,
    chunk_map_key,
    encode_tail,
    pack_key,
    tail_key,
    zstd_compress,
)
from sandboxes.chunk_store_node import ChunkStoreClient, ExtentCache, object_key
from tests.support import REPO_ROOT, wait_until

TEST_TIER = "contract"

READ_TOKEN = "r" * 48
WRITE_TOKEN = "w" * 48


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _minimal_bootstrap(blob_id: str) -> bytes:
    """Minimal valid RAFS v6 bootstrap with one extra device slot."""
    buf = bytearray(2 * BLOCK)
    struct.pack_into("<I", buf, 1024, 0xE0F5E1E2)
    buf[1024 + 12] = 12  # blkszbits
    struct.pack_into("<HH", buf, 1024 + 86, 1, 16)  # extra_devices=1, devt_slotoff=16 (offset 2048)
    struct.pack_into("<Q", buf, 1024 + 128, 0x8 | 0x80)  # SHA256 | ZSTD
    struct.pack_into("<I", buf, 1024 + 128 + 20, 256 * 1024)
    tag = blob_id.encode("ascii").ljust(64, b"\x00")
    struct.pack_into("<64sII", buf, 16 * 128, tag, 1, 2)
    return bytes(buf)


class _FakeS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.lock = threading.Lock()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:
                pass

            def _key(self) -> str:
                path = self.path.split("?", 1)[0]
                return path.removeprefix("/test-bucket/")

            def do_HEAD(self) -> None:  # noqa: N802
                with owner.lock:
                    data = owner.objects.get(self._key())
                if data is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()

            def do_PUT(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                with owner.lock:
                    owner.objects[self._key()] = body
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_GET(self) -> None:  # noqa: N802
                with owner.lock:
                    data = owner.objects.get(self._key())
                if data is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                rng = self.headers.get("Range")
                if not rng:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return
                spec = rng.removeprefix("bytes=")
                start_s, end_s = spec.split("-", 1)
                if not start_s:
                    n = int(end_s)
                    first, last = max(0, len(data) - n), len(data) - 1
                else:
                    first = int(start_s)
                    last = len(data) - 1 if not end_s else min(int(end_s), len(data) - 1)
                chunk = data[first : last + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {first}-{last}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class _FakePkgUpstream:
    def __init__(self) -> None:
        self.hits = 0
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:
                pass

            def do_GET(self) -> None:  # noqa: N802
                owner.hits += 1
                body = f"pkg:{self.path}".encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@unittest.skipUnless(shutil.which("go"), "requires Go toolchain")
class StoredContractTests(unittest.TestCase):
    binary: Path
    build_tmp: tempfile.TemporaryDirectory[str]

    @classmethod
    def setUpClass(cls) -> None:
        cls.build_tmp = tempfile.TemporaryDirectory()
        cls.binary = Path(cls.build_tmp.name) / "ucloud-stored"
        env = {**os.environ, "CGO_ENABLED": "0", "GOTOOLCHAIN": "local"}
        subprocess.run(
            ["go", "build", "-o", str(cls.binary), "."],
            cwd=str(REPO_ROOT / "runtime" / "stored"),
            env=env,
            check=True,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.build_tmp.cleanup()

    def test_python_clients_and_on_disk_formats_interoperate_with_ucloud_stored(self) -> None:
        s3 = _FakeS3()
        pkg_up = _FakePkgUpstream()
        self.addCleanup(s3.close)
        self.addCleanup(pkg_up.close)

        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw).resolve()
            read_tok = root / "read.token"
            write_tok = root / "write.token"
            read_tok.write_text(READ_TOKEN + "\n", encoding="ascii")
            write_tok.write_text(WRITE_TOKEN + "\n", encoding="ascii")
            read_tok.chmod(0o600)
            write_tok.chmod(0o600)

            store_port = _free_port()
            index_port = _free_port()
            pkg_port = _free_port()
            cache_dir = root / "cache"
            index_db = root / "index.sqlite"
            pkg_dir = root / "pkg-cache"

            cfg = {
                "endpoint": s3.url,
                "bucket": "test-bucket",
                "region": "us-east-1",
                "prefix": "store",
                "access_key_id_env": "TEST_S3_AK",
                "secret_access_key_env": "TEST_S3_SK",
                "force_path_style": True,
                "index_url": f"http://127.0.0.1:{index_port}",
                "index_listen": f"127.0.0.1:{index_port}",
                "index_database": str(index_db),
                "read_token_file": str(read_tok),
                "write_token_file": str(write_tok),
                "url_ttl_seconds": 3600,
                "nydusd": {"path": "/usr/local/libexec/ucloud-sandboxes/nydusd", "sha256": "0" * 64},
                "store_node": {
                    "url": f"http://127.0.0.1:{store_port}",
                    "listen": f"127.0.0.1:{store_port}",
                    "cache_dir": str(cache_dir),
                    "cache_bytes": 64 * 1024 * 1024,
                    "extent_bytes": 1024 * 1024,
                    "s3_concurrency": 8,
                    "serve_index": True,
                    "replica": False,
                    "package_cache": {
                        "listen": f"127.0.0.1:{pkg_port}",
                        "url": f"http://127.0.0.1:{pkg_port}",
                        "cache_dir": str(pkg_dir),
                        "max_bytes": 16 * 1024 * 1024,
                        "upstreams": {"archive.ubuntu.com": pkg_up.url},
                        "index_seconds": 60,
                    },
                },
            }
            cfg_path = root / "chunk-store.json"
            cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

            proc = subprocess.Popen(
                [str(self.binary), "--config", str(cfg_path)],
                env={**os.environ, "TEST_S3_AK": "AKIAEXAMPLE", "TEST_S3_SK": "SECRETKEY"},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.addCleanup(lambda: (proc.terminate(), proc.wait(timeout=5)))

            def healthy(url: str) -> bool:
                try:
                    with urllib_request.urlopen(url, timeout=1) as resp:
                        return resp.status == 200
                except OSError:
                    return False

            wait_until(lambda: healthy(f"http://127.0.0.1:{store_port}/healthz"), timeout=10)
            wait_until(lambda: healthy(f"http://127.0.0.1:{index_port}/healthz"), timeout=10)
            wait_until(lambda: healthy(f"http://127.0.0.1:{pkg_port}/healthz"), timeout=10)

            # Build real chunk-store artifacts using Python's PackWriter, ChunkMap, encode_tail.
            chunk_a = b"A" * BLOCK
            chunk_b = b"B" * BLOCK
            id_a = hashlib.sha256(chunk_a).digest()
            id_b = hashlib.sha256(chunk_b).digest()

            pack_file = root / "p.pack"
            pw = PackWriter(pack_file)
            pw.add(id_a, chunk_a, len(chunk_a), RAW)
            pw.add(id_b, chunk_b, len(chunk_b), RAW)
            pack_digest, pack_size = pw.finish()
            pack_bytes = pack_file.read_bytes()

            blob_id = "b" * 64
            bootstrap_raw = _minimal_bootstrap(blob_id)
            bootstrap_digest = "sha256:" + hashlib.sha256(bootstrap_raw).hexdigest()
            bootstrap_zst = zstd_compress(bootstrap_raw)
            cm = ChunkMap(
                bootstrap_size=len(bootstrap_raw),
                device_size=(2 + 2) * BLOCK,
                regions=((blob_id, 2, 2),),
                offsets=(2 * BLOCK, 3 * BLOCK),
                sizes=(BLOCK, BLOCK),
                ids=(id_a, id_b),
            )
            cm_bytes = cm.encode()
            cm_digest = "sha256:" + hashlib.sha256(cm_bytes).hexdigest()
            tail_meta = b"NYDUS-TAIL-FOOTER"
            tail_bytes = encode_tail(((0, BLOCK, id_a, False), (BLOCK, BLOCK, id_b, False)), tail_meta)

            s3.objects[pack_key("store", pack_digest)] = pack_bytes
            s3.objects[bootstrap_key("store", bootstrap_digest[7:])] = bootstrap_zst
            s3.objects[chunk_map_key("store", cm_digest[7:])] = cm_bytes
            s3.objects[tail_key("store", blob_id)] = tail_bytes

            # 1. Exercise Python ChunkIndexClient against Go ucloud-stored index listener.
            idx_writer = ChunkIndexClient(f"http://127.0.0.1:{index_port}", WRITE_TOKEN)
            idx_reader = ChunkIndexClient(f"http://127.0.0.1:{index_port}", READ_TOKEN)

            self.assertEqual(idx_writer.reserve([id_a, id_b], "builder-1"), [RESERVED, RESERVED])
            self.assertEqual(idx_writer.reserve([id_a, id_b], "builder-2"), [BUSY, BUSY])
            diff_id = "sha256:" + "1" * 64
            self.assertEqual(idx_writer.claim_layer(diff_id, "rafs-v6", "builder-1"), {"state": "claimed"})
            self.assertEqual(
                idx_writer.commit(
                    [{"digest": pack_digest, "size": pack_size}],
                    layer={"diff_id": diff_id, "converter": "rafs-v6", "bootstrap": bootstrap_digest},
                ),
                {"chunks_inserted": 2},
            )
            self.assertEqual(idx_writer.reserve([id_a, id_b], "builder-2"), [KNOWN, KNOWN])
            self.assertEqual(
                idx_writer.claim_layer(diff_id, "rafs-v6", "builder-2"),
                {"state": "complete", "bootstrap": bootstrap_digest},
            )

            comp = "sha256:" + "c" * 64
            self.assertEqual(
                idx_writer.register(comp, bootstrap_digest, {"digest": cm_digest, "size": len(cm_bytes)}),
                {"epoch": 1},
            )
            loc = idx_reader.locator(comp)
            self.assertEqual(loc.epoch, 1)
            self.assertEqual(len(loc.entries), 2)
            self.assertEqual(loc.packs[0][0], pack_digest)
            self.assertTrue(loc.packs[0][1].startswith(f"http://127.0.0.1:{store_port}/v1/objects/"))

            # 2. Exercise Python ChunkStoreClient + virtual blob reads against Go ucloud-stored store listener.
            store_client = ChunkStoreClient(f"http://127.0.0.1:{store_port}", WRITE_TOKEN)
            pack_rel = object_key(pack_digest, "pack")
            self.assertEqual(store_client.missing([pack_rel]), [pack_rel])
            job = store_client.warm([{"key": pack_rel, "ranges": None}], concurrency=2)
            done = store_client.wait(job["job"], timeout=10, poll=0.05)
            self.assertEqual(done["state"], "complete")
            self.assertEqual(store_client.missing([pack_rel]), [])

            req = urllib_request.Request(
                f"http://127.0.0.1:{store_port}/v2/virtual/{comp[7:]}/blobs/sha256:{blob_id}",
                headers={"Authorization": f"Bearer {READ_TOKEN}"},
            )
            with urllib_request.urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.read(), chunk_a + chunk_b + tail_meta)

            metrics = store_client.metrics()
            self.assertGreaterEqual(metrics["native"]["served"], 1)

            # 3. Exercise package cache listener.
            pkg_req = urllib_request.Request(
                f"http://127.0.0.1:{pkg_port}/ubuntu/pool/main/foo.deb",
                headers={"Host": "archive.ubuntu.com"},
            )
            with urllib_request.urlopen(pkg_req, timeout=5) as resp:
                self.assertEqual(resp.read(), b"pkg:/ubuntu/pool/main/foo.deb")
            with urllib_request.urlopen(pkg_req, timeout=5) as resp:
                self.assertEqual(resp.read(), b"pkg:/ubuntu/pool/main/foo.deb")
            self.assertEqual(pkg_up.hits, 1)

            # 4. On-disk interoperability: Python ChunkIndex & ExtentCache read Go's files cleanly!
            py_index = ChunkIndex(index_db)
            self.assertEqual(py_index.root(comp), (cm_digest, bootstrap_digest, 1))
            self.assertEqual(len(py_index.locate([id_a, id_b])), 2)
            self.assertIsNotNone(py_index.stored_locator(comp, 1))

            py_cache = ExtentCache(cache_dir, 64 * 1024 * 1024)
            opened = py_cache.open((pack_digest, "pack", 0))
            self.assertIsNotNone(opened)
            stream, extent = opened
            try:
                self.assertEqual(extent.total, pack_size)
                stream.seek(0)
                self.assertEqual(stream.read(), pack_bytes)
            finally:
                stream.close()

    def test_ucloud_stored_takes_over_existing_python_disk_state_without_refetch(self) -> None:
        s3 = _FakeS3()
        self.addCleanup(s3.close)

        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw).resolve()
            read_tok = root / "read.token"
            write_tok = root / "write.token"
            read_tok.write_text(READ_TOKEN + "\n", encoding="ascii")
            write_tok.write_text(WRITE_TOKEN + "\n", encoding="ascii")
            read_tok.chmod(0o600)
            write_tok.chmod(0o600)

            cache_dir = root / "cache"
            index_db = root / "index.sqlite"

            # Populate SQLite index and extent cache using Python implementations (simulating pre-cutover Store VM).
            chunk_a = b"P" * BLOCK
            id_a = hashlib.sha256(chunk_a).digest()
            pack_file = root / "py.pack"
            pw = PackWriter(pack_file)
            pw.add(id_a, chunk_a, len(chunk_a), RAW)
            pack_digest, pack_size = pw.finish()
            pack_bytes = pack_file.read_bytes()

            py_cache = ExtentCache(cache_dir, 64 * 1024 * 1024)
            fd, tmp_path = py_cache.temporary()
            try:
                os.write(fd, pack_bytes)
            finally:
                os.close(fd)
            py_cache.reserve(pack_size)
            py_cache.install((pack_digest, "pack", 0), tmp_path, pack_size, pack_size, pack_digest)

            py_index = ChunkIndex(index_db)
            py_index.commit([(pack_digest, pack_size, [(id_a, 16, len(chunk_a), len(chunk_a), RAW)])])

            # Start Go ucloud-stored on the existing Python disk state with an EMPTY S3 bucket!
            store_port = _free_port()
            index_port = _free_port()
            cfg = {
                "endpoint": s3.url,
                "bucket": "test-bucket",
                "region": "us-east-1",
                "prefix": "store",
                "access_key_id_env": "TEST_S3_AK",
                "secret_access_key_env": "TEST_S3_SK",
                "force_path_style": True,
                "index_url": f"http://127.0.0.1:{index_port}",
                "index_listen": f"127.0.0.1:{index_port}",
                "index_database": str(index_db),
                "read_token_file": str(read_tok),
                "write_token_file": str(write_tok),
                "url_ttl_seconds": 3600,
                "store_node": {
                    "url": f"http://127.0.0.1:{store_port}",
                    "listen": f"127.0.0.1:{store_port}",
                    "cache_dir": str(cache_dir),
                    "cache_bytes": 64 * 1024 * 1024,
                    "extent_bytes": 1024 * 1024,
                    "s3_concurrency": 4,
                    "serve_index": True,
                    "replica": False,
                },
            }
            cfg_path = root / "chunk-store.json"
            cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

            proc = subprocess.Popen(
                [str(self.binary), "--config", str(cfg_path)],
                env={**os.environ, "TEST_S3_AK": "AKIAEXAMPLE", "TEST_S3_SK": "SECRETKEY"},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.addCleanup(lambda: (proc.terminate(), proc.wait(timeout=5)))

            def healthy(url: str) -> bool:
                try:
                    with urllib_request.urlopen(url, timeout=1) as resp:
                        return resp.status == 200
                except OSError:
                    return False

            wait_until(lambda: healthy(f"http://127.0.0.1:{store_port}/healthz"), timeout=10)
            wait_until(lambda: healthy(f"http://127.0.0.1:{index_port}/healthz"), timeout=10)

            # Go serves the Python-written pack from disk (even though S3 is empty!) and locates the Python-committed chunk!
            req = urllib_request.Request(
                f"http://127.0.0.1:{store_port}/v1/objects/{object_key(pack_digest, 'pack')}",
                headers={"Authorization": f"Bearer {READ_TOKEN}"},
            )
            with urllib_request.urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.read(), pack_bytes)

            idx_writer = ChunkIndexClient(f"http://127.0.0.1:{index_port}", WRITE_TOKEN)
            self.assertEqual(idx_writer.reserve([id_a], "builder-go"), [KNOWN])
            loc = idx_writer.locate([id_a])
            self.assertEqual(loc.packs[0][0], pack_digest)


if __name__ == "__main__":
    unittest.main()
