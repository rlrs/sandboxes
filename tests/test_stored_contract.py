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

from sandboxes.chunk_index import BUSY, KNOWN, RESERVED, ChunkIndex, ChunkIndexClient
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
from sandboxes.chunk_store_node import ChunkStoreClient, object_key
from tests.support import REPO_ROOT, wait_until

TEST_TIER = "contract"
READ_TOKEN, WRITE_TOKEN = "r" * 48, "w" * 48


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _minimal_bootstrap(blob_id: str) -> bytes:
    buf = bytearray(2 * BLOCK)
    struct.pack_into("<I", buf, 1024, 0xE0F5E1E2)
    buf[1024 + 12] = 12
    struct.pack_into("<HH", buf, 1024 + 86, 1, 16)
    struct.pack_into("<Q", buf, 1024 + 128, 0x8 | 0x80)
    struct.pack_into("<I", buf, 1024 + 128 + 20, 256 * 1024)
    struct.pack_into("<64sII", buf, 16 * 128, blob_id.encode("ascii").ljust(64, b"\x00"), 1, 2)
    return bytes(buf)


def _start_http(handler_cls: type[BaseHTTPRequestHandler]) -> tuple[ThreadingHTTPServer, str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


class _FakeS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.lock = threading.Lock()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            log_message = lambda self, *a: None  # noqa: E731

            def _key(self) -> str:
                return self.path.split("?", 1)[0].removeprefix("/test-bucket/")

            def _reply(self, status: int, body: bytes = b"", headers: dict[str, str] | None = None) -> None:
                self.send_response(status)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if self.command != "HEAD" and body:
                    self.wfile.write(body)

            def do_HEAD(self) -> None:  # noqa: N802
                with owner.lock:
                    data = owner.objects.get(self._key())
                if data is None:
                    return self._reply(404)
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()

            def do_PUT(self) -> None:  # noqa: N802
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                with owner.lock:
                    owner.objects[self._key()] = body
                self._reply(200)

            def do_GET(self) -> None:  # noqa: N802
                with owner.lock:
                    data = owner.objects.get(self._key())
                if data is None:
                    return self._reply(404)
                rng = self.headers.get("Range")
                if not rng:
                    return self._reply(200, data)
                start_s, end_s = rng.removeprefix("bytes=").split("-", 1)
                first, last = (
                    (max(0, len(data) - int(end_s)), len(data) - 1)
                    if not start_s
                    else (int(start_s), len(data) - 1 if not end_s else min(int(end_s), len(data) - 1))
                )
                self._reply(206, data[first : last + 1], {"Content-Range": f"bytes {first}-{last}/{len(data)}"})

        self.server, self.url = _start_http(Handler)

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
        res = subprocess.run(
            ["go", "build", "-o", str(cls.binary), "."],
            cwd=str(REPO_ROOT / "runtime" / "stored"),
            env=env,
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            raise RuntimeError(f"go build ucloud-stored failed:\n{res.stdout}\n{res.stderr}")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.build_tmp.cleanup()

    def _launch_stored(
        self, root: Path, s3_url: str, *, pkg_upstream: str | None = None
    ) -> tuple[int, int, int | None, Path, Path]:
        read_tok, write_tok = root / "read.token", root / "write.token"
        for path, val in ((read_tok, READ_TOKEN), (write_tok, WRITE_TOKEN)):
            path.write_text(val + "\n", encoding="ascii")
            path.chmod(0o600)
        store_port, index_port = _free_port(), _free_port()
        pkg_port = _free_port() if pkg_upstream else None
        cache_dir, index_db = root / "cache", root / "index.sqlite"
        store_node: dict[str, object] = {
            "url": f"http://127.0.0.1:{store_port}",
            "listen": f"127.0.0.1:{store_port}",
            "cache_dir": str(cache_dir),
            "cache_bytes": 64 * 1024 * 1024,
            "extent_bytes": 1024 * 1024,
            "s3_concurrency": 8,
            "serve_index": True,
            "replica": False,
        }
        if pkg_upstream and pkg_port is not None:
            store_node["package_cache"] = {
                "listen": f"127.0.0.1:{pkg_port}",
                "url": f"http://127.0.0.1:{pkg_port}",
                "cache_dir": str(root / "pkg-cache"),
                "max_bytes": 16 * 1024 * 1024,
                "upstreams": {"archive.ubuntu.com": pkg_upstream},
                "index_seconds": 60,
            }
        cfg = {
            "endpoint": s3_url,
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
            "store_node": store_node,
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

        def healthy(port: int) -> bool:
            try:
                with urllib_request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=1) as resp:
                    return resp.status == 200
            except OSError:
                return False

        for port in [p for p in (store_port, index_port, pkg_port) if p is not None]:
            wait_until(lambda p=port: healthy(p), timeout=10)
        return store_port, index_port, pkg_port, cache_dir, index_db

    def test_python_clients_and_on_disk_formats_interoperate_with_ucloud_stored(self) -> None:
        s3 = _FakeS3()
        self.addCleanup(s3.close)
        pkg_hits = [0]

        class PkgHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            log_message = lambda self, *a: None  # noqa: E731

            def do_GET(self) -> None:  # noqa: N802
                pkg_hits[0] += 1
                body = f"pkg:{self.path}".encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        pkg_srv, pkg_url = _start_http(PkgHandler)
        self.addCleanup(lambda: (pkg_srv.shutdown(), pkg_srv.server_close()))

        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw).resolve()
            store_port, index_port, pkg_port, cache_dir, index_db = self._launch_stored(
                root, s3.url, pkg_upstream=pkg_url
            )

            chunk_a, chunk_b = b"A" * BLOCK, b"B" * BLOCK
            id_a, id_b = hashlib.sha256(chunk_a).digest(), hashlib.sha256(chunk_b).digest()
            pack_file = root / "p.pack"
            pw = PackWriter(pack_file)
            pw.add(id_a, chunk_a, len(chunk_a), RAW)
            pw.add(id_b, chunk_b, len(chunk_b), RAW)
            pack_digest, pack_size = pw.finish()
            pack_bytes = pack_file.read_bytes()

            blob_id = "b" * 64
            bootstrap_raw = _minimal_bootstrap(blob_id)
            bootstrap_digest = "sha256:" + hashlib.sha256(bootstrap_raw).hexdigest()
            cm_bytes = ChunkMap(
                len(bootstrap_raw), 4 * BLOCK, ((blob_id, 2, 2),), (2 * BLOCK, 3 * BLOCK), (BLOCK, BLOCK), (id_a, id_b)
            ).encode()
            cm_digest = "sha256:" + hashlib.sha256(cm_bytes).hexdigest()
            tail_meta = b"NYDUS-TAIL-FOOTER"

            s3.objects[pack_key("store", pack_digest)] = pack_bytes
            s3.objects[bootstrap_key("store", bootstrap_digest[7:])] = zstd_compress(bootstrap_raw)
            s3.objects[chunk_map_key("store", cm_digest[7:])] = cm_bytes
            s3.objects[tail_key("store", blob_id)] = encode_tail(
                ((0, BLOCK, id_a, False), (BLOCK, BLOCK, id_b, False)), tail_meta
            )

            idx_w = ChunkIndexClient(f"http://127.0.0.1:{index_port}", WRITE_TOKEN)
            idx_r = ChunkIndexClient(f"http://127.0.0.1:{index_port}", READ_TOKEN)
            self.assertEqual(idx_w.reserve([id_a, id_b], "b1"), [RESERVED, RESERVED])
            self.assertEqual(idx_w.reserve([id_a, id_b], "b2"), [BUSY, BUSY])
            diff_id = "sha256:" + "1" * 64
            self.assertEqual(idx_w.claim_layer(diff_id, "rafs-v6", "b1"), {"state": "claimed"})
            self.assertEqual(
                idx_w.commit(
                    [{"digest": pack_digest, "size": pack_size}],
                    layer={"diff_id": diff_id, "converter": "rafs-v6", "bootstrap": bootstrap_digest},
                ),
                {"chunks_inserted": 2},
            )
            self.assertEqual(idx_w.reserve([id_a, id_b], "b2"), [KNOWN, KNOWN])
            self.assertEqual(
                idx_w.claim_layer(diff_id, "rafs-v6", "b2"),
                {"state": "complete", "bootstrap": bootstrap_digest},
            )
            comp = "sha256:" + "c" * 64
            self.assertEqual(
                idx_w.register(comp, bootstrap_digest, {"digest": cm_digest, "size": len(cm_bytes)}),
                {"epoch": 1},
            )
            loc = idx_r.locator(comp)
            self.assertEqual((loc.epoch, len(loc.entries), loc.packs[0][0]), (1, 2, pack_digest))

            store = ChunkStoreClient(f"http://127.0.0.1:{store_port}", WRITE_TOKEN)
            pack_rel = object_key(pack_digest, "pack")
            self.assertEqual(store.missing([pack_rel]), [pack_rel])
            job = store.warm([{"key": pack_rel, "ranges": None}], concurrency=2)
            self.assertEqual(store.wait(job["job"], timeout=10, poll=0.05)["state"], "complete")
            self.assertEqual(store.missing([pack_rel]), [])

            req = urllib_request.Request(
                f"http://127.0.0.1:{store_port}/v2/virtual/{comp[7:]}/blobs/sha256:{blob_id}",
                headers={"Authorization": f"Bearer {READ_TOKEN}"},
            )
            with urllib_request.urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.read(), chunk_a + chunk_b + tail_meta)

            pkg_req = urllib_request.Request(
                f"http://127.0.0.1:{pkg_port}/ubuntu/pool/main/foo.deb",
                headers={"Host": "archive.ubuntu.com"},
            )
            for _ in range(2):
                with urllib_request.urlopen(pkg_req, timeout=5) as resp:
                    self.assertEqual(resp.read(), b"pkg:/ubuntu/pool/main/foo.deb")
            self.assertEqual(pkg_hits[0], 1)

            # On-disk interop: Python reads Go's SQLite DB and extent cache file naming/content.
            py_index = ChunkIndex(index_db)
            self.assertEqual(py_index.root(comp), (cm_digest, bootstrap_digest, 1))
            self.assertIsNotNone(py_index.stored_locator(comp, 1))
            extent_path = cache_dir / pack_digest[:2] / f"{pack_digest}.pack.0.{pack_size}.{pack_digest}"
            self.assertEqual(extent_path.read_bytes(), pack_bytes)

    def test_ucloud_stored_takes_over_existing_python_disk_state_without_refetch(self) -> None:
        s3 = _FakeS3()
        self.addCleanup(s3.close)
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw).resolve()
            chunk_a = b"P" * BLOCK
            id_a = hashlib.sha256(chunk_a).digest()
            pack_file = root / "py.pack"
            pw = PackWriter(pack_file)
            pw.add(id_a, chunk_a, len(chunk_a), RAW)
            pack_digest, pack_size = pw.finish()
            pack_bytes = pack_file.read_bytes()

            shard = root / "cache" / pack_digest[:2]
            shard.mkdir(parents=True)
            (shard / f"{pack_digest}.pack.0.{pack_size}.{pack_digest}").write_bytes(pack_bytes)
            ChunkIndex(root / "index.sqlite").commit([(pack_digest, pack_size, [(id_a, 16, BLOCK, BLOCK, RAW)])])

            store_port, index_port, _, _, _ = self._launch_stored(root, s3.url)
            req = urllib_request.Request(
                f"http://127.0.0.1:{store_port}/v1/objects/{object_key(pack_digest, 'pack')}",
                headers={"Authorization": f"Bearer {READ_TOKEN}"},
            )
            with urllib_request.urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.read(), pack_bytes)
            idx_w = ChunkIndexClient(f"http://127.0.0.1:{index_port}", WRITE_TOKEN)
            self.assertEqual(idx_w.reserve([id_a], "builder-go"), [KNOWN])
            self.assertEqual(idx_w.locate([id_a]).packs[0][0], pack_digest)


if __name__ == "__main__":
    unittest.main()
