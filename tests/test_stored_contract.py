"""Cross-language contract tests: Python clients, ChunkIndexServer & extent cache vs Go ucloud-stored."""

from __future__ import annotations

import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import threading
import unittest
from urllib import request as urllib_request

from sandboxes.chunk_store import BLOCK, RAW, PackWriter, encode_tail, pack_key, tail_key
from sandboxes.chunk_store_node import ChunkStoreClient, object_key
from tests.chunk_store_support import ChunkStoreFixture
from tests.support import REPO_ROOT, wait_until

TEST_TIER = "contract"
READ_TOKEN, WRITE_TOKEN = "r" * 48, "w" * 48


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _start_http(handler_cls: type[BaseHTTPRequestHandler]) -> tuple[ThreadingHTTPServer, str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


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
        self,
        root: Path,
        *,
        endpoint: str,
        bucket: str,
        region: str,
        prefix: str,
        ak: str,
        sk: str,
        index_url: str = "",
        index_write_token: str = WRITE_TOKEN,
        pkg_upstream: str | None = None,
    ) -> tuple[int, int | None, Path]:
        read_tok, write_tok = root / "read.token", root / "write.token"
        for path, val in ((read_tok, READ_TOKEN), (write_tok, index_write_token)):
            path.write_text(val + "\n", encoding="ascii")
            path.chmod(0o600)
        store_port = _free_port()
        pkg_port = _free_port() if pkg_upstream else None
        cache_dir = root / "cache"
        store_node: dict[str, object] = {
            "url": f"http://127.0.0.1:{store_port}",
            "listen": f"127.0.0.1:{store_port}",
            "cache_dir": str(cache_dir),
            "cache_bytes": 64 * 1024 * 1024,
            "extent_bytes": 1024 * 1024,
            "s3_concurrency": 8,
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
            "endpoint": endpoint,
            "bucket": bucket,
            "region": region,
            "prefix": prefix,
            "access_key_id_env": "TEST_S3_AK",
            "secret_access_key_env": "TEST_S3_SK",
            "force_path_style": True,
            "index_url": index_url,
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
            env={**os.environ, "TEST_S3_AK": ak, "TEST_S3_SK": sk},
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

        for port in [p for p in (store_port, pkg_port) if p is not None]:
            wait_until(lambda p=port: healthy(p), timeout=10)
        return store_port, pkg_port, cache_dir

    def test_python_index_clients_and_sigv4_interoperate_with_ucloud_stored(self) -> None:
        fixture = ChunkStoreFixture(self)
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
            chunk_a, chunk_b = b"A" * BLOCK, b"B" * BLOCK
            id_a, id_b = hashlib.sha256(chunk_a).digest(), hashlib.sha256(chunk_b).digest()
            pack_file = root / "p.pack"
            pw = PackWriter(pack_file)
            pw.add(id_a, chunk_a, len(chunk_a), RAW)
            pw.add(id_b, chunk_b, len(chunk_b), RAW)
            pack_digest, pack_size = pw.finish()
            pack_bytes = pack_file.read_bytes()

            blob_id = "b" * 64
            tail_meta = b"NYDUS-TAIL-FOOTER"
            fixture.objects.objects[pack_key("test/chunks", pack_digest)] = pack_bytes
            fixture.objects.objects[tail_key("test/chunks", blob_id)] = encode_tail(
                ((0, BLOCK, id_a, False), (BLOCK, BLOCK, id_b, False)), tail_meta
            )

            self.assertEqual(fixture.index.writer.commit([{"digest": pack_digest, "size": pack_size}]), {"chunks_inserted": 2})

            index_write_token = "w" * 32
            store_port, pkg_port, cache_dir = self._launch_stored(
                root,
                endpoint=fixture.objects.endpoint,
                bucket=fixture.objects.bucket,
                region=fixture.objects.presigner.region,
                prefix="test/chunks",
                ak=fixture.objects.presigner.access_key_id,
                sk=fixture.objects.presigner.secret_access_key,
                index_url=fixture.index.url,
                index_write_token=index_write_token,
                pkg_upstream=pkg_url,
            )

            store = ChunkStoreClient(f"http://127.0.0.1:{store_port}", index_write_token)
            pack_rel = object_key(pack_digest, "pack")
            self.assertEqual(store.missing([pack_rel]), [pack_rel])
            job = store.warm([{"key": pack_rel, "ranges": None}], concurrency=2)
            self.assertEqual(store.wait(job["job"], timeout=10, poll=0.05)["state"], "complete")
            self.assertEqual(store.missing([pack_rel]), [])

            req = urllib_request.Request(
                f"http://127.0.0.1:{store_port}/v2/virtual/{'c' * 64}/blobs/sha256:{blob_id}",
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

            extent_path = cache_dir / pack_digest[:2] / f"{pack_digest}.pack.0.{pack_size}.{pack_digest}"
            self.assertEqual(extent_path.read_bytes(), pack_bytes)

    def test_ucloud_stored_takes_over_existing_disk_extents_without_s3_refetch(self) -> None:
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

            store_port, _, _ = self._launch_stored(
                root,
                endpoint="http://127.0.0.1:1",
                bucket="test-bucket",
                region="us-east-1",
                prefix="store",
                ak="AKIAEXAMPLE",
                sk="SECRETKEY",
            )
            req = urllib_request.Request(
                f"http://127.0.0.1:{store_port}/v1/objects/{object_key(pack_digest, 'pack')}",
                headers={"Authorization": f"Bearer {READ_TOKEN}"},
            )
            with urllib_request.urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.read(), pack_bytes)


if __name__ == "__main__":
    unittest.main()
