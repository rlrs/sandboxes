"""Tests for store_node configuration, package_cache config, and ucloud-stored VM init."""
from __future__ import annotations

import base64
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest import mock

from sandboxes.chunk_store_node import STORED_BINARY
from sandboxes.environment_config import ChunkStoreConfig
from sandboxes.vm_init import render_vm_init_script

TEST_TIER = "contract"
MIB = 1024 ** 2
READ, WRITE = "r" * 32, "w" * 32


class StoreNodeConfigTests(unittest.TestCase):
    NODE = {
        "url": "http://10.42.0.10:5091",
        "listen": "0.0.0.0:5091",
        "cache_dir": "/var/lib/ucloud-chunk-store/cache",
        "cache_bytes": 800 * 1024 ** 3,
        "extent_bytes": 8 * MIB,
        "s3_concurrency": 64,
        "serve_index": True,
    }

    def raw(self, **changes):
        from tests.test_chunk_store_formats import ChunkStoreConfigTests
        return {
            **ChunkStoreConfigTests.RAW,
            "index_url": "http://10.42.0.10:5090",
            "index_listen": "0.0.0.0:5090",
            "store_node": {**self.NODE, **changes},
        }

    def test_strict_off_by_default_and_round_trips(self):
        from tests.test_chunk_store_formats import ChunkStoreConfigTests
        self.assertNotIn("store_node", ChunkStoreConfig.from_dict(ChunkStoreConfigTests.RAW).to_dict())
        store = ChunkStoreConfig.from_dict(self.raw())
        self.assertEqual((store.store_node.url, store.store_node.extent_bytes), ("http://10.42.0.10:5091", 8 * MIB))
        self.assertEqual(ChunkStoreConfig.from_dict(store.to_dict()), store)
        for changes in (
            {"extent_bytes": 3 * MIB}, {"extent_bytes": 128 * MIB}, {"cache_bytes": 1}, {"url": "ftp://x"},
            {"listen": "nowhere"}, {"cache_dir": "relative"}, {"serve_index": 1}, {"extra": 1}, {"s3_concurrency": 0},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                ChunkStoreConfig.from_dict(self.raw(**changes))
        with self.assertRaises(ValueError):
            ChunkStoreConfig.from_dict({**self.raw(), "index_url": "http://10.42.0.2:5090"})
        self.assertIsNotNone(
            ChunkStoreConfig.from_dict({**self.raw(serve_index=False), "index_url": "http://10.42.0.2:5090"}).store_node
        )
        nydusd = {"path": "/usr/local/libexec/nydusd", "sha256": "9" * 64}
        self.assertEqual(ChunkStoreConfig.from_dict(store.to_dict() | {"nydusd": nydusd}).to_dict()["nydusd"], nydusd)
        for bad in ({**nydusd, "sha256": "short"}, {**nydusd, "path": "nydusd"}, {"path": nydusd["path"]}):
            with self.subTest(nydusd=bad), self.assertRaises(ValueError):
                ChunkStoreConfig.from_dict({**self.raw(), "nydusd": bad})
        with self.assertRaisesRegex(ValueError, "needs store_node"):
            ChunkStoreConfig.from_dict({**ChunkStoreConfigTests.RAW, "nydusd": nydusd})
        self.assertNotIn("replica", store.to_dict()["store_node"])
        replica = ChunkStoreConfig.from_dict(self.raw(replica=True, mirror_seconds=300))
        self.assertEqual((replica.store_node.replica, replica.to_dict()["store_node"]["mirror_seconds"]), (True, 300))
        for bad in ({"replica": 1}, {"replica": True, "mirror_seconds": 5}):
            with self.subTest(replica=bad), self.assertRaises(ValueError):
                ChunkStoreConfig.from_dict(self.raw(**bad))
        self.assertNotIn("data_device", store.to_dict()["store_node"])
        volume = ChunkStoreConfig.from_dict(self.raw(data_device="/dev/disk/by-id/scsi-0HC_Volume_1"))
        self.assertEqual(volume.to_dict()["store_node"]["data_device"], "/dev/disk/by-id/scsi-0HC_Volume_1")
        for bad in ("/dev/sdb", "/dev/disk/by-id/a b", 1):
            with self.subTest(data_device=bad), self.assertRaises(ValueError):
                ChunkStoreConfig.from_dict(self.raw(data_device=bad))

    def test_store_node_package_cache_config_and_ucloud_stored_vm_init(self):
        from tests import test_vm_init as vm_fixtures
        cache = {
            "listen": "10.42.0.10:3142",
            "url": "http://10.42.0.10:3142",
            "cache_dir": "/var/lib/ucloud-package-cache",
            "max_bytes": 200 * 1024 ** 3,
            "upstreams": {"archive.ubuntu.com": "http://mirrors.dotsrc.org"},
        }
        store = ChunkStoreConfig.from_dict(self.raw(package_cache=cache))
        self.assertEqual(store.to_dict()["store_node"]["package_cache"]["listen"], "10.42.0.10:3142")
        self.assertNotIn("package_cache", ChunkStoreConfig.from_dict(self.raw()).to_dict()["store_node"])
        with self.assertRaises(ValueError):
            ChunkStoreConfig.from_dict(self.raw(package_cache={**cache, "upstreams": {}}))

        options = vm_fixtures.VmInitTests._options(
            role="store",
            chunk_store_config_json=json.dumps(store.to_dict()),
            chunk_store_read_token=READ,
            chunk_store_write_token=WRITE,
            chunk_store_s3_access_key_id="AKIDSTORENODE",
            chunk_store_s3_secret_access_key="secret-store-node-key",
        )
        script = render_vm_init_script(options)
        for expected in (
            "ucloud-stored.service",
            "/etc/ucloud-sandboxes/chunk-store.env",
            "/var/lib/ucloud-package-cache",
            "http://127.0.0.1:5091/healthz",
        ):
            self.assertIn(expected, script)
        for absent in ("secret-store-node-key", READ, "docker", "serve-direct-node-agent", "heartbeat"):
            self.assertNotIn(absent, script)
        units = "".join(
            base64.b64decode(blob).decode()
            for blob in re.findall(
                r"printf %s '?([A-Za-z0-9+/=]+)'? \| base64 -d \| \$SUDO tee /etc/systemd/system/", script
            )
        )
        self.assertIn(f"{STORED_BINARY} --config /etc/ucloud-sandboxes/chunk-store.json", units)
        syntax = subprocess.run(["bash", "-n"], input=script, text=True, capture_output=True)
        self.assertEqual(syntax.returncode, 0, syntax.stderr)

        for invalid in (
            {"chunk_store_write_token": READ},
            {"chunk_store_s3_secret_access_key": "has space"},
            {"chunk_store_config_json": json.dumps(ChunkStoreConfig.from_dict(self.raw()).to_dict() | {"store_node": None})},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                render_vm_init_script(vm_fixtures.VmInitTests._options(**{**options.__dict__, **invalid}))
        with self.assertRaisesRegex(ValueError, "store role"):
            render_vm_init_script(vm_fixtures.VmInitTests._options(chunk_store_read_token=READ))

        volume = ChunkStoreConfig.from_dict(self.raw(data_device="/dev/disk/by-id/scsi-0HC_Volume_1"))
        vol_script = render_vm_init_script(
            vm_fixtures.VmInitTests._options(**{**options.__dict__, "chunk_store_config_json": json.dumps(volume.to_dict())})
        )
        cache_dir, index_dir = volume.store_node.cache_dir, str(Path(volume.index_database).parent)
        for expected in (
            "/dev/disk/by-id/scsi-0HC_Volume_1 /mnt/store-replica ext4",
            "mount /mnt/store-replica",
            f"/mnt/store-replica/cache {cache_dir} none bind",
            f"/mnt/store-replica/index {index_dir} none bind",
        ):
            self.assertIn(expected, vol_script)
        self.assertNotIn("mkfs", vol_script)
        self.assertLess(vol_script.index("mount /mnt/store-replica"), vol_script.index("read.token"))

    def test_the_index_runs_only_where_serve_index_puts_it(self):
        from sandboxes.chunk_convert import serve_chunk_index
        with TemporaryDirectory() as directory:
            path = Path(directory) / "chunk-store.json"
            path.write_text(json.dumps(self.raw(serve_index=False) | {"index_url": "http://10.42.0.2:5090"}))
            self.assertEqual(serve_chunk_index(SimpleNamespace(chunk_store_config=path, config=None)), 78)
            tokens = {"read_token_file": f"{directory}/index/read.token", "write_token_file": f"{directory}/index/w"}
            store = ChunkStoreConfig.from_dict(self.raw() | tokens)
            with mock.patch("sandboxes.chunk_convert._chunk_store", return_value=store):
                self.assertEqual(serve_chunk_index(SimpleNamespace(chunk_store_config=None, config=path)), 78)
            self.assertEqual(oct(Path(tokens["read_token_file"]).stat().st_mode & 0o777), "0o600")
            self.assertTrue(Path(tokens["write_token_file"]).exists())


if __name__ == "__main__":
    unittest.main()
