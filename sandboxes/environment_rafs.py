"""Worker-side RAFS v6 image loading for nydusd and store-node URL helpers.

nydusd serves chunk-store images from the store node's virtual blobs and
verifies every chunk against the signed bootstrap's digests; Python only
fetches and authenticates the bootstrap and chunk-map headers.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import dataclasses
import os
from pathlib import Path
import threading
from urllib.parse import urlsplit

from .chunk_index import http_range, http_request
from .chunk_store import bootstrap_devices, chunk_map_regions, pack_key, zstd_decompress
from .environment_artifact import content_digest


def store_prefix(base_url):
    return base_url.rstrip("/") + "/v1/objects/"


def store_locator(locator, base_url, prefix):
    """``locator`` with its packs named on the store node, as the index names them for workers."""
    packs = tuple((digest, store_prefix(base_url) + pack_key(prefix, digest).removeprefix(prefix + "/"))
                  for digest, _ in locator.packs)
    return dataclasses.replace(locator, packs=packs)


def on_origin(locator, origin):
    """With a store node configured, ``locator`` with every URL on ``origin``.

    Stored locators keep the store node URL of the day they were built (the
    index and S3 hold them for good), so a store node that moves leaves them
    naming the old one; only the object path is the locator's to say. Anything
    that is not a store object path (S3, a presigned URL) is refused: workers
    fail closed, never reach S3."""
    if origin is None:
        return locator

    def rebased(url):
        parts = urlsplit(url)
        if parts.query or parts.fragment or not parts.path.startswith("/v1/objects/"):
            raise ValueError("chunk locator names a source other than the configured store node")
        return store_prefix(origin) + parts.path.removeprefix("/v1/objects/")
    return dataclasses.replace(locator, packs=tuple((digest, rebased(url)) for digest, url in locator.packs),
                               meta={name: rebased(url) for name, url in locator.meta.items()})


def store_access(base_url, token):
    """(reader, getter) that read only from the store node, with its token."""
    prefix, headers = store_prefix(base_url), {"Authorization": "Bearer " + token}

    def check(url):
        if not url.startswith(prefix):
            raise ValueError("refusing a chunk read outside the configured store node")
        return url

    def reader(url, start, length, *, timeout=30.0):
        return http_range(check(url), start, length, timeout=timeout, headers=headers)

    def getter(url, limit, timeout=60.0):
        return http_request("GET", check(url), headers=headers, timeout=timeout, max_bytes=limit)[2]
    return reader, getter


class NydusdImage:
    """A verified chunk-store image as nydusd reads it: the bootstrap in a
    private file and the blob regions (nydusd checks every chunk against the
    bootstrap's digests)."""

    def __init__(self, digest, component, path, regions):
        self.digest, self.component, self.path = digest, component, path
        self.bootstrap = self  # The factory reads ``bootstrap.path``.
        self.map = dataclasses.make_dataclass("Regions", ["regions"])(regions)
        self.image_digest, self.image_size = component.image_digest, component.device_size

    def authenticate(self, trusted_keys):
        self.component.authenticate(trusted_keys)
        return self

    def close(self):
        self.path.unlink(missing_ok=True)


def load_nydusd_image(digest, component, *, getter, meta_root, origin):
    """Fetch and verify the bootstrap and chunk map from the store node, by
    the digests the signed component pins (no index: their keys follow from
    the digests), and check the map's regions against the bootstrap's devices."""
    boot, chunk_map = component.bootstrap, component.chunk_map
    base = store_prefix(origin) + "meta/"
    with ThreadPoolExecutor(2, thread_name_prefix="rafs-meta") as pool:
        compressed = pool.submit(getter, base + boot["digest"][7:] + ".boot.zst", boot["size"] + boot["size"] // 64
                                 + (1 << 20))
        encoded = pool.submit(getter, base + chunk_map["digest"][7:] + ".map", chunk_map["size"])
        compressed, encoded = compressed.result(), encoded.result()
    bootstrap = zstd_decompress(compressed, boot["size"])
    if content_digest(bootstrap) != boot["digest"]:
        raise ValueError("RAFS bootstrap identity mismatch")
    if len(encoded) != chunk_map["size"] or content_digest(encoded) != chunk_map["digest"]:
        raise ValueError("RAFS chunk map identity mismatch")
    bootstrap_size, device_size, regions = chunk_map_regions(encoded)
    if (bootstrap_size != len(bootstrap) or device_size != component.device_size or sorted(regions) != sorted(
            (blob, mapped, blocks) for blob, blocks, mapped in bootstrap_devices(bootstrap))):
        raise ValueError("RAFS chunk map regions differ from the bootstrap's device table")
    path = Path(meta_root) / (digest[7:] + ".boot")
    temporary = path.with_name(path.name + f".{os.getpid()}.{threading.get_ident()}")
    temporary.write_bytes(bootstrap)
    os.replace(temporary, path)
    return NydusdImage(digest, component, path, regions)
