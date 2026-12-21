"""Convert OCI images from our registry into the chunk store (design §3).

Per layer: ``nydus-image create`` (v2.4.5, RAFS v6, sha256, zstd, 256 KiB,
no ``--repeatable``, which drops owners, no chunk dictionary), then the chunks the index does not
know are verified and packed, the packs PUT, and one commit records them.
Per image: the signed component(s), registration, and last the root
manifest. Every object is content addressed and the root is the only
visible commit point, so a crash at any step leaves nothing visible and a
rerun converges on the same root digest.
"""
from __future__ import annotations

from compression import zstd as zstd_stream
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
import copy
from dataclasses import dataclass, field
import gzip
import hashlib
import json
import logging
import os
import shutil
from pathlib import Path
import socket
import subprocess
import tarfile
import threading
from tempfile import TemporaryDirectory
import time

from .chunk_index import BUSY, KNOWN, RESERVED
from .chunk_store import (MAX_BOOTSTRAP_BYTES, Locator, PackWriter, bootstrap_key, chunk_map_from_bootstrap,
                          blob_layout, chunk_map_key, decode_chunk, encode_tail, pack_key, parse_bootstrap,
                          RAW, ZSTD, store_encoding, tail_key, zstd_compress, zstd_content_size, zstd_decompress)
from .environment_artifact import (EMPTY_LAYER_DIFF_ID, ENVIRONMENT_ANNOTATION, OCI_IMAGE, RAFS_CONVERTER,
                                   canonical_bytes, content_digest, publish_environment, require_digest,
                                   sign_rafs_component)
from .managed_registry import RegistryRequestError

_LOG = logging.getLogger(__name__)
DOCKER_MANIFEST = "application/vnd.docker.distribution.manifest.v2+json"
STEPS = ("layer_converted", "pack_put", "pack_committed", "layer_bootstrap_put", "layer_committed", "image_merged",
         "metadata_put", "component_signed", "verified", "component_published", "registered", "root_published")
_OPAQUE = ".wh..wh..opq"
_OVERLAY_OPAQUE = "SCHILY.xattr.trusted.overlay.opaque"
MAX_LAYERS_PER_ROOT = 33  # The base and 32 toolkits (ImmutableEnvironment).
IMAGE_CONFIG_KEYS = ("Entrypoint", "Cmd", "Env", "WorkingDir", "User")
LOOKUP_BATCH = 256  # Chunk ids per index reservation while packing: about one 64 MiB pack.
UPLOADS_IN_FLIGHT = 4  # Filled packs uploading while the next fills: Hetzner gives about 11 MB/s per stream, 66 with four.
RESERVE_RETRY_SECONDS = 1.0  # First wait for chunks another builder holds; doubles to 30 s.


def converter_identity(layout, nydusd_blobs=False):
    """Everything besides the layer that decides a layer bootstrap's bytes."""
    whiteouts = "oci" if layout == "image" else "overlayfs"
    identity = f"{RAFS_CONVERTER};fs6;sha256;zstd;0x40000;owners;whiteouts={whiteouts};order=path"  # never --repeatable: it zeroes owners
    return identity + (";blob-toc;nydus-encoding" if nydusd_blobs else "")


def blob_tail(bootstrap, blob):
    """A converted blob's tail object (chunk_store.encode_tail)."""
    layout = blob_layout(bootstrap, Path(blob).name)
    with open(blob, "rb") as stream:
        stream.seek(layout[-1][0] + layout[-1][1])
        tail = stream.read(MAX_BOOTSTRAP_BYTES + 1)
    if not 0 < len(tail) <= MAX_BOOTSTRAP_BYTES:
        raise ValueError("nydus blob tail is missing or too large")
    return encode_tail(layout, tail)


def strip_environment_annotation(document):
    """A manifest derived from an annotated one must not name its old root
    (nydusify copies source annotations, S10)."""
    annotations = {name: value for name, value in (document.get("annotations") or {}).items()
                   if name != ENVIRONMENT_ANNOTATION}
    stripped = {name: value for name, value in document.items() if name != "annotations"}
    return stripped | ({"annotations": annotations} if annotations else {})


def _normal(name):
    name = name[2:] if name.startswith("./") else name
    name = name.strip("/")
    return "" if name == "." else name


def _path_order(member):
    name = _normal(member.name)
    return tuple(name.split("/")) if name else ()


def path_ordered_layer(source, destination):
    """Rewrite a layer tar depth-first in path order, unless it already is:
    nydus-image tar-rafs drops whiteouts of a layer that returns to a
    directory it left (OpenSWE's slim layers, M1 gate). A hardlink sorted
    before its target carries the data and the target links to it. Returns
    False, writing nothing, for a tar already in order (docker, BuildKit)."""
    with tarfile.open(source, "r:*") as reader:
        members = reader.getmembers()
        keys = [_path_order(member) for member in members]
        if all(left <= right for left, right in zip(keys, keys[1:])):
            return False
        plain = Path(destination).with_suffix(".plain")  # Seeking a compressed tar re-reads it.
        reader.fileobj.seek(0)
        with open(plain, "wb") as stream:
            shutil.copyfileobj(reader.fileobj, stream, 1 << 20)
    try:
        with tarfile.open(plain, "r:") as reader, tarfile.open(destination, "w", format=tarfile.PAX_FORMAT) as writer:
            members, latest, target = reader.getmembers(), {}, {}
            for member in members:  # A hardlink names the file written before it.
                if member.islnk():
                    target[id(member)] = latest.get(_normal(member.linkname))
                elif member.isfile():
                    latest[_normal(member.name)] = member
            primary = {}  # id(file member) -> the name its data went out under
            for member in sorted(members, key=_path_order):
                source_file = target.get(id(member)) if member.islnk() else member if member.isfile() else None
                if source_file is not None and id(source_file) in primary:
                    is_source = member is source_file
                    member = copy.copy(member)
                    drop = {"path", "linkpath"}
                    if is_source:
                        member.type, member.size = tarfile.LNKTYPE, 0
                        drop.add("size")
                    member.linkname = primary[id(source_file)]
                    if member.pax_headers:
                        member.pax_headers = {k: v for k, v in member.pax_headers.items() if k not in drop}
                    writer.addfile(member)
                elif source_file is not None:
                    primary[id(source_file)] = member.name
                    data = copy.copy(source_file)
                    data.name = member.name
                    if data.pax_headers:
                        data.pax_headers = {k: v for k, v in data.pax_headers.items() if k not in ("path", "linkpath")}
                    writer.addfile(data, reader.extractfile(source_file))
                else:
                    writer.addfile(member)
    finally:
        plain.unlink()
    return True


def overlay_whiteouts(source, destination):
    """Rewrite one OCI layer tar with overlayfs whiteouts: ``.wh.x`` becomes
    a 0/0 character device ``x`` and ``.wh..wh..opq`` an opaque xattr on its
    directory, so per-layer bootstraps stack under OverlayFS."""
    with tarfile.open(source, "r:*") as reader:
        members = reader.getmembers()
        opaque = {member.name.rsplit("/", 1)[0] if "/" in member.name else "."
                  for member in members if member.name.rsplit("/", 1)[-1] == _OPAQUE}
        named = {member.name.rstrip("/") for member in members if member.isdir()}
        with tarfile.open(destination, "w", format=tarfile.PAX_FORMAT) as writer:
            for directory in sorted(opaque - named):  # An opaque directory the layer only implies.
                info = tarfile.TarInfo(directory)
                info.type, info.mode, info.pax_headers = tarfile.DIRTYPE, 0o755, {_OVERLAY_OPAQUE: "y"}
                writer.addfile(info)
            for member in members:
                parent, _, base = member.name.rpartition("/")
                if base == _OPAQUE:
                    continue
                if base.startswith(".wh."):
                    info = tarfile.TarInfo((parent + "/" if parent else "") + base[4:])
                    info.type, info.devmajor, info.devminor, info.mtime = tarfile.CHRTYPE, 0, 0, member.mtime
                    writer.addfile(info)
                    continue
                if member.isdir() and member.name.rstrip("/") in opaque:
                    member.pax_headers = {**member.pax_headers, _OVERLAY_OPAQUE: "y"}
                writer.addfile(member, reader.extractfile(member) if member.isfile() else None)


def _run_nydus_image(cmd, *, timeout):
    try:
        return subprocess.run(cmd, check=True, capture_output=True, timeout=timeout)
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout or b"").decode("utf-8", errors="replace").strip()
        if len(detail) > 1500:
            detail = detail[-1500:]
        subcommand = cmd[1] if len(cmd) > 1 else "command"
        suffix = f": {detail}" if detail else ""
        raise RuntimeError(f"nydus-image {subcommand} failed (exit {exc.returncode}){suffix}") from exc


def _by_id(bootstrap):
    """A parsed bootstrap's chunk records by id, the first (in blob order) of each."""
    first = {}
    for chunk in sorted(bootstrap.chunks, key=lambda chunk: chunk[5]):
        first.setdefault(chunk[0], chunk)
    return first


@dataclass
class LayerResult:
    diff_id: str
    bootstrap: bytes
    blob_id: str  # "" for a layer without file data.
    reused: bool = False


@dataclass
class RafsConverter:
    """Builder side of the chunk store; ``index`` holds the write token."""
    registry: object  # EnvironmentArtifactRegistry
    store: object  # ChunkObjectStore
    index: object  # ChunkIndexClient
    signing_key: object
    work_root: Path
    nydus_image: str = "nydus-image"
    layout: str = "image"
    # Spike: blobs nydusd can read through the store node (blob-toc for chunk
    # digests, nydus's own chunk bytes, and each blob's tail kept).
    nydusd_blobs: bool = False
    verifier: object = None  # (images, layer tars) -> None; raises on any difference
    owner: str = field(default_factory=lambda: f"{socket.gethostname()}:{os.getpid()}")
    step: object = None  # Crash injection: called with each name in STEPS.
    metrics: dict = field(default_factory=dict)
    _metrics_guard: object = field(default_factory=threading.Lock, repr=False, compare=False)

    def _step(self, name, **details):
        if self.step is not None:
            self.step(name, **details)

    def _count(self, name, value=1):
        with self._metrics_guard:  # Pack uploads count from their threads.
            self.metrics[name] = self.metrics.get(name, 0) + value

    @contextmanager
    def _timed(self, name):
        started = time.monotonic()
        try:
            yield
        finally:
            self._count(name + "_s", round(time.monotonic() - started, 3))

    def convert(self, repository, reference, *, attach_tag=None, delete_replaced=False):
        """Convert one image already in our registry; returns its root digest.

        ``attach_tag`` also tags a copy of the image manifest annotated with
        the new root (replacing any old one), so workers can run it before
        M2's dispatched roots; the source tag is never rewritten unless
        ``attach_tag == reference``. When ``delete_replaced`` is set and
        ``attach_tag == reference`` (a tag owned by the build), delete the
        replaced pre-annotation manifest revision so it does not pin OCI layers.
        """
        result = self._convert(repository, reference)
        if attach_tag is not None:
            result["image_manifest"] = attach_converted_environment(
                self.registry.client,
                repository,
                reference,
                attach_tag=attach_tag,
                root_digest=result["root"],
                source_image=result["source_image"],
                delete_replaced=delete_replaced,
            )
        return result

    def _convert(self, repository, reference):
        if self.layout not in ("image", "layer"):
            raise ValueError("unknown RAFS mount granularity")
        client = self.registry.client
        document, _ = client.manifest_document(repository, reference)
        descriptor, layers = document.get("config"), document.get("layers")
        if (document.get("mediaType") not in (OCI_IMAGE, DOCKER_MANIFEST) or not isinstance(descriptor, dict)
                or not isinstance(layers, list) or type(descriptor.get("size")) is not int):
            raise ValueError("chunk-store conversion needs one OCI or Docker image manifest")
        config_digest = require_digest(descriptor.get("digest"))
        payload = client.blob_bytes(repository, config_digest, max_bytes=descriptor["size"])
        if content_digest(payload) != config_digest:
            raise ValueError("image config identity mismatch")
        return self._convert_manifest(
            repository,
            layers,
            config_digest,
            json.loads(payload),
        )

    def convert_oci_tar(self, oci_tar_path):
        """Convert a local OCI image layout tar directly into the chunk store
        without pushing OCI layers to the private registry.

        Returns the published root, source config digest, and the canonical
        annotated OCI manifest digest for ``image_roots`` dispatch.
        """
        if self.layout not in ("image", "layer"):
            raise ValueError("unknown RAFS mount granularity")
        with tarfile.open(Path(oci_tar_path), "r:*") as archive:
            members = {
                member.name[2:] if member.name.startswith("./") else member.name: member
                for member in archive.getmembers()
                if member.isfile()
            }

            def read_member(name: str) -> bytes:
                member = members.get(name)
                if member is None:
                    raise ValueError(f"OCI layout tar is missing {name}")
                handle = archive.extractfile(member)
                if handle is None:
                    raise ValueError(f"OCI layout tar entry {name} is unreadable")
                with handle:
                    return handle.read()

            def read_blob(digest: str) -> bytes:
                normalized = require_digest(digest)
                data = read_member("blobs/sha256/" + normalized[7:])
                if content_digest(data) != normalized:
                    raise ValueError(f"OCI layout blob {normalized} identity mismatch")
                return data

            index_doc = json.loads(read_member("index.json"))
            manifests = index_doc.get("manifests")
            if not isinstance(manifests, list) or not manifests:
                raise ValueError("OCI layout index.json has no manifests")
            selected = manifests[0]
            if len(manifests) > 1:
                for item in manifests:
                    plat = item.get("platform") or {}
                    if plat.get("os") == "linux" and plat.get("architecture") == "amd64":
                        selected = item
                        break
            manifest_bytes = read_blob(require_digest(selected.get("digest")))
            document = json.loads(manifest_bytes)
            if isinstance(document.get("manifests"), list):
                nested = document["manifests"]
                chosen = nested[0]
                for item in nested:
                    plat = item.get("platform") or {}
                    if plat.get("os") == "linux" and plat.get("architecture") == "amd64":
                        chosen = item
                        break
                manifest_bytes = read_blob(require_digest(chosen.get("digest")))
                document = json.loads(manifest_bytes)
            descriptor, layers = document.get("config"), document.get("layers")
            if (document.get("mediaType") not in (OCI_IMAGE, DOCKER_MANIFEST) or not isinstance(descriptor, dict)
                    or not isinstance(layers, list) or type(descriptor.get("size")) is not int):
                raise ValueError("chunk-store conversion needs one OCI or Docker image manifest")
            config_digest = require_digest(descriptor.get("digest"))
            config_bytes = read_blob(config_digest)
            if len(config_bytes) != descriptor["size"]:
                raise ValueError("image config size mismatch")

            def fetch_local_layer(layer_desc, diff_id, scratch):
                return self._extract_oci_layer(archive, members, layer_desc, diff_id, scratch)

            result = self._convert_manifest(
                "",
                layers,
                config_digest,
                json.loads(config_bytes),
                fetch_layer=fetch_local_layer,
            )
        annotated = strip_environment_annotation(document)
        annotated["annotations"] = {**annotated.get("annotations", {}), ENVIRONMENT_ANNOTATION: result["root"]}
        result["image_manifest"] = content_digest(canonical_bytes(annotated))
        return result

    def _extract_oci_layer(self, archive, members, descriptor, diff_id, scratch):
        blob_digest = require_digest(descriptor.get("digest"))
        media = descriptor.get("mediaType", "")
        target = scratch / (blob_digest[7:] + ".layer")
        if target.exists():
            return target
        member = members.get("blobs/sha256/" + blob_digest[7:])
        if member is None:
            raise ValueError(f"OCI layout tar is missing layer blob {blob_digest}")
        handle = archive.extractfile(member)
        if handle is None:
            raise ValueError(f"OCI layout layer blob {blob_digest} is unreadable")
        is_zstd = "zstd" in media
        part = Path(str(target) + (".zst.part" if is_zstd else ".part"))
        digest = hashlib.sha256()
        with handle, open(part, "wb") as stream:
            while chunk := handle.read(1 << 20):
                digest.update(chunk)
                stream.write(chunk)
        if "sha256:" + digest.hexdigest() != blob_digest:
            part.unlink(missing_ok=True)
            raise ValueError("layer blob identity mismatch")
        diff = hashlib.sha256()
        if is_zstd:
            unpacked = Path(str(target) + ".part")
            try:
                with zstd_stream.open(part, "rb") as reader, open(unpacked, "wb") as writer:
                    while chunk := reader.read(1 << 20):
                        diff.update(chunk)
                        writer.write(chunk)
            except zstd_stream.ZstdError as exc:
                unpacked.unlink(missing_ok=True)
                raise ValueError(f"invalid zstd OCI layer: {exc}") from exc
            finally:
                part.unlink(missing_ok=True)
            if "sha256:" + diff.hexdigest() != diff_id:
                unpacked.unlink(missing_ok=True)
                raise ValueError("layer diff_id does not match the image config")
            os.replace(unpacked, target)
            return target
        with (gzip.open if media.endswith(("gzip", "tar.gzip")) else open)(part, "rb") as stream:
            while chunk := stream.read(1 << 20):
                diff.update(chunk)
        if "sha256:" + diff.hexdigest() != diff_id:
            part.unlink(missing_ok=True)
            raise ValueError("layer diff_id does not match the image config")
        os.replace(part, target)
        return target

    def _convert_manifest(self, repository, layers, config_digest, config, *, fetch_layer=None):
        diff_ids = list(config.get("rootfs", {}).get("diff_ids") or ())
        if len(diff_ids) != len(layers) or not diff_ids:
            raise ValueError("image config and manifest list different layers")
        self.work_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        with TemporaryDirectory(dir=self.work_root) as temporary:
            scratch = Path(temporary)
            results, tars = [], []
            for layer, diff_id in zip(layers, diff_ids):
                if diff_id == EMPTY_LAYER_DIFF_ID:
                    continue
                result, tar = self._layer(
                    repository, layer, require_digest(diff_id), scratch, fetch_layer=fetch_layer
                )
                results.append(result)
                tars.append(tar)
            if not results or (self.layout == "layer" and len(results) > MAX_LAYERS_PER_ROOT):
                raise ValueError("image has no layers this granularity can mount")
            if self.layout == "image":
                images = [(self._merge(results, scratch), config_digest, [result.diff_id for result in results])]
                self._step("image_merged")
            else:
                images = [(result.bootstrap, None, [result.diff_id]) for result in results]
            signed = [self._component(bootstrap, source, sources) for bootstrap, source, sources in images]
            if self.verifier is not None:
                self.verifier(signed, tars)
            self._step("verified")
            return self._publish(signed, config_digest, config.get("config") or {}, diff_ids)

    def _release_layer(self, diff_id, converter):
        release = getattr(self.index, "release_layer", None)
        if release is None:
            return
        try:
            release(diff_id, converter, self.owner)
        except Exception as exc:  # noqa: BLE001 - best-effort cleanup on failure
            _LOG.warning("could not release layer claim for %s: %s", diff_id, exc)

    def _layer(self, repository, descriptor, diff_id, scratch, *, local=None, fetch_layer=None):
        """Claim, convert, pack and commit one layer, or reuse its bootstrap.
        ``local`` is the layer as an uncompressed tar already on disk."""
        converter = converter_identity(self.layout, self.nydusd_blobs)
        while True:
            claim = self.index.claim_layer(diff_id, converter, self.owner)
            if claim["state"] != "busy":
                break
            time.sleep(min(30, max(1, claim.get("retry_after", 1))))  # Another builder converts it.
        claimed = claim["state"] == "claimed"
        try:
            need_tar = self.verifier is not None or claim["state"] != "complete"
            fetcher = fetch_layer or (lambda desc, did, scr: self._download(repository, desc, did, scr))
            if local is not None:
                tar, descriptor = Path(local), {"mediaType": "application/vnd.oci.image.layer.v1.tar"}
            else:
                tar = fetcher(descriptor, diff_id, scratch) if need_tar else None
            if claim["state"] == "complete":
                key = bootstrap_key(self.store.prefix, require_digest(claim["bootstrap"])[7:])
                compressed = self.store.get(key, MAX_BOOTSTRAP_BYTES)
                bootstrap = zstd_decompress(compressed, zstd_content_size(compressed, MAX_BOOTSTRAP_BYTES))
                if content_digest(bootstrap) != claim["bootstrap"]:
                    raise ValueError("cached layer bootstrap identity mismatch")
                parsed = parse_bootstrap(bootstrap)
                if not self._misencoded(_by_id(parsed), list(_by_id(parsed))):
                    self._count("layers_reused")
                    return LayerResult(diff_id, bootstrap, parsed.devices[0][0] if parsed.devices else "", True), tar
                # Converted before its chunks' encodings were checked: convert it again.
                self._count("layers_repaired")
                if tar is None:
                    tar = fetcher(descriptor, diff_id, scratch)
            work = scratch / diff_id[7:19]
            (work / "blobs").mkdir(parents=True)
            layer, gzipped = tar, descriptor.get("mediaType", "").endswith(("gzip", "tar.gzip"))
            with self._timed("layer_order"):
                if path_ordered_layer(tar, work / "ordered.tar"):  # The verifier still reads the original.
                    layer, gzipped = work / "ordered.tar", False
                    self._count("layers_reordered")
            if self.layout == "layer":
                source, kind = work / "overlay.tar", ["-t", "tar-rafs", "--whiteout-spec", "none"]
                overlay_whiteouts(layer, source)
            else:
                source, kind = layer, ["-t", "targz-rafs" if gzipped else "tar-rafs"]
            output = work / "layer.json"
            if self.nydusd_blobs:
                kind = [*kind, "--features", "blob-toc"]
            with self._timed("layer_create"):
                _run_nydus_image([self.nydus_image, "create", *kind, "--fs-version", "6", "--digester", "sha256",
                                  "--compressor", "zstd", "--chunk-size", "0x40000",
                                  "-D", str(work / "blobs"), "-B", str(work / "layer.boot"), "-J", str(output), str(source)],
                                 timeout=3600)
            blobs = json.loads(output.read_text())["blobs"]
            bootstrap = (work / "layer.boot").read_bytes()
            parsed = parse_bootstrap(bootstrap)
            if len(blobs) > 1 or [device[0] for device in parsed.devices] != blobs:
                raise ValueError("nydus-image produced an unexpected blob table for one layer")
            self._step("layer_converted", diff_id=diff_id)
            if blobs:
                with self._timed("layer_pack"):
                    self._pack(parsed, work / "blobs" / blobs[0], work, diff_id)
                if self.nydusd_blobs:
                    self.store.put_bytes(tail_key(self.store.prefix, blobs[0]), blob_tail(parsed, work / "blobs" / blobs[0]))
            bootstrap_digest = content_digest(bootstrap)
            self.store.put_bytes(bootstrap_key(self.store.prefix, bootstrap_digest[7:]), zstd_compress(bootstrap))
            self._step("layer_bootstrap_put", diff_id=diff_id)
            self.index.commit([], {"diff_id": diff_id, "converter": converter, "bootstrap": bootstrap_digest})
            claimed = False
            self._step("layer_committed", diff_id=diff_id)
            self._count("layers_converted")
            return LayerResult(diff_id, bootstrap, blobs[0] if blobs else ""), tar
        except BaseException:
            if claimed:
                self._release_layer(diff_id, converter)
            raise

    def _download(self, repository, descriptor, diff_id, scratch):
        """The layer from our registry (no upstream pulls), digest and diff_id checked."""
        media = descriptor.get("mediaType", "")
        target = scratch / (require_digest(descriptor.get("digest"))[7:] + ".layer")
        if target.exists():
            return target
        is_zstd = "zstd" in media
        part = Path(str(target) + (".zst.part" if is_zstd else ".part"))
        digest = hashlib.sha256()
        with self.registry.client.open_blob(repository, descriptor["digest"]) as response, \
                open(part, "wb") as stream:
            while chunk := response.read(1 << 20):
                digest.update(chunk)
                stream.write(chunk)
        if "sha256:" + digest.hexdigest() != descriptor["digest"]:
            part.unlink(missing_ok=True)
            raise ValueError("layer blob identity mismatch")
        diff = hashlib.sha256()
        if is_zstd:
            unpacked = Path(str(target) + ".part")
            try:
                with zstd_stream.open(part, "rb") as reader, open(unpacked, "wb") as writer:
                    while chunk := reader.read(1 << 20):
                        diff.update(chunk)
                        writer.write(chunk)
            except zstd_stream.ZstdError as exc:
                unpacked.unlink(missing_ok=True)
                raise ValueError(f"invalid zstd OCI layer: {exc}") from exc
            finally:
                part.unlink(missing_ok=True)
            if "sha256:" + diff.hexdigest() != diff_id:
                unpacked.unlink(missing_ok=True)
                raise ValueError("layer diff_id does not match the image config")
            os.replace(unpacked, target)
            return target
        with (gzip.open if media.endswith(("gzip", "tar.gzip")) else open)(part, "rb") as stream:
            while chunk := stream.read(1 << 20):
                diff.update(chunk)
        if "sha256:" + diff.hexdigest() != diff_id:
            part.unlink(missing_ok=True)
            raise ValueError("layer diff_id does not match the image config")
        os.replace(part, target)
        return target

    def _pack(self, bootstrap, blob, work, diff_id):
        """Reserve, verify, pack, upload and commit the chunks the index does
        not know, in blob order, one pack at a time.

        Converters running at once share chunks across different layers. Each
        reserves a batch before packing it, so a chunk is packed once (M1 gate
        run 2: 2.3 GB of dead pack bytes in 20 GB with per-pack commits alone).
        A chunk another builder holds is asked for again only after this
        builder's own pack is committed, so no two builders wait on each other;
        a dead builder's hold lapses and the chunk is packed here. Every chunk
        is committed before the layer is.

        nydusd's blobs are rebuilt from stored chunks byte for byte, so with
        ``nydusd_blobs`` a known chunk stored in another encoding (a
        conversion without it stores some chunks raw that nydus compressed) is
        packed again as nydus wrote it, and its index row moves to that copy.
        """
        first = _by_id(bootstrap)
        count, writer, superseding, uploads = 0, None, [], []
        # Packs upload while the next one fills: a pack's put and commit overlap packing.
        uploader = ThreadPoolExecutor(UPLOADS_IN_FLIGHT, thread_name_prefix="pack-upload")

        def upload(writer, digest, size, supersede):
            with self._timed("pack_put"):  # Summed over packs uploading at once.
                self.store.put_file(pack_key(self.store.prefix, digest), writer.path, size)
            self._count("pack_bytes", size)
            self._step("pack_put", diff_id=diff_id, pack=digest)
            # A pack is durable in S3 before any index row names it.
            self.index.commit([{"digest": digest, "size": size}], supersede=supersede)
            self._step("pack_committed", diff_id=diff_id, pack=digest)
            Path(writer.path).unlink(missing_ok=True)

        def flush(writer):
            digest, size = writer.finish()
            uploads.append(uploader.submit(upload, writer, digest, size, tuple(superseding)))
            superseding.clear()
            pending = [future for future in uploads if not future.done()]
            if len(pending) > UPLOADS_IN_FLIGHT:  # Bounded scratch: at most this many filled packs wait.
                with self._timed("pack_upload_wait"):  # Filling waits for uploads: they are the limit.
                    wait(pending, return_when=FIRST_COMPLETED)

        def drain():
            """Every pack this run filled is committed (or its error raised)."""
            with self._timed("pack_upload_wait"):
                for future in uploads:
                    future.result()
            uploads.clear()

        def pack(ids, source):
            """Pack the ids this builder reserves; returns those another holds."""
            nonlocal count, writer
            held, start = [], 0
            while start < len(ids):
                batch = ids[start:start + LOOKUP_BATCH]
                following = start + len(batch)
                states = self.index.reserve(batch, self.owner)
                restore = self._misencoded(first, [i for i, state in zip(batch, states) if state == KNOWN])
                for offset, (chunk_id, state) in enumerate(zip(batch, states)):
                    if state == BUSY:
                        held.append(chunk_id)
                    if state != RESERVED and chunk_id not in restore:
                        continue
                    _, _, flags, csize, usize, coff, _ = first[chunk_id]
                    payload = os.pread(source.fileno(), csize, coff)
                    stored, encoding = store_encoding(payload, usize, flags, keep=self.nydusd_blobs)
                    decode_chunk(stored, usize, encoding, chunk_id)  # Every new chunk decodes to its id.
                    if writer is not None and not writer.fits(len(stored)):
                        flush(writer)
                        writer, following = None, start + offset  # Renew the rest of the batch.
                        break
                    if writer is None:
                        writer = PackWriter(work / f"pack-{count}")
                        count += 1
                    writer.add(chunk_id, stored, usize, encoding)
                    if chunk_id in restore:
                        superseding.append(chunk_id)
                        self._count("chunks_reencoded")
                    else:
                        self._count("chunks_new")
                    self._count("chunk_bytes_new", len(stored))
                start = following
            if writer is not None:
                flush(writer)
                writer = None
            drain()  # Our own chunks are committed before we ask again for others' holds.
            return held

        try:
            with open(blob, "rb") as source:
                held, delay = pack(list(first), source), RESERVE_RETRY_SECONDS
                while held:
                    self._count("chunks_waited", len(held))
                    time.sleep(delay)  # The holder commits them, or its hold lapses.
                    held, delay = pack(held, source), min(30, delay * 2)
        finally:
            uploader.shutdown(wait=True)
        if self._misencoded(first, list(first)):
            raise ValueError("chunks of this layer stay stored in another encoding than its nydusd blob needs")

    def _misencoded(self, chunks, ids):
        """The ``ids`` (of ``chunks``, bootstrap chunk records by id) whose
        stored copy is not the one a nydusd blob needs; none without nydusd blobs."""
        if not self.nydusd_blobs or not ids:
            return set()
        found = self.index.locate(ids)
        return {chunk_id for chunk_id, (_, _, clen, flags) in zip(ids, found.entries)
                if (clen, flags) != (chunks[chunk_id][3], ZSTD if chunks[chunk_id][2] & 1 else RAW)}

    def _merge(self, results, scratch):
        paths = []
        for position, result in enumerate(results):
            path = scratch / f"merge-{position}.boot"
            path.write_bytes(result.bootstrap)
            paths.append(str(path))
        output = scratch / "image.boot"
        # --original-blob-ids, or merge names blobs after bootstrap files (S10).
        _run_nydus_image([self.nydus_image, "merge", "--original-blob-ids", ",".join(r.blob_id for r in results),
                          "-B", str(output), "-J", str(scratch / "image.json"), *paths],
                         timeout=600)
        return output.read_bytes()

    def _component(self, bootstrap, source_image, source_layers):
        parsed = parse_bootstrap(bootstrap)
        chunk_map = chunk_map_from_bootstrap(parsed)
        encoded = chunk_map.encode()
        # Every id is committed and live; the reply locates this conversion's
        # packs and the store's for the verification mount.
        locator = self.index.locate(list(chunk_map.ids)) if chunk_map.ids else Locator(0, (), (), {})
        bootstrap_digest, map_digest = content_digest(bootstrap), content_digest(encoded)
        self.store.put_bytes(bootstrap_key(self.store.prefix, bootstrap_digest[7:]), zstd_compress(bootstrap))
        self.store.put_bytes(chunk_map_key(self.store.prefix, map_digest[7:]), encoded)
        self._step("metadata_put")
        component = sign_rafs_component(
            source_image=source_image, source_layers=source_layers,
            bootstrap={"digest": bootstrap_digest, "size": len(bootstrap)},
            chunk_map={"digest": map_digest, "size": len(encoded)}, device_size=chunk_map.device_size,
            layout=self.layout, signing_key=self.signing_key)
        self._step("component_signed")
        return component, bootstrap, chunk_map, locator

    def _publish(self, signed, config_digest, process, diff_ids):
        from .environment_manifest import EnvironmentManifest
        digests = []
        for component, *_ in signed:
            # One tag per component: images with equal layers but another
            # config share the chunk map, never the component.
            tag = "rafs-" + hashlib.sha256(canonical_bytes(component.to_dict())).hexdigest()
            digest = self.registry.publish_rafs(component, tag=tag)
            self._step("component_published")
            self.index.register(digest, component.bootstrap["digest"], component.chunk_map)
            self._step("registered")
            digests.append(digest)
        image_config = {"Entrypoint": process.get("Entrypoint") or [], "Cmd": process.get("Cmd") or [],
                        "Env": process.get("Env") or [], "WorkingDir": process.get("WorkingDir") or "",
                        "User": process.get("User") or ""}
        tag = "rafs-root-" + hashlib.sha256(canonical_bytes([config_digest, digests])).hexdigest()
        root = publish_environment(self.registry, source_image=config_digest,
                                   environment=EnvironmentManifest(digests[0], toolkits=tuple(digests[1:])),
                                   image_config=image_config, signing_key=self.signing_key, tag=tag,
                                   source_diff_ids=diff_ids)
        self._step("root_published")
        return {"root": root, "components": digests, "source_image": config_digest, "metrics": dict(self.metrics)}



def attach_converted_environment(
    client,
    repository,
    reference,
    *,
    attach_tag,
    root_digest,
    source_image,
    delete_replaced=False,
):
    """Tag an annotated copy of ``repository:reference`` and optionally delete the replaced manifest."""
    document, headers = client.manifest_document(repository, reference)
    if document.get("config", {}).get("digest") != source_image:
        raise ValueError("the image changed during conversion")
    old_digest = next(
        (
            str(value).strip()
            for key, value in (headers or {}).items()
            if key.lower() == "docker-content-digest" and str(value).strip()
        ),
        "",
    )
    if not old_digest and delete_replaced:
        old_digest = content_digest(canonical_bytes(document))
    annotated = strip_environment_annotation(document)
    annotated["annotations"] = {**annotated.get("annotations", {}), ENVIRONMENT_ANNOTATION: root_digest}
    payload = canonical_bytes(annotated)
    new_digest = content_digest(payload)
    client.put_manifest(repository, attach_tag, payload, media_type=document["mediaType"])
    if (
        delete_replaced
        and attach_tag == reference
        and old_digest
        and old_digest != new_digest
        and not str(reference).startswith("sha256:")
    ):
        try:
            client.delete_manifest(repository, old_digest)
        except RegistryRequestError as exc:
            if exc.status_code != 404:
                _LOG.warning(
                    "could not delete replaced pre-annotation manifest %s@%s: %s",
                    repository,
                    old_digest,
                    exc,
                )
    return new_digest


def rafs_build_publisher(registry, store, index, signing_key, work_root):
    """A builder's last step: the built image converted into the chunk store.

    Calling the returned publisher converts a pushed tag in the registry and
    returns the annotated manifest digest. ``publish_oci_tar(spec, oci_tar)``
    converts directly from a local OCI layout tar exported by BuildKit without
    pushing any OCI layer blobs to the private registry.
    """
    from .build_deadline import _measure
    from .managed_registry import registry_repository_tag_from_image_ref

    class _RafsBuildPublisher:
        def _converter(self):
            return RafsConverter(
                registry,
                store.object_store(),
                index,
                signing_key,
                Path(work_root),
                nydus_image=store.nydus_image,
                layout=store.mount_granularity,
                nydusd_blobs=store.nydusd is not None,
            )

        def __call__(self, spec):
            coordinates = registry_repository_tag_from_image_ref(spec.tag)
            if coordinates is None:
                raise ValueError("chunk-store publication needs an image in the managed registry")
            repository, tag = coordinates
            started = time.monotonic()
            result = self._converter().convert(
                repository, tag, attach_tag=tag, delete_replaced=True
            )  # The build owns its tag.
            _measure("rafs_convert_ms", round((time.monotonic() - started) * 1000, 3))
            for name, value in result["metrics"].items():
                _measure("rafs_" + name, value)
            return result["image_manifest"]

        def publish_oci_tar(self, spec, oci_tar: Path) -> dict:
            coordinates = registry_repository_tag_from_image_ref(spec.tag)
            if coordinates is None:
                raise ValueError("chunk-store publication needs an image in the managed registry")
            started = time.monotonic()
            result = self._converter().convert_oci_tar(Path(oci_tar))
            _measure("rafs_convert_ms", round((time.monotonic() - started) * 1000, 3))
            for name, value in result["metrics"].items():
                _measure("rafs_" + name, value)
            return {
                "image_manifest": result["image_manifest"],
                "environment_root": result["root"],
                "source_image": result["source_image"],
            }

    return _RafsBuildPublisher()

# --- Commands: serve-chunk-index, convert-environment ---


def _chunk_store(path):
    from .config import DeploymentConfig
    selected = DeploymentConfig.from_file(Path(path)).immutable_environments
    return selected.chunk_store if selected is not None else None


def serve_chunk_index(args):
    """``ucloud-chunk-index`` on the gateway (``--config``) or, with
    ``store_node.serve_index``, on the store node (``--chunk-store-config``);
    exits 78 where it is not configured to run."""
    from .chunk_index import ChunkIndex, ChunkIndexServer, ChunkIndexService
    from .environment_config import ChunkStoreConfig, read_token
    on_node = args.chunk_store_config is not None
    store = ChunkStoreConfig.from_file(args.chunk_store_config) if on_node else _chunk_store(args.config)
    if store is None:
        print("immutable_environments.chunk_store is not configured", flush=True)
        return 78
    # The gateway's unit makes the tokens as the service user, even when the
    # index lives on the store node; store-node init copies them there.
    paths = (store.read_token_file, store.write_token_file)
    tokens = None if on_node else [read_token(path, create=True) for path in paths]
    if (store.store_node is not None and store.store_node.serve_index) != on_node:
        print("ucloud-chunk-index is configured to run on the other host", flush=True)
        return 78
    tokens = tokens or [read_token(path) for path in paths]
    Path(store.index_database).parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    service = ChunkIndexService(ChunkIndex(store.index_database), store.object_store(),
                                store_url=store.store_node.url if store.store_node else None)
    host, port = store.index_listen.rsplit(":", 1)
    with ChunkIndexServer((host, int(port)), service, read_token=tokens[0], write_token=tokens[1]) as server:
        server.serve_forever()
    return 0


def _registry_and_index(args, store):
    from .chunk_index import ChunkIndexClient
    from .environment_config import environment_registry_from_args, read_token
    registry = environment_registry_from_args(args)
    if registry is None or store is None:
        raise ValueError("chunk-store commands need environment registry trust and immutable_environments.chunk_store")
    return registry, ChunkIndexClient(store.index_url, read_token(args.chunk_index_token_file).decode())


def convert_command(args):
    from cryptography.hazmat.primitives.serialization import load_pem_private_key
    from .managed_registry import manifest_digest_from_image_ref, registry_repository_tag_from_image_ref
    store = _chunk_store(args.config)
    registry, index = _registry_and_index(args, store)
    coordinates = registry_repository_tag_from_image_ref(args.image_ref)
    if coordinates is None:
        raise ValueError("convert-environment needs an image in the managed registry")
    key = load_pem_private_key(Path(args.environment_signing_key).read_bytes(), password=None)
    converter = RafsConverter(registry, store.object_store(), index, key, args.work_root,
                              nydus_image=store.nydus_image, layout=args.layout or store.mount_granularity,
                              nydusd_blobs=args.nydusd_blobs,
                              **({"owner": args.owner} if args.owner else {}))
    result = converter.convert(coordinates[0], manifest_digest_from_image_ref(args.image_ref) or coordinates[1],
                               attach_tag=args.attach_tag or None)
    print(json.dumps(result, sort_keys=True))
    return 0


# A store node answers 503 when its own S3 fill misses a deadline (a cold
# cache under load); that is worth waiting for, unlike a 4xx or bad bytes.
def add_commands(subparsers):
    from .environment_config import add_environment_registry_args
    serve = subparsers.add_parser("serve-chunk-index", help="Run the chunk store index (ucloud-chunk-index).")
    where = serve.add_mutually_exclusive_group(required=True)
    where.add_argument("--config", type=Path, help="the gateway's deployment.json")
    where.add_argument("--chunk-store-config", type=Path, help="the store node's chunk_store JSON")
    serve.set_defaults(func=serve_chunk_index)
    from .chunk_store_node import add_commands as add_node_commands
    add_node_commands(subparsers)
    command = subparsers.add_parser("convert-environment", help="Convert a registry image into the chunk store (RAFS v6).")
    command.add_argument("--config", type=Path, required=True, help="deployment.json with chunk_store")
    command.add_argument("--chunk-index-token-file", type=Path, required=True)
    command.add_argument("--work-root", type=Path, required=True)
    add_environment_registry_args(command)
    command.add_argument("--image-ref", required=True)
    command.add_argument("--environment-signing-key", type=Path, required=True)
    command.add_argument("--layout", choices=("image", "layer"))
    command.add_argument("--owner", default="")
    command.add_argument("--attach-tag", default="", help="also tag an annotated copy for workers")
    command.add_argument("--nydusd-blobs", action="store_true",
                         help="spike: blob-toc blobs nydusd can read through the store node")
    command.set_defaults(func=convert_command)

