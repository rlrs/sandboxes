"""Resolve client image names to protected, worker-pullable references."""

from __future__ import annotations

from collections import OrderedDict
import json
from pathlib import Path
from threading import RLock
import time
from typing import Any, Iterable

from ..image_inventory_cache import ImageInventoryCache, ImageInventorySnapshot
from ..image_models import ImageRecord
from ..managed_registry import (
    RegistryClient, RegistryRequestError, image_ref_with_manifest_digest, manifest_digest_from_image_ref,
    normalize_manifest_digest, registry_repository_tag_from_image_ref,
    registry_summary,
)
from ..registry_disk import RegistryDiskMonitor, RegistryDiskUsage
from ..routing import RoutingUnavailable, open_routing_store
from .fleet import FleetView, node_metadata
from .node_rpc import header_value
from .registry_refs import managed_registry_image_coordinates, managed_registry_worker_reference

IMAGE_REFERENCE_KIND_HEADER = "X-UCloud-Image-Reference-Kind"
MANAGED_REGISTRY_DIGEST_PROTECTION_UNAVAILABLE_ERROR_CODE = (
    "managed_registry_digest_protection_unavailable"
)
TRANSIENT_IMAGE_RESOLUTION_ERROR_CODES = frozenset(
    {
        "image_inventory_incomplete",
        MANAGED_REGISTRY_DIGEST_PROTECTION_UNAVAILABLE_ERROR_CODE,
    }
)
REGISTRY_METRICS_TIMEOUT_SECONDS = 1.5
REGISTRY_STATUS_CACHE_TTL_SECONDS = 30.0
REGISTRY_MANIFEST_CACHE_MAX_ENTRIES = 4096
REGISTRY_IMMUTABLE_MANIFEST_CACHE_TTL_SECONDS = 5 * 60.0
REGISTRY_MUTABLE_MANIFEST_CACHE_TTL_SECONDS = 5.0
IMAGE_EVICTED_ERROR_CODE = "image_evicted"
IMAGE_INVENTORY_CACHE_TTL_SECONDS = 5.0


class RegistryManifestResolutionCache:
    """Bound verification work for immutable digests and short-lived tag mappings."""

    def __init__(self, *, max_entries: int = REGISTRY_MANIFEST_CACHE_MAX_ENTRIES):
        self.max_entries = max(1, max_entries)
        self._lock = RLock()
        self._records: OrderedDict[tuple[str, str], tuple[str, float]] = OrderedDict()

    def get(self, repository: str, reference: str) -> str:
        key = repository, reference
        with self._lock:
            record = self._records.get(key)
            if record and record[1] > time.monotonic():
                self._records.move_to_end(key)
                return record[0]
            self._records.pop(key, None)
            return ""

    def clear(self) -> None:
        with self._lock:
            self._records.clear()

    def put(self, repository: str, reference: str, digest: str) -> None:
        if not (digest := normalize_manifest_digest(digest)):
            return
        ttl = (REGISTRY_IMMUTABLE_MANIFEST_CACHE_TTL_SECONDS if normalize_manifest_digest(reference)
               else REGISTRY_MUTABLE_MANIFEST_CACHE_TTL_SECONDS)
        key = repository, reference
        with self._lock:
            self._records[key] = digest, time.monotonic() + ttl
            self._records.move_to_end(key)
            if len(self._records) > self.max_entries:
                self._records.popitem(last=False)


class GatewayImageStore:
    """PostgreSQL-backed gateway catalog of known pushed/built image records."""

    def __init__(self, source: Path | Any) -> None:
        self._routing = (
            open_routing_store(Path(source))
            if isinstance(source, (str, Path))
            else source
        )
        self.path = Path(self._routing.path)

    def _decode_row(self, record_id: str, record_json: str) -> ImageRecord:
        raw = json.loads(record_json)
        record = ImageRecord.from_dict(raw) if isinstance(raw, dict) else None
        if record is None or record.id != record_id:
            raise ValueError("gateway image catalog contains an invalid record")
        return record

    def load(self) -> dict[str, ImageRecord]:
        with self._routing.read_connection() as conn:
            rows = conn.execute(
                "SELECT record_id, record_json FROM gateway_images ORDER BY record_id"
            ).fetchall()
        return {record_id: self._decode_row(record_id, payload) for record_id, payload in rows}

    def list(self) -> list[ImageRecord]:
        return list(self.load().values())

    def get(self, image_id: str) -> ImageRecord | None:
        with self._routing.read_connection() as conn:
            row = conn.execute(
                "SELECT record_json FROM gateway_images WHERE record_id = %s",
                (image_id,),
            ).fetchone()
        return None if row is None else self._decode_row(image_id, row[0])

    get_image = get

    def upsert(self, record: ImageRecord) -> ImageRecord:
        self.upsert_if_changed(record)
        return record

    def upsert_if_changed(self, record: ImageRecord) -> bool:
        payload = json.dumps(record.to_dict(), separators=(",", ":"), sort_keys=True)
        # Repeated terminal polls normally find the same publication.
        with self._routing.read_connection() as conn:
            if conn.execute(
                "SELECT 1 FROM gateway_images WHERE record_id = %s AND record_json = %s", (record.id, payload)
            ).fetchone():
                return False
        with self._routing.advisory_transaction("gateway-images") as conn:
            return bool(conn.execute(
                "INSERT INTO gateway_images (record_id, record_json) VALUES (%s, %s) "
                "ON CONFLICT (record_id) DO UPDATE SET record_json = EXCLUDED.record_json "
                "WHERE gateway_images.record_json <> EXCLUDED.record_json", (record.id, payload),
            ).rowcount)

    def delete_unchanged(self, records: Iterable[ImageRecord]) -> list[ImageRecord]:
        """A registry check can finish after a replacement build has reused the ID or tag."""
        expected = {record.id: record for record in records}
        if not expected:
            return []
        with self._routing.advisory_transaction("gateway-images") as conn:
            rows = conn.execute(
                "SELECT record_id, record_json FROM gateway_images WHERE record_id = ANY(%s) ORDER BY record_id",
                (list(expected),),
            ).fetchall()
            removed = [expected[key] for key, payload in rows if self._decode_row(key, payload) == expected[key]]
            if removed:
                conn.execute("DELETE FROM gateway_images WHERE record_id = ANY(%s)", ([r.id for r in removed],))
            return removed


class ImageResolution:
    """Turn image ids and tags into digest-pinned references workers can pull.

    Owns the fleet image inventory cache, the Registry status cache, the
    managed-manifest cache and the eviction epoch that flushes it, so one
    instance per server is shared by every request thread. Node RPCs go
    through the caller's Exchange, passed per call and never stored.
    """

    def __init__(
        self, *, image_manager: Any, registry_url: str | None,
        registry_worker_url: str | None, disk_monitor: RegistryDiskMonitor | None,
        fleet: FleetView, image_roots: Any = None,
    ) -> None:
        self.image_manager = image_manager
        # Chunk store M2: answers for a released image whose manifest is gone.
        self.image_roots = image_roots
        self.registry_url = registry_url
        self.registry_worker_url = registry_worker_url
        self.disk_monitor = disk_monitor
        self.fleet = fleet
        self.inventory_cache = ImageInventoryCache(ttl_seconds=IMAGE_INVENTORY_CACHE_TTL_SECONDS)
        self.manifest_cache = RegistryManifestResolutionCache() if registry_url else None
        # The disk monitor's last eviction the manifest cache was flushed for.
        self.eviction_epoch = ""
        self._status_lock = RLock()
        self._status: tuple[float, dict[str, Any]] | None = None

    def is_managed(self, image_ref: str) -> bool:
        """Whether the reference targets this deployment's managed Registry."""
        return bool(self.registry_url and managed_registry_image_coordinates(
            image_ref, self.registry_url, self.registry_worker_url or "") is not None)

    def inventory(self, ex: Any) -> dict[str, Any]:
        snapshot = self.cached_raw_inventory(ex)
        return {
            "images": self.enrich_records((*self.image_manager.list(), *snapshot.records)),
            "complete": snapshot.complete,
        }

    def cached_raw_inventory(self, ex: Any, image_id: str | None = None) -> ImageInventorySnapshot:
        return self.inventory_cache.get_or_load(lambda: self.load_raw_inventory(ex), image_id=image_id)

    def invalidate_inventory(self) -> None:
        self.inventory_cache.invalidate()

    def load_raw_inventory(self, ex: Any) -> ImageInventorySnapshot:
        """Only worker copies are cached. The gateway catalog supports exact ID reads."""
        images = []
        complete = True
        for node in self.fleet.ready_heartbeats():
            response = ex.proxy_request(node.node_url or "", "/v1/images", method="GET")
            records = response.json().get("images") if response.status < 400 else None
            if not isinstance(records, list):
                complete = False
                continue
            for record in records:
                if isinstance(record, dict):
                    images.append({**record, "node": node_metadata(node)})
                else:
                    complete = False
        return ImageInventorySnapshot(tuple(images), complete)

    def publish(self, build: dict[str, Any], image: Any = None) -> dict[str, Any] | None:
        """Adopt a builder result wherever it was first observed, including a later status poll."""
        if image is None and build.get("status") == "succeeded":
            image = build.get("image")
        if not isinstance(image, dict) or not image_record_available_to_sandboxes(image):
            return None
        root = str(build.get("environment_root") or "").strip()
        source = str(build.get("source_image") or "").strip()
        if self.image_roots and root and source:
            coordinates = registry_repository_tag_from_image_ref(str(image.get("tag") or ""))
            digest = str(image.get("manifest_digest") or "").strip()
            if coordinates and digest:
                repo, tag = coordinates
                self.image_roots.publish(repo, digest, root=root, config_digest=source, wave="import", direct_tag=tag)
        published = self._pin_record(image, publishing=True)
        build["image"] = published
        try:
            record = ImageRecord.from_dict(published)
        except ValueError:
            return published
        if self.image_manager.upsert_if_changed(record):
            self.invalidate_inventory()
        return published

    def _pin_record(self, record: dict[str, Any], *, publishing: bool = False) -> dict[str, Any] | None:
        """Check a record once. Only a definitively missing managed build leaves the inventory."""
        tag = str(record.get("tag") or "")
        digest = normalize_manifest_digest(str(record.get("manifest_digest") or ""))
        reference = image_ref_with_manifest_digest(tag, digest)
        if not self.is_managed(tag):
            pinned = manifest_digest_from_image_ref(reference) or digest
            return {**record, "manifest_digest": pinned} if pinned else record
        try:
            pinned = self.resolve_and_protect_manifest(reference)
        except RegistryRequestError as exc:
            if (exc.status_code == 404 and not publishing and image_record_available_to_sandboxes(record)
                    and str(record.get("source") or "").startswith("build:")):
                return None
            pinned = ""
        except (OSError, ValueError, RoutingUnavailable):
            pinned = ""
        # A temporary protection failure must never advertise an unprotected digest.
        return {**record, "manifest_digest": pinned}

    def enrich_records(self, records: Iterable[ImageRecord | dict[str, Any]]) -> list[dict[str, Any]]:
        images, missing = [], []
        for record in records:
            local = isinstance(record, ImageRecord)
            pinned = self._pin_record(record.to_dict() if local else record)
            if pinned is not None:
                if local:
                    pinned["location"] = "control-plane"
                images.append(pinned)
            elif local:
                missing.append(record)
        if missing:
            self.image_manager.delete_unchanged(missing)
        return images

    def registry_status(self) -> dict[str, Any]:
        result = self.registry_catalog_status()
        monitor = self.disk_monitor
        result["disk"] = monitor.status() if monitor is not None else None
        return result

    def registry_catalog_status(self) -> dict[str, Any]:
        empty = {
            "configured": bool(self.registry_url), "ok": False, "url": self.registry_url or "",
            "repository_count": 0, "scanned_repository_count": 0, "scanned_tag_count": 0,
            "visible_tag_count": 0, "catalog_truncated": False, "repositories": [],
        }
        if not self.registry_url:
            return empty
        client = RegistryClient(self.registry_url, timeout_seconds=REGISTRY_METRICS_TIMEOUT_SECONDS)
        try:
            return registry_summary(client)
        except Exception as exc:
            return {**empty, "error": str(exc)}

    def registry_status_cached(self, *, force_refresh: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        with self._status_lock:
            if (
                not force_refresh
                and self._status is not None
                and now - self._status[0] <= REGISTRY_STATUS_CACHE_TTL_SECONDS
            ):
                return {**self._status[1], "cached": True}
            result = self.registry_status()
            result["cached"] = False
            self._status = (now, dict(result))
            return result

    def managed_manifest_digest(self, image_ref: str) -> str:
        try:
            return self.resolve_and_protect_manifest(image_ref)
        except (OSError, ValueError, RoutingUnavailable):
            return ""

    def resolve_and_protect_manifest(self, image_ref: str) -> str:
        existing = manifest_digest_from_image_ref(image_ref)
        if not self.registry_url:
            return existing
        coordinates = managed_registry_image_coordinates(
            image_ref, self.registry_url, self.registry_worker_url or "",
        )
        if coordinates is None:
            return existing
        repository, image_tag = coordinates
        reference = existing or image_tag
        cache = self.manifest_cache_current()
        if cache is not None:
            cached = cache.get(repository, reference)
            if cached:
                return cached
        client = RegistryClient(self.registry_url)
        try:
            digest = normalize_manifest_digest(client.manifest_digest(repository, reference))
            if not digest or (existing and digest != existing):
                return ""
            client.ensure_digest_protection_tag(repository, digest)
        except RegistryRequestError as exc:
            # A re-pushed tag wins. Only a registry miss may fall back to a released root.
            if exc.status_code != 404 or self.image_roots is None:
                raise
            digest = self.image_roots.released_digest(repository, reference)
            if not digest or (existing and digest != existing):
                raise
        if cache is not None:
            cache.put(repository, reference, digest)
            if reference != digest:
                cache.put(repository, digest, digest)
        return digest

    def manifest_cache_current(self) -> RegistryManifestResolutionCache | None:
        """The manifest cache, emptied after each disk-pressure eviction.

        Eviction runs in the root maintenance unit; a cached resolution would
        otherwise keep pinning creates to a deleted manifest for minutes.
        """

        cache = self.manifest_cache
        monitor = self.disk_monitor
        if cache is None or monitor is None:
            return cache
        epoch = str(monitor.maintenance_state().get("last_eviction_at") or "")
        if epoch != self.eviction_epoch:
            cache.clear()
            self.eviction_epoch = epoch
        return cache

    def evicted_image_error(self, image: str) -> dict[str, Any] | None:
        monitor = self.disk_monitor
        if monitor is None or not _looks_like_image_id_reference(image):
            return None
        record = monitor.evicted_image(image)
        if record is None:
            return None
        return {
            "error": (
                f"image {image} was evicted from the registry under disk "
                f"pressure at {record.get('evicted_at')}; build it again"
            ),
            "error_code": IMAGE_EVICTED_ERROR_CODE,
            "retryable": False,
            "rebuild_required": True,
            "image_id": image,
        }

    def disk_refusal(self) -> RegistryDiskUsage | None:
        monitor = self.disk_monitor
        return monitor.refusal() if monitor is not None else None

    def resolve(
        self, ex: Any, image: str, *, reference_kind: str = "auto",
    ) -> tuple[str, dict[str, Any] | None]:
        if reference_kind not in {"auto", "name", "registry"}:
            raise ValueError(f"unsupported image reference kind: {reference_kind!r}")
        digest = manifest_digest_from_image_ref(image)
        if digest or reference_kind != "name":
            pinned = self.managed_manifest_digest(image)
            if digest and self.is_managed(image) and pinned != digest:
                return image, _digest_protection_unavailable(image=image)
            if digest or pinned:
                return self.worker_reference(image if digest else image_ref_with_manifest_digest(image, pinned)), None
            if reference_kind == "registry" or not _looks_like_image_id_reference(image):
                return image, None

        # A published ID wins without consulting the fleet. Only a miss or an
        # unavailable local copy needs the worker index.
        local = self.image_manager.get_image(image)
        matches = self.enrich_records([local]) if local else []
        if not matches or not image_record_available_to_sandboxes(matches[0]):
            inventory = self.cached_raw_inventory(ex, image_id=image)
            matches.extend(self.enrich_records(inventory.records))
            if not matches:
                if evicted := self.evicted_image_error(image):
                    return image, evicted
                if reference_kind != "name":
                    return image, None
                if not inventory.complete:
                    return image, _incomplete_image_inventory_error(image)
                return image, {
                    "error": f"gateway image id was not found: {image}",
                    "error_code": "image_id_not_found", "retryable": False, "image_id": image,
                }

        available = (r for r in matches if image_record_available_to_sandboxes(r)
                     and isinstance(r.get("tag"), str) and r["tag"])
        selected = min(available, key=lambda r: (r.get("location") != "control-plane", r["tag"]), default=None)
        if selected:
            tag = selected["tag"]
            digest = normalize_manifest_digest(str(selected.get("manifest_digest") or ""))
            if not digest and self.is_managed(tag):
                return image, _digest_protection_unavailable(image_id=image)
            return self.worker_reference(image_ref_with_manifest_digest(tag, digest)), None
        return image, {
            "error": (
                "image id exists, but it is not available to sandbox nodes; "
                "resubmit the gateway-managed build, then create the sandbox "
                "with that image id"
            ),
            "image_id": image,
            "matches": [_image_record_summary(record) for record in matches],
        }

    def worker_reference(self, image_ref: str) -> str:
        if not self.registry_url:
            return image_ref
        return managed_registry_worker_reference(
            image_ref, self.registry_url, self.registry_worker_url or "",
        )


def _digest_protection_unavailable(**identity: str) -> dict[str, Any]:
    return {
        "error": "managed registry digest protection is unavailable",
        "error_code": MANAGED_REGISTRY_DIGEST_PROTECTION_UNAVAILABLE_ERROR_CODE,
        "retryable": True,
        **identity,
    }


def image_reference_kind_from_headers(headers: Any) -> str:
    raw = header_value(headers, IMAGE_REFERENCE_KIND_HEADER).strip().lower()
    if not raw:
        return "auto"
    if raw not in {"auto", "name", "registry"}:
        raise ValueError(
            f"{IMAGE_REFERENCE_KIND_HEADER} must be 'auto', 'name', or 'registry'"
        )
    return raw


def _incomplete_image_inventory_error(image: str) -> dict[str, Any]:
    return {
        "error": (
            "image inventory is temporarily incomplete; image id could not be resolved"
        ),
        "error_code": "image_inventory_incomplete",
        "retryable": True,
        "image_id": image,
    }


def _looks_like_image_id_reference(image: str) -> bool:
    return (
        bool(image.strip())
        and "/" not in image
        and ":" not in image
        and "@" not in image
    )


def image_record_available_to_sandboxes(record: dict[str, Any]) -> bool:
    return bool(
        record.get("available_to_sandboxes")
        or record.get("pushed")
        or record.get("source") == "registry"
    )


def _image_record_summary(record: dict[str, Any]) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "id": record.get("id"),
        "tag": record.get("tag"),
        "source": record.get("source"),
        "pushed": bool(record.get("pushed")),
        "available_to_sandboxes": image_record_available_to_sandboxes(record),
    }
    if record.get("manifest_digest"):
        summary["manifest_digest"] = record.get("manifest_digest")
    node = record.get("node")
    if isinstance(node, dict):
        summary["node"] = {
            "node_id": node.get("node_id"),
            "job_id": node.get("job_id"),
        }
    if record.get("location"):
        summary["location"] = record.get("location")
    return summary
