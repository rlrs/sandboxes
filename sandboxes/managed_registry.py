from __future__ import annotations

from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import astuple, dataclass, field, replace
from datetime import datetime, timedelta, timezone
import fcntl
import hashlib
from itertools import batched
import json
import math
import os
from pathlib import Path
import re
import time
from threading import RLock
from typing import Any, Callable, Iterable, Iterator, Literal, Mapping
from urllib import error, request
from urllib.parse import quote, unquote, urlencode, urljoin, urlparse, urlunparse

from .models import parse_iso_datetime, utc_now
from .build_deadline import remaining_build_execution_seconds
from .routing import RoutingUnavailable, open_routing_store


MANIFEST_ACCEPT = ", ".join(
    (
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    )
)
_REGISTRY_FILE_LOCKS_GUARD = RLock()
_REGISTRY_FILE_LOCKS: dict[Path, RLock] = {}
_BLOB_POOL_GUARD = RLock()
_BLOB_POOL: Any = None
_BLOB_CONNECT_TIMEOUT_SECONDS = 2.0
_BLOB_READ_TIMEOUT_SECONDS = 8.0


def _blob_pool() -> Any:
    """Process-wide HTTP/1.1 keep-alive pool for immutable blob reads."""
    global _BLOB_POOL
    with _BLOB_POOL_GUARD:
        if _BLOB_POOL is None:
            import urllib3

            _BLOB_POOL = urllib3.PoolManager(
                num_pools=32,
                maxsize=32,
                block=False,
                retries=False,
            )
        return _BLOB_POOL


def _find_ssl_cert_error(exc: BaseException) -> BaseException | None:
    from ssl import SSLCertVerificationError

    seen: set[int] = set()
    pending: list[BaseException] = [exc]
    while pending and len(seen) < 16:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, SSLCertVerificationError):
            return current
        for attr in ("reason", "__cause__", "__context__"):
            nested = getattr(current, attr, None)
            if isinstance(nested, BaseException):
                pending.append(nested)
        for arg in getattr(current, "args", ()):
            if isinstance(arg, BaseException):
                pending.append(arg)
    return None
MAX_REGISTRY_LEASE_TTL_SECONDS = 24 * 60 * 60
MAX_REGISTRY_PAGINATION_PAGES = 10_000
MAX_REGISTRY_JSON_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_REGISTRY_ERROR_PREVIEW_BYTES = 64 * 1024
_MANIFEST_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_DIGEST_PROTECTION_TAG_RE = re.compile(r"^ucloud-digest-sha256-[0-9a-f]{64}$")
_REGISTRY_USAGE_ERROR = "registry usage database is invalid or unavailable"

type ManifestKey = tuple[str, str]  # repository, digest


@dataclass(frozen=True)
class RegistryTag:
    repository: str
    tag: str
    digest: str
    created_at: str = ""
    last_used_at: str = ""

    @property
    def key(self) -> ManifestKey:
        return self.repository, self.digest

    def to_dict(self) -> dict[str, Any]:
        return vars(self).copy()


@dataclass(frozen=True)
class RegistryLayerDescriptor:
    digest: str
    size: int


@dataclass(frozen=True)
class RegistryManifestLayers:
    repository: str
    manifest_digest: str
    layers: tuple[RegistryLayerDescriptor, ...]

    @property
    def total_size(self) -> int:
        return sum(layer.size for layer in self.layers)


@dataclass(frozen=True)
class RegistryImageUsage:
    image_ref: str
    repository: str
    tag: str
    last_used_at: str


@dataclass(frozen=True)
class RegistryImageLease:
    repository: str
    tag: str
    owner: str
    acquired_at: str
    renewed_at: str
    expires_at: str
    digest: str

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.repository, self.tag, self.owner)

    def is_active(self, now: datetime) -> bool:
        if not self.expires_at:
            return True
        expires_at = parse_iso_datetime(self.expires_at)
        return expires_at is not None and expires_at > _as_utc(now)


@dataclass(frozen=True)
class RegistryUsageSnapshot:
    generation: int
    records: dict[tuple[str, str], RegistryImageUsage]
    leases: dict[tuple[str, str, str], RegistryImageLease] = field(default_factory=dict)

    def active_lease_digests(
        self,
        *,
        now: datetime | None = None,
    ) -> set[tuple[str, str]]:
        reference = _as_utc(now or datetime.now(timezone.utc))
        return {
            (lease.repository, lease.digest)
            for lease in self.leases.values()
            if lease.is_active(reference)
        }


class RegistryUsageGenerationChanged(RuntimeError):
    pass


class RegistryUsageStateError(ValueError):
    pass


class RegistryImageLeaseNotFound(KeyError):
    pass


class RegistryMaintenanceBusy(RuntimeError):
    pass


class RegistryRequestError(ValueError):
    def __init__(
        self,
        status_code: int,
        method: str,
        path: str,
        body: str,
    ) -> None:
        super().__init__(
            f"registry request failed ({status_code}) {method} {path}: {body}"
        )
        self.status_code = status_code
        self.method = method
        self.path = path
        self.body = body


class RegistryClient:
    def __init__(self, base_url: str, *, timeout_seconds: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds

    def _paginate(self, initial_path: str, field: str, label: str) -> list[str]:
        found: list[str] = []
        path = initial_path
        visited: set[str] = set()
        while path:
            if path in visited:
                raise ValueError(f"registry {label} returned a repeated pagination link")
            if len(visited) >= MAX_REGISTRY_PAGINATION_PAGES:
                raise ValueError(f"registry {label} exceeded the pagination page limit")
            visited.add(path)
            payload, headers = self._json_request(path)
            items = payload.get(field)
            if isinstance(items, list):
                found.extend(item for item in items if isinstance(item, str))
            path = _next_link_path(headers.get("Link"), current_path=path, base_url=self.base_url)
        return list(dict.fromkeys(found))

    def catalog(self) -> list[str]:
        return self._paginate("/v2/_catalog?" + urlencode({"n": 1000}), "repositories", "catalog")

    def tags(self, repository: str) -> list[str]:
        return self._paginate(f"/v2/{_quote_repository(repository)}/tags/list?n=1000", "tags", "tags")

    def tag_record(self, repository: str, tag: str) -> RegistryTag | None:
        digest = self.manifest_digest(repository, tag)
        return RegistryTag(repository, tag, digest, self.created_at(repository, tag)) if digest else None

    def tag_exists(self, repository: str, tag: str) -> bool:
        try:
            return bool(self.manifest_digest(repository, tag))
        except RegistryRequestError as exc:
            if exc.status_code == 404:
                return False
            raise

    def manifest_digest(self, repository: str, tag: str) -> str:
        path = f"/v2/{_quote_repository(repository)}/manifests/{quote(tag, safe='')}"
        headers = self._headers(path, method="HEAD", headers={"Accept": MANIFEST_ACCEPT})
        if not headers.get("Docker-Content-Digest"):
            _, headers = self._json_request(path, headers={"Accept": MANIFEST_ACCEPT})
        return headers.get("Docker-Content-Digest", "")

    def manifest_document(self, repository: str, reference: str, *, timeout_seconds: float | None = None):
        return self._json_request(_manifest_path(repository, reference), headers={"Accept": MANIFEST_ACCEPT},
                                  timeout_seconds=timeout_seconds)

    def open_blob(self, repository: str, digest: str):
        """Open an immutable blob stream; the caller owns close and byte bounds."""
        return self._request(_blob_path(repository, digest))

    def _budget(self, seconds):
        timeout = self.timeout_seconds
        if seconds is not None:
            if not math.isfinite(seconds) or seconds <= 0:
                raise ValueError("registry request timeout must be positive and finite")
            timeout = min(timeout, seconds)
        return remaining_build_execution_seconds(timeout), time.monotonic() + seconds if seconds is not None else None

    def blob_bytes(self, repository: str, digest: str, *, max_bytes: int = 16 * 1024 * 1024,
                   timeout_seconds: float | None = None) -> bytes:
        """Only fully read immutable blob responses can return to the keep-alive pool."""
        import urllib3

        path = _blob_path(repository, digest)
        if max_bytes <= 0:
            raise ValueError("registry blob byte limit must be positive")
        timeout, deadline = self._budget(timeout_seconds)
        connect_timeout = min(timeout, _BLOB_CONNECT_TIMEOUT_SECONDS)
        read_timeout = min(timeout, _BLOB_READ_TIMEOUT_SECONDS)
        try:
            response = _blob_pool().request(
                "GET",
                self.base_url + path,
                preload_content=False,
                timeout=urllib3.Timeout(connect=connect_timeout, read=read_timeout),
            )
            complete = False
            try:
                status = int(response.status)
                limit = MAX_REGISTRY_ERROR_PREVIEW_BYTES + 1 if status >= 400 else max_bytes + 1
                payload, complete = _read_response_bytes_eof(response, limit, deadline=deadline)
            finally:
                if complete:
                    response.release_conn()
                else:
                    response.close()
        except urllib3.exceptions.TimeoutError as exc:
            raise TimeoutError(f"registry request timed out: {exc}") from exc
        except urllib3.exceptions.HTTPError as exc:
            cert_error = _find_ssl_cert_error(exc)
            if cert_error is not None:
                raise cert_error from exc
            raise OSError(f"registry transport error: {exc}") from exc
        if status >= 400:
            raise RegistryRequestError(status, "GET", path, _error_preview(payload))
        if len(payload) > max_bytes:
            raise ValueError("registry blob exceeds the configured byte limit")
        return payload

    def manifest_layers(self, repository: str, reference: str) -> RegistryManifestLayers:
        """Accept a single manifest or one index selecting Linux/amd64."""
        manifest, headers = self.manifest_document(repository, reference)
        if not isinstance(manifest.get("layers"), list):
            index = manifest.get("manifests")
            if not isinstance(index, list) or not index:
                raise ValueError("registry response is neither an image manifest nor index")
            selected = _select_linux_amd64_manifest(index)
            reference = normalize_manifest_digest(str(selected.get("digest") or ""))
            if not reference:
                raise ValueError("registry manifest index entry is missing its digest")
            manifest, headers = self.manifest_document(repository, reference)
            if not isinstance(manifest.get("layers"), list):
                raise ValueError("registry manifest index nesting is too deep")
        layers = []
        for raw in manifest["layers"]:
            if not isinstance(raw, dict):
                raise ValueError("registry manifest contains an invalid layer")
            digest, size = normalize_manifest_digest(str(raw.get("digest") or "")), raw.get("size")
            if type(size) is not int:
                raise ValueError("registry manifest layer size must be an integer")
            if not digest or size < 0:
                raise ValueError("registry manifest contains an invalid layer")
            layers.append(RegistryLayerDescriptor(digest, size))
        identity = _response_digest(headers) or normalize_manifest_digest(reference)
        if not identity:
            raise ValueError("registry manifest response is missing its digest")
        return RegistryManifestLayers(repository, identity, tuple(layers))

    def ensure_digest_protection_tag(self, repository: str, digest: str) -> str:
        """Copy the exact manifest bytes to the immutable tag and verify the resulting identity."""
        digest = _validate_lease_digest(digest)
        tag = digest_protection_tag(digest)
        try:
            existing = normalize_manifest_digest(self.manifest_digest(repository, tag))
        except RegistryRequestError as exc:
            if exc.status_code != 404:
                raise
            existing = ""
        if existing:
            if existing != digest:
                raise ValueError("registry digest protection tag points to a different manifest")
            return tag
        manifest, headers = self._document(_manifest_path(repository, digest), headers={"Accept": MANIFEST_ACCEPT})
        media_type = str(headers.get("Content-Type") or "").strip()
        if not manifest or not media_type:
            raise ValueError("registry returned an empty or untyped manifest")
        self.put_manifest(repository, tag, manifest, media_type=media_type)
        if normalize_manifest_digest(self.manifest_digest(repository, tag)) != digest:
            raise ValueError("registry did not persist the digest protection tag")
        return tag

    def created_at(self, repository: str, tag: str) -> str:
        try:
            manifest, _headers = self._json_request(
                f"/v2/{_quote_repository(repository)}/manifests/{quote(tag, safe='')}",
                headers={"Accept": MANIFEST_ACCEPT},
            )
            config = manifest.get("config")
            digest = config.get("digest") if isinstance(config, dict) else ""
            if not isinstance(digest, str) or not digest:
                return ""
            blob, _blob_headers = self._json_request(
                f"/v2/{_quote_repository(repository)}/blobs/{quote(digest, safe=':')}"
            )
            created = blob.get("created")
            return created if isinstance(created, str) else ""
        except (OSError, ValueError):
            return ""

    def delete_manifest(self, repository: str, digest: str) -> None:
        self._headers(_manifest_path(repository, digest), method="DELETE")

    def blob_exists(self, repository: str, digest: str) -> bool:
        try:
            self._headers(_blob_path(repository, digest), method="HEAD")
            return True
        except RegistryRequestError as exc:
            if exc.status_code == 404:
                return False
            raise

    def start_blob_upload(self, repository: str) -> str:
        return self._upload_location(f"/v2/{_quote_repository(repository)}/blobs/uploads/", method="POST", data=b"")

    def upload_blob_chunk(self, location: str, chunk: bytes) -> str:
        if not chunk:
            raise ValueError("registry upload chunk cannot be empty")
        return self._upload_location(self._validate_upload_location(location), method="PATCH",
                                     headers={"Content-Type": "application/octet-stream"}, data=chunk)

    def abort_blob_upload(self, location: str) -> None:
        self._headers(self._validate_upload_location(location), method="DELETE")

    def finish_blob_upload(self, location: str, digest: str) -> str:
        digest = _validate_lease_digest(digest)
        path = self._validate_upload_location(location)
        path += ("&" if "?" in path else "?") + urlencode({"digest": digest})
        headers = self._headers(path, method="PUT", headers={"Content-Type": "application/octet-stream"}, data=b"")
        stored = _response_digest(headers)
        if stored and stored != digest:
            raise ValueError("registry stored blob under an unexpected digest")
        return digest

    def put_manifest(self, repository: str, reference: str, payload: bytes, *,
                     media_type: str = "application/vnd.oci.image.manifest.v1+json") -> str:
        if not payload:
            raise ValueError("registry manifest cannot be empty")
        headers = self._headers(_manifest_path(repository, reference), method="PUT",
                                headers={"Content-Type": media_type}, data=payload)
        return _response_digest(headers) or f"sha256:{hashlib.sha256(payload).hexdigest()}"

    def _upload_location(self, path, **options) -> str:
        location = self._headers(path, **options).get("Location")
        if not location:
            raise ValueError("registry upload response is missing Location")
        return self._validate_upload_location(location)

    def _validate_upload_location(self, location: str) -> str:
        parsed = urlparse(location)
        if parsed.fragment:
            raise ValueError("registry upload Location must not contain a fragment")
        if parsed.scheme or parsed.netloc:
            base = urlparse(self.base_url)
            if not _same_url_origin(parsed, base):
                raise ValueError("registry upload redirected to another origin")
        path_component = parsed.path
        if parsed.params:
            path_component += f";{parsed.params}"
        path = urlunparse(("", "", parsed.path, parsed.params, parsed.query, ""))
        if not _is_safe_registry_v2_path(path_component):
            raise ValueError("registry upload Location is outside /v2/")
        return path

    def _headers(self, path, **options):
        with closing(self._request(path, **options)) as response:
            return response.headers

    def _document(self, path, **options):
        import urllib3

        with closing(self._request(path, **options)) as response:
            body = _read_response_bytes(response, MAX_REGISTRY_JSON_RESPONSE_BYTES + 1, deadline=None)
            if len(body) > MAX_REGISTRY_JSON_RESPONSE_BYTES:
                raise ValueError(f"registry response is too large for {path}")
            return body, urllib3.HTTPHeaderDict(response.headers.items())

    def _json_request(self, path: str, **options) -> tuple[dict[str, Any], Any]:
        body, response_headers = self._document(path, **options)
        payload = json.loads(body.decode("utf-8")) if body else {}
        if not isinstance(payload, dict):
            raise ValueError(f"registry returned non-object JSON for {path}")
        return payload, response_headers

    def _request(
        self,
        path: str,
        *,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        data: Any = None,
        timeout_seconds: float | None = None,
    ) -> Any:
        req = request.Request(self.base_url + path, data=data, method=method, headers=headers or {})
        timeout, deadline = self._budget(timeout_seconds)
        try:
            return request.urlopen(req, timeout=timeout)
        except error.HTTPError as exc:
            with closing(exc):
                raw = _read_response_bytes(exc, MAX_REGISTRY_ERROR_PREVIEW_BYTES + 1, deadline=deadline)
            raise RegistryRequestError(exc.code, method, path, _error_preview(raw)) from exc


def _error_preview(raw: bytes) -> str:
    if len(raw) > MAX_REGISTRY_ERROR_PREVIEW_BYTES:
        raw = raw[:MAX_REGISTRY_ERROR_PREVIEW_BYTES] + b"...<truncated>"
    return raw.decode("utf-8", errors="replace")


def _response_digest(headers) -> str:
    return normalize_manifest_digest(str(headers.get("Docker-Content-Digest") or ""))


def _blob_path(repository: str, digest: str) -> str:
    return f"/v2/{_quote_repository(repository)}/blobs/{_validate_lease_digest(digest)}"


def _manifest_path(repository: str, reference: str) -> str:
    return f"/v2/{_quote_repository(repository)}/manifests/{quote(reference, safe=':')}"


def _read_response_bytes_eof(response, limit: int, *, deadline: float | None) -> tuple[bytes, bool]:
    """Read up to ``limit`` bytes, returning ``(data, reached_eof)``."""
    chunks: list[bytes] = []
    size = 0
    complete = False
    while size < limit:
        remaining_build_execution_seconds()
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("registry response read deadline exceeded")
        chunk = getattr(response, "read1", response.read)(min(64 * 1024, limit - size))
        remaining_build_execution_seconds()
        if not chunk:
            complete = True
            break
        chunks.append(chunk)
        size += len(chunk)
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("registry response read deadline exceeded")
    return b"".join(chunks), complete


def _read_response_bytes(response, limit: int, *, deadline: float | None) -> bytes:
    if deadline is None and remaining_build_execution_seconds() is None:
        return response.read(limit)
    return _read_response_bytes_eof(response, limit, deadline=deadline)[0]


class RegistryUsageStore:
    _USAGE_UPSERT = (
        "INSERT INTO registry_images (image_ref, repository, tag, last_used_at) "
        "VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (repository, tag) DO UPDATE "
        "SET image_ref = EXCLUDED.image_ref, last_used_at = EXCLUDED.last_used_at"
    )
    _LEASE_UPSERT = (
        "INSERT INTO registry_leases "
        "(repository, tag, owner, acquired_at, renewed_at, expires_at, digest) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (repository, tag, owner) DO UPDATE "
        "SET acquired_at = EXCLUDED.acquired_at, renewed_at = EXCLUDED.renewed_at, "
        "expires_at = EXCLUDED.expires_at, digest = EXCLUDED.digest"
    )

    def __init__(self, source: Path | Any) -> None:
        try:
            self._routing = (
                open_routing_store(Path(source))
                if isinstance(source, (str, Path))
                else source
            )
        except RoutingUnavailable as exc:
            raise RegistryUsageStateError(_REGISTRY_USAGE_ERROR) from exc
        self.path = Path(self._routing.path)

    @contextmanager
    def _read(self) -> Iterator[Any]:
        try:
            with self._routing.read_connection() as conn:
                yield conn
        except RoutingUnavailable as exc:
            raise RegistryUsageStateError(_REGISTRY_USAGE_ERROR) from exc

    @contextmanager
    def _transaction(self) -> Iterator[Any]:
        try:
            with self._routing.advisory_transaction("registry-usage") as conn:
                yield conn
        except RoutingUnavailable as exc:
            raise RegistryUsageStateError(_REGISTRY_USAGE_ERROR) from exc

    def check_readable(self) -> None:
        """Check availability without taking the maintenance writer lock."""
        with self._read() as conn:
            self._generation_unlocked(conn)

    def load(self) -> dict[tuple[str, str], RegistryImageUsage]:
        return self.snapshot().records

    def get_lease(
        self,
        repository: str,
        tag: str,
        owner: str,
        *,
        now: datetime | None = None,
    ) -> RegistryImageLease | None:
        """Read one active identity without scanning or pruning other leases."""
        key = _validate_lease_identity(repository, tag, owner)
        timestamp = _as_utc(now or datetime.now(timezone.utc))
        with self._read() as conn:
            row = conn.execute(
                "SELECT repository, tag, owner, acquired_at, renewed_at, "
                "expires_at, digest FROM registry_leases "
                "WHERE repository = %s AND tag = %s AND owner = %s",
                key,
            ).fetchone()
        lease = self._lease_from_row(row) if row is not None else None
        return lease if lease is not None and lease.is_active(timestamp) else None

    def snapshot(self, *, now: datetime | None = None) -> RegistryUsageSnapshot:
        with self._transaction() as conn:
            return self._prune_expired_unlocked(
                conn,
                now=_as_utc(now or datetime.now(timezone.utc)),
            )

    def save(
        self,
        records: dict[tuple[str, str], RegistryImageUsage],
        *,
        expected_generation: int | None = None,
    ) -> int:
        with self._transaction() as conn:
            snapshot = self._prune_expired_unlocked(
                conn,
                now=datetime.now(timezone.utc),
            )
            if (
                expected_generation is not None
                and snapshot.generation != expected_generation
            ):
                raise RegistryUsageGenerationChanged(
                    "registry usage changed while maintenance was planned"
                )
            conn.execute("DELETE FROM registry_images")
            if records:
                with conn.cursor() as cur:
                    cur.executemany(self._USAGE_UPSERT, list(map(astuple, records.values())))
            return self._advance_generation_unlocked(conn)

    def touch_image(
        self,
        image_ref: str,
        *,
        when: datetime | None = None,
    ) -> RegistryImageUsage | None:
        return next(iter(self.touch_images((image_ref,), when=when)), None)

    def touch_images(
        self,
        image_refs: Iterable[str],
        *,
        when: datetime | None = None,
    ) -> tuple[RegistryImageUsage, ...]:
        timestamp = _as_utc(when or datetime.now(timezone.utc))
        records = [
            RegistryImageUsage(image_ref, parsed[0], parsed[1], timestamp.isoformat())
            for image_ref in image_refs
            if (parsed := registry_repository_tag_from_image_ref(image_ref)) is not None
        ]
        if not records:
            return ()
        with self._transaction() as conn:
            with conn.cursor() as cur:
                cur.executemany(self._USAGE_UPSERT, list(map(astuple, records)))
            self._advance_generation_unlocked(conn)
        return tuple(records)

    def acquire_lease(
        self,
        repository: str,
        tag: str,
        owner: str,
        *,
        ttl_seconds: float,
        digest: str,
        now: datetime | None = None,
    ) -> RegistryImageLease:
        return self._put_lease(repository, tag, owner, ttl_seconds, digest, now)

    def acquire_reference(
        self,
        repository: str,
        tag: str,
        owner: str,
        *,
        digest: str,
        now: datetime | None = None,
    ) -> RegistryImageLease:
        return self._put_lease(repository, tag, owner, None, digest, now, preserve_permanent=True)

    def renew_lease(
        self,
        repository: str,
        tag: str,
        owner: str,
        *,
        ttl_seconds: float,
        digest: str,
        now: datetime | None = None,
    ) -> RegistryImageLease:
        return self._put_lease(repository, tag, owner, ttl_seconds, digest, now, require_existing=True)

    def _put_lease(
        self,
        repository: str,
        tag: str,
        owner: str,
        ttl_seconds: float | None,
        digest: str,
        now: datetime | None,
        require_existing: bool = False,
        preserve_permanent: bool = False,
    ) -> RegistryImageLease:
        repository, tag, owner = _validate_lease_identity(repository, tag, owner)
        digest = _validate_lease_digest(digest)
        timestamp = _as_utc(now or datetime.now(timezone.utc))
        expires_at = (
            ""
            if ttl_seconds is None
            else (
                timestamp + timedelta(seconds=_validate_lease_ttl(ttl_seconds))
            ).isoformat()
        )
        key = (repository, tag, owner)
        lease = None
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT repository, tag, owner, acquired_at, renewed_at, "
                "expires_at, digest FROM registry_leases "
                "WHERE repository = %s AND tag = %s AND owner = %s",
                key,
            ).fetchone()
            previous = self._lease_from_row(row) if row is not None else None
            if previous is not None and not previous.is_active(timestamp):
                conn.execute(
                    "DELETE FROM registry_leases "
                    "WHERE repository = %s AND tag = %s AND owner = %s",
                    key,
                )
                if not preserve_permanent:
                    self._advance_generation_unlocked(conn)
                previous = None
            if previous is not None and previous.digest != digest:
                raise ValueError("registry lease/reference digest is immutable")
            if preserve_permanent and previous is not None and not previous.expires_at:
                # Permanent references are identity fences, not heartbeats: O(1), write-free.
                return previous
            if previous is not None or not require_existing:
                lease = RegistryImageLease(
                    repository,
                    tag,
                    owner,
                    previous.acquired_at if previous else timestamp.isoformat(),
                    timestamp.isoformat(),
                    expires_at,
                    digest,
                )
                conn.execute(self._LEASE_UPSERT, astuple(lease))
                self._advance_generation_unlocked(conn)
        if lease is None:
            raise RegistryImageLeaseNotFound(key)
        return lease

    def release_lease(
        self,
        repository: str,
        tag: str,
        owner: str,
        *,
        now: datetime | None = None,
    ) -> bool:
        key = _validate_lease_identity(repository, tag, owner)
        timestamp = _as_utc(now or datetime.now(timezone.utc))
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT repository, tag, owner, acquired_at, renewed_at, "
                "expires_at, digest FROM registry_leases "
                "WHERE repository = %s AND tag = %s AND owner = %s",
                key,
            ).fetchone()
            if row is None:
                return False
            lease = self._lease_from_row(row)
            conn.execute(
                "DELETE FROM registry_leases "
                "WHERE repository = %s AND tag = %s AND owner = %s",
                key,
            )
            self._advance_generation_unlocked(conn)
            return lease.is_active(timestamp)

    def release_owner(self, owner: str) -> int:
        """Release exact persisted owner rows without re-resolving mutable tags."""
        if not isinstance(owner, str) or not owner or len(owner) > 256 or owner != owner.strip():
            raise ValueError("invalid registry reference owner")
        with self._transaction() as conn:
            result = conn.execute("DELETE FROM registry_leases WHERE owner = %s", (owner,))
            if result.rowcount:
                self._advance_generation_unlocked(conn)
            return result.rowcount

    @contextmanager
    def lease_fence(
        self,
        *,
        expected_generation: int | None = None,
        now: datetime | None = None,
    ) -> Iterator[RegistryUsageSnapshot]:
        with self._transaction() as conn:
            snapshot = self._prune_expired_unlocked(
                conn,
                now=_as_utc(now or datetime.now(timezone.utc)),
            )
            if (
                expected_generation is not None
                and snapshot.generation != expected_generation
            ):
                raise RegistryUsageGenerationChanged(
                    "registry usage or active leases changed while pruning was planned"
                )
            yield snapshot

    @staticmethod
    def _generation_unlocked(conn: Any) -> int:
        row = conn.execute("SELECT generation FROM registry_meta WHERE singleton").fetchone()
        if row is None or type(row[0]) is not int or row[0] < 0:
            raise ValueError("registry usage generation must be a nonnegative integer")
        return int(row[0])

    @classmethod
    def _advance_generation_unlocked(cls, conn: Any) -> int:
        row = conn.execute(
            "UPDATE registry_meta SET generation = generation + 1 "
            "WHERE singleton RETURNING generation"
        ).fetchone()
        if row is None or type(row[0]) is not int or row[0] < 0:
            raise ValueError("registry usage generation must be a nonnegative integer")
        return int(row[0])

    def _snapshot_unlocked(self, conn: Any) -> RegistryUsageSnapshot:
        records = {}
        for row in conn.execute(
            "SELECT image_ref, repository, tag, last_used_at FROM registry_images"
        ).fetchall():
            values = tuple(row)
            if (
                any(type(value) is not str or not value for value in values)
                or parse_iso_datetime(values[3]) is None
            ):
                raise ValueError("registry usage database contains an invalid image")
            record = RegistryImageUsage(*values)
            records[(record.repository, record.tag)] = record
        leases = {}
        for row in conn.execute(
            "SELECT repository, tag, owner, acquired_at, renewed_at, "
            "expires_at, digest FROM registry_leases"
        ).fetchall():
            lease = self._lease_from_row(row)
            leases[lease.key] = lease
        return RegistryUsageSnapshot(self._generation_unlocked(conn), records, leases)

    @staticmethod
    def _lease_from_row(row: object) -> RegistryImageLease:
        if not isinstance(row, (tuple, dict)):
            raise ValueError("registry usage database contains an invalid lease")
        values = tuple(row.values()) if isinstance(row, dict) else row
        if (
            len(values) != 7
            or any(type(value) is not str for value in values)
            or any(not value for value in values[:5])
            or parse_iso_datetime(values[3]) is None
            or parse_iso_datetime(values[4]) is None
            or (values[5] and parse_iso_datetime(values[5]) is None)
            or not values[6]
            or normalize_manifest_digest(values[6]) != values[6]
        ):
            raise ValueError("registry usage database contains an invalid lease")
        return RegistryImageLease(*values)

    def _prune_expired_unlocked(
        self,
        conn: Any,
        *,
        now: datetime,
    ) -> RegistryUsageSnapshot:
        snapshot = self._snapshot_unlocked(conn)
        expired = [
            key for key, lease in snapshot.leases.items() if not lease.is_active(now)
        ]
        if not expired:
            return snapshot
        with conn.cursor() as cur:
            cur.executemany(
                "DELETE FROM registry_leases "
                "WHERE repository = %s AND tag = %s AND owner = %s",
                expired,
            )
        active = dict(snapshot.leases)
        for key in expired:
            active.pop(key)
        return RegistryUsageSnapshot(
            self._advance_generation_unlocked(conn),
            snapshot.records,
            active,
        )


# Each batch holds the usage writer lock through the remote deletes. At 64
# deletes the lock used to stall gateway startup and lease renewal for a minute.
REFERENCE_PRUNE_BATCH = 8


def group_tags(records: Iterable[RegistryTag]) -> dict[ManifestKey, list[RegistryTag]]:
    groups: dict[ManifestKey, list[RegistryTag]] = {}
    for record in records:
        groups.setdefault(record.key, []).append(record)
    return groups


def delete_manifests(
    client: RegistryClient,
    usage_store: RegistryUsageStore | None,
    keys: Iterable[ManifestKey],
    *,
    revalidate: Callable[[ManifestKey, RegistryUsageSnapshot], bool] | None = None,
    expected_generation: int | None = None,
    now: datetime | None = None,
    batch_size: int = REFERENCE_PRUNE_BATCH,
    execute: bool = True,
    exempt_owners: tuple[str, ...] = (),
    blocked: dict[ManifestKey, str] | None = None,
    errors: dict[str, str] | None = None,
    missing: Literal["raise", "skip", "released"] = "skip",
) -> list[ManifestKey]:
    """Check current leases and policy preconditions under the same lock as DELETE.

    Age retention requires the planned usage generation. Reference retention
    rechecks individual digests so unrelated writes cannot starve a long sweep.
    Only OCI release can satisfy an owner without the source manifest.
    """
    deleted = []
    for batch in batched(keys, max(1, batch_size)):
        if usage_store is None:
            fence = nullcontext(RegistryUsageSnapshot(0, {}))
        elif execute:
            fence = usage_store.lease_fence(expected_generation=expected_generation, now=now)
        else:
            fence = nullcontext(usage_store.snapshot(now=now))
        with fence as snapshot:
            # Both snapshot and lease_fence remove expired leases.
            holders: dict[ManifestKey, str] = {}
            for lease in snapshot.leases.values():
                if not lease.owner.startswith(exempt_owners):
                    holders.setdefault((lease.repository, lease.digest), lease.owner)
            for key in batch:
                if key in holders:
                    if blocked is not None:
                        blocked[key] = holders[key]
                    continue
                if revalidate is not None and not revalidate(key, snapshot):
                    continue
                try:
                    if execute:
                        client.delete_manifest(*key)
                except (OSError, RegistryRequestError) as exc:
                    if isinstance(exc, RegistryRequestError) and exc.status_code == 404:
                        if missing == "raise":
                            raise
                        if missing == "skip":
                            continue
                    elif errors is None:
                        raise
                    else:
                        errors["@".join(key)] = f"{type(exc).__name__}: {exc}"[:300]
                        continue
                deleted.append(key)
    return deleted


def execute_registry_prune(
    client: RegistryClient,
    records: list[RegistryTag],
    *,
    usage_store: RegistryUsageStore | None = None,
    expected_usage_generation: int | None = None,
    revalidate: Callable[[RegistryTag], bool] | None = None,
    all_records: list[RegistryTag],
    now: datetime | None = None,
) -> list[RegistryTag]:
    candidates = group_tags(records)
    inventory = group_tags(all_records)

    def complete(key: ManifestKey, _snapshot: RegistryUsageSnapshot) -> bool:
        # A DELETE removes every alias, even a retained tag or one absent
        # from a stale plan. Fail closed unless the full sets match.
        aliases = inventory.get(key, ())
        return {r.tag for r in candidates[key]} == {r.tag for r in aliases} and (
            revalidate is None or all(revalidate(record) for record in aliases)
        )

    deleted = delete_manifests(
        client, usage_store, candidates, revalidate=complete, now=now,
        expected_generation=expected_usage_generation, batch_size=1, missing="raise",
    )
    return [record for key in deleted for record in candidates[key]]


@contextmanager
def registry_maintenance_lock(
    path: Path,
    *,
    blocking: bool = True,
    timeout_seconds: float | None = None,
    poll_seconds: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> Iterator[None]:
    """Fence prune/GC processes that share a maintenance lock path.

    With ``timeout_seconds`` the caller waits a bounded time for a running
    prune or GC to finish instead of failing at once or waiting forever.
    """

    if timeout_seconds is None:
        try:
            with _registry_file_lock(path, blocking=blocking):
                yield
        except BlockingIOError as exc:
            raise RegistryMaintenanceBusy(
                f"registry maintenance is already active: {path}"
            ) from exc
        return
    deadline = clock() + max(0.0, timeout_seconds)
    with ExitStack() as stack:
        while True:
            try:
                stack.enter_context(_registry_file_lock(path, blocking=False))
                break
            except BlockingIOError as exc:
                if clock() >= deadline:
                    raise RegistryMaintenanceBusy(
                        "registry maintenance stayed active for "
                        f"{timeout_seconds:g}s: {path}"
                    ) from exc
                sleep(max(0.0, min(poll_seconds, deadline - clock())))
        yield


def list_registry_tags(
    client: RegistryClient,
    *,
    repository_prefix: str = "",
    exclude_repositories: Iterable[str] = (),
) -> list[RegistryTag]:
    """Age-retention inventory; reference-retained repositories are excluded."""

    excluded = set(exclude_repositories)
    records: list[RegistryTag] = []
    for repository in client.catalog():
        if repository_prefix and not repository.startswith(repository_prefix):
            continue
        if repository in excluded:
            continue
        try:
            tags = client.tags(repository)
        except RegistryRequestError as exc:
            if _registry_repository_name_unknown(exc):
                continue
            raise
        for tag in tags:
            record = client.tag_record(repository, tag)
            if record is not None:
                records.append(record)
    return records


def registry_summary(
    client: RegistryClient,
    *,
    max_repositories: int = 24,
    max_tags_per_repository: int = 50,
) -> dict[str, Any]:
    repositories = sorted(client.catalog())
    records, unavailable = [], []
    scanned = visible = internal = 0
    limit = max(0, max_tags_per_repository)
    for repo in repositories[:max(0, max_repositories)]:
        try:
            all_tags = sorted(client.tags(repo))
            available = True
        except RegistryRequestError as exc:
            if not _registry_repository_name_unknown(exc):
                raise
            all_tags, available = [], False
            unavailable.append(repo)
        tags = [tag for tag in all_tags if not is_digest_protection_tag(tag)]
        shown = tags[-limit:] if limit else []
        record = {
            "repository": repo, "namespace": repo.partition("/")[0] if "/" in repo else "",
            "available": available, "tag_count": len(tags), "visible_tag_count": len(shown),
            "tags_truncated": len(shown) < len(tags), "latest_tag": shown[-1] if shown else "", "tags": shown,
        }
        if available:
            record["internal_tag_count"] = len(all_tags) - len(tags)
        else:
            record["error"] = "repository listed in catalog but tags are unavailable"
        records.append(record)
        scanned += len(tags)
        visible += len(shown)
        internal += len(all_tags) - len(tags)
    return {
        "configured": True, "ok": True, "url": client.base_url,
        "repository_count": len(repositories), "scanned_repository_count": len(records),
        "scanned_tag_count": scanned, "visible_tag_count": visible, "internal_tag_count": internal,
        "unavailable_repository_count": len(unavailable), "unavailable_repositories": unavailable,
        "catalog_truncated": len(records) < len(repositories), "repositories": records,
    }


def select_prune_candidates(
    records: list[RegistryTag],
    *,
    keep_per_repository: int,
    max_age_days: float | None = None,
    use_last_used_at: bool = False,
    active_leases: Mapping[tuple[str, str, str], RegistryImageLease] | None = None,
    now: datetime | None = None,
) -> list[RegistryTag]:
    cutoff = _as_utc(now or utc_now()) - timedelta(days=max_age_days) if max_age_days is not None else None
    leased = {(lease.repository, lease.digest) for lease in _active_leases(active_leases, now=now)}
    by_repository: dict[str, list[RegistryTag]] = {}
    for record in records:
        by_repository.setdefault(record.repository, []).append(record)

    def usage_time(record):
        return parse_iso_datetime(record.last_used_at if use_last_used_at else record.created_at)

    def newest(record):
        stamp = usage_time(record) or parse_iso_datetime(record.created_at)
        return (stamp.isoformat() if stamp else "", record.tag)

    candidates = []
    for group in by_repository.values():
        # Count each digest once, in order of its newest alias. Unknown usage
        # can rank by creation time but never qualifies for age-based deletion.
        aliases = group_tags(sorted(group, key=newest, reverse=True))
        for rank, (key, tags) in enumerate(aliases.items()):
            if rank < keep_per_repository or key in leased:
                continue
            if cutoff is None or all((stamp := usage_time(tag)) and stamp < cutoff for tag in tags):
                candidates.extend(tags)
    return sorted(candidates, key=lambda item: (item.repository, item.tag))


def apply_registry_usage(
    records: list[RegistryTag],
    usage_records: dict[tuple[str, str], RegistryImageUsage] | None,
) -> list[RegistryTag]:
    if usage_records is None:
        return records
    result = []
    for record in records:
        usage = usage_records.get((record.repository, record.tag))
        result.append(replace(record, last_used_at=usage.last_used_at if usage else ""))
    return result


def _active_leases(
    leases: Mapping[tuple[str, str, str], RegistryImageLease] | None,
    *,
    now: datetime | None,
) -> list[RegistryImageLease]:
    if not leases:
        return []
    reference = _as_utc(now or datetime.now(timezone.utc))
    return [lease for lease in leases.values() if lease.is_active(reference)]


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _validate_lease_identity(
    repository: str,
    tag: str,
    owner: str,
) -> tuple[str, str, str]:
    values = (repository, tag, owner)
    if any(not isinstance(value, str) for value in values):
        raise ValueError("registry lease identity fields must be strings")
    cleaned = tuple(value.strip() for value in values)
    labels = ("repository", "tag", "owner")
    for label, value in zip(labels, cleaned):
        if not value:
            raise ValueError(f"registry lease {label} is required")
        if len(value) > 256:
            raise ValueError(f"registry lease {label} is too long")
        if "\n" in value or "\r" in value:
            raise ValueError(f"registry lease {label} cannot contain newlines")
    return cleaned


def _validate_lease_ttl(value: float) -> float:
    try:
        ttl = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("registry lease TTL must be a finite number") from exc
    if not math.isfinite(ttl) or ttl <= 0:
        raise ValueError("registry lease TTL must be a positive finite number")
    if ttl > MAX_REGISTRY_LEASE_TTL_SECONDS:
        raise ValueError(
            f"registry lease TTL cannot exceed {MAX_REGISTRY_LEASE_TTL_SECONDS} seconds"
        )
    return ttl


def _validate_lease_digest(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError("registry lease digest must be a string")
    raw = value.strip()
    if not raw:
        raise ValueError("registry lease digest is required")
    digest = normalize_manifest_digest(raw)
    if not digest:
        raise ValueError("registry lease digest must be a valid sha256 digest")
    return digest


def registry_repository_tag_from_image_ref(image_ref: str) -> tuple[str, str] | None:
    image = image_ref.strip()
    if not image or "://" in image:
        return None
    image = image.split("@", 1)[0]
    if not image:
        return None
    components = image.split("/")
    if len(components) > 1 and (
        "." in components[0] or ":" in components[0] or components[0] == "localhost"
    ):
        components = components[1:]
    if not components:
        return None
    last = components[-1]
    if ":" in last:
        name, tag = last.rsplit(":", 1)
        if not name or not tag:
            return None
        components[-1] = name
    else:
        tag = "latest"
    repository = "/".join(part for part in components if part)
    if not repository:
        return None
    return repository, tag


def _select_linux_amd64_manifest(
    manifests: list[object],
) -> dict[str, Any]:
    valid = [item for item in manifests if isinstance(item, dict)]
    for item in valid:
        platform = item.get("platform")
        if not isinstance(platform, dict):
            continue
        if (
            str(platform.get("os") or "").lower() == "linux"
            and str(platform.get("architecture") or "").lower() == "amd64"
        ):
            return item
    raise ValueError("registry manifest index has no Linux/amd64 image")


def manifest_digest_from_image_ref(image_ref: str) -> str:
    """Return a normalized digest from a pinned image reference, if present."""

    _separator, found, raw_digest = image_ref.strip().rpartition("@")
    if not found:
        return ""
    return normalize_manifest_digest(raw_digest)


def normalize_manifest_digest(digest: str) -> str:
    normalized = digest.strip().lower()
    return normalized if _MANIFEST_DIGEST_RE.fullmatch(normalized) else ""


def digest_protection_tag(digest: str) -> str:
    normalized = _validate_lease_digest(digest)
    algorithm, hexadecimal = normalized.split(":", 1)
    return f"ucloud-digest-{algorithm}-{hexadecimal}"


def is_digest_protection_tag(tag: str) -> bool:
    return bool(_DIGEST_PROTECTION_TAG_RE.fullmatch(tag.strip().lower()))


def image_ref_with_manifest_digest(image_ref: str, digest: str) -> str:
    """Pin ``image_ref`` while retaining its optional human-readable tag."""

    normalized_digest = normalize_manifest_digest(digest)
    image = image_ref.strip().split("@", 1)[0]
    if not image or not normalized_digest:
        return image_ref.strip()
    return f"{image}@{normalized_digest}"


def canonical_image_digest_ref(image_ref: str, digest: str = "") -> str:
    """Return the repository@digest identity used for cache comparisons."""

    normalized_digest = normalize_manifest_digest(
        digest or manifest_digest_from_image_ref(image_ref)
    )
    image = image_ref.strip().split("@", 1)[0]
    if not image or not normalized_digest:
        return ""
    prefix, separator, last = image.rpartition("/")
    if ":" in last:
        last = last.rsplit(":", 1)[0]
    if not last:
        return ""
    repository = f"{prefix}{separator}{last}" if prefix else last
    return f"{repository}@{normalized_digest}"


def registry_host_from_image_ref(image_ref: str) -> str:
    image = image_ref.strip()
    if not image or "://" in image:
        return ""
    if "/" not in image:
        return ""
    first = image.split("/", 1)[0]
    if "." in first or ":" in first or first == "localhost":
        return first
    return ""


def _registry_repository_name_unknown(exc: RegistryRequestError) -> bool:
    if exc.status_code != 404:
        return False
    try:
        payload = json.loads(exc.body)
    except json.JSONDecodeError:
        return False
    errors = payload.get("errors") if isinstance(payload, dict) else None
    if not isinstance(errors, list):
        return False
    return any(
        isinstance(item, dict) and item.get("code") == "NAME_UNKNOWN" for item in errors
    )


def _quote_repository(repository: str) -> str:
    return quote(repository.strip("/"), safe="/")


def _next_link_path(link: str | None, *, current_path: str, base_url: str) -> str:
    for part in (link or "").split(","):
        if 'rel="next"' not in part and "rel=next" not in part:
            continue
        _, opened, rest = part.partition("<")
        target, closed, _ = rest.partition(">")
        if not (opened and closed):
            continue
        base = urlparse(base_url)
        resolved = urlparse(urljoin(base_url + current_path, target))
        if resolved.fragment or not _same_url_origin(resolved, base):
            raise ValueError("registry pagination Link must stay on the registry origin without fragments")
        prefix = base.path.rstrip("/")
        if not resolved.path.startswith(prefix + "/"):
            raise ValueError("registry pagination Link is outside the registry base path")
        path = resolved.path[len(prefix):]
        if not _is_safe_registry_v2_path(path + (";" + resolved.params if resolved.params else "")):
            raise ValueError("registry pagination Link is outside /v2/")
        return urlunparse(("", "", path, resolved.params, resolved.query, ""))
    return ""


def _same_url_origin(left: Any, right: Any) -> bool:
    try:
        left_port = left.port
        right_port = right.port
    except ValueError:
        return False
    left_scheme = str(left.scheme or "").lower()
    right_scheme = str(right.scheme or "").lower()
    default_ports = {"http": 80, "https": 443}
    return (
        bool(left_scheme)
        and left_scheme == right_scheme
        and str(left.hostname or "").lower() == str(right.hostname or "").lower()
        and (
            left_port if left_port is not None else default_ports.get(left_scheme)
        )
        == (
            right_port if right_port is not None else default_ports.get(right_scheme)
        )
    )


def _is_safe_registry_v2_path(path: str) -> bool:
    decoded_path = path
    for _iteration in range(8):
        unquoted = unquote(decoded_path)
        if unquoted == decoded_path:
            break
        decoded_path = unquoted
    else:
        return False
    return (
        path.startswith("/v2/")
        and "\\" not in decoded_path
        and not any(part in {".", ".."} for part in decoded_path.split("/"))
    )


@contextmanager
def _registry_file_lock(
    path: Path,
    *,
    blocking: bool = True,
) -> Iterator[None]:
    resolved = Path(path).resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    with _REGISTRY_FILE_LOCKS_GUARD:
        local_lock = _REGISTRY_FILE_LOCKS.get(resolved)
        if local_lock is None:
            local_lock = RLock()
            _REGISTRY_FILE_LOCKS[resolved] = local_lock
    acquired = local_lock.acquire(blocking=blocking)
    if not acquired:
        raise BlockingIOError(f"lock is already held: {resolved}")
    try:
        lock_path = resolved.with_name(resolved.name + ".lock")
        with lock_path.open("a+", encoding="utf-8") as lock_file:
            _adopt_shared_state_owner(lock_file.fileno(), resolved.parent)
            flags = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
            fcntl.flock(lock_file.fileno(), flags)
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    finally:
        local_lock.release()


def _adopt_shared_state_owner(descriptor: int, owner_source: Path) -> None:
    """Keep root-created shared state accessible to the service account."""

    if os.geteuid() != 0:
        return
    try:
        ownership = owner_source.stat()
    except FileNotFoundError:
        ownership = owner_source.parent.stat()
    os.fchown(descriptor, ownership.st_uid, ownership.st_gid)
