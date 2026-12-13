"""Process-wide in-memory caches and singleflight coalescers for the gateway.

Replaces raw mutable class attributes (locks, futures, OrderedDicts) on
``ControlPlaneHandler`` with explicit per-server state owned by ``build_server``.
"""

from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import Future
from dataclasses import dataclass, field
from http import HTTPStatus
import logging
from threading import RLock
import time
from typing import Any, Callable, Generic, TypeVar
from urllib.parse import urlparse

from ..http_server import DEFAULT_MAX_JSON_BODY_BYTES
from . import node_rpc
from .node_rpc import DEFAULT_PROXY_TIMEOUT_SECONDS, ProxiedResponse

K = TypeVar("K")
V = TypeVar("V")

DEFAULT_BUILD_OWNER_CACHE_LIMIT = 4096
LOGGER = logging.getLogger(__name__)


class GatewayError(Exception):
    """Structured HTTP error raised by gateway routes and services."""

    def __init__(
        self,
        status: int,
        error: str | None = None,
        *,
        payload: dict[str, Any] | None = None,
        error_code: str | None = None,
        retryable: bool | None = None,
        retry_after: int | None = None,
        retryable_header: bool = True,
        headers: dict[str, str] | None = None,
    ) -> None:
        body: dict[str, Any] = dict(payload) if payload is not None else {}
        if error is not None:
            body.setdefault("error", error)
        if error_code is not None:
            body.setdefault("error_code", error_code)
        if retryable is not None:
            body.setdefault("retryable", retryable)
        hdrs: dict[str, str] = dict(headers) if headers else {}
        if retry_after is not None:
            hdrs.setdefault("Retry-After", str(retry_after))
            if retryable_header:
                hdrs.setdefault("X-UCloud-Sandbox-Retryable", "true")
        self.status = int(status)
        self.payload = body
        self.headers = hdrs or None
        super().__init__(str(body.get("error") or HTTPStatus(self.status).phrase))


class SingleflightCoalescer(Generic[K, V]):
    """Coalesce concurrent in-flight computations sharing a key.

    Waiters share the leader's result or exception; once the leader completes,
    the slot clears immediately so no stale snapshot or failure is retained.
    """

    def __init__(self, *, future_factory: Callable[[], Future[V]] = Future) -> None:
        self._lock = RLock()
        self._futures: dict[K, Future[V]] = {}
        self._future_factory = future_factory

    @property
    def in_flight_count(self) -> int:
        with self._lock:
            return len(self._futures)

    def has_in_flight(self, key: K) -> bool:
        with self._lock:
            return key in self._futures

    def run(self, key: K, compute: Callable[[], V]) -> V:
        leader = False
        with self._lock:
            future = self._futures.get(key)
            if future is None:
                future = self._future_factory()
                self._futures[key] = future
                leader = True
        if not leader:
            return future.result()
        try:
            value = compute()
        except BaseException as exc:
            future.set_exception(exc)
            raise
        else:
            future.set_result(value)
            return value
        finally:
            with self._lock:
                if self._futures.get(key) is future:
                    del self._futures[key]


class MetricsResponseCache:
    """Thread-safe TTL cache for rendered metrics responses."""

    def __init__(self, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._lock = RLock()
        self._clock = clock
        self._cached: bytes | None = None
        self._cached_at: float = 0.0

    def get_or_compute(
        self,
        *,
        ttl_seconds: float,
        cacheable: bool,
        compute: Callable[[], bytes | tuple[bytes, bytes]],
    ) -> bytes:
        with self._lock:
            now = self._clock()
            if (
                cacheable
                and self._cached is not None
                and now - self._cached_at <= ttl_seconds
            ):
                return self._cached
            result = compute()
            if isinstance(result, tuple):
                fresh, cached = result
            else:
                fresh = cached = result
            if cacheable:
                self._cached = cached
                self._cached_at = self._clock()
            return fresh


class BuildOwnerCache:
    """Bounded-LRU cache of builder ownership and recorded terminal build metrics."""

    def __init__(self, *, max_entries: int = DEFAULT_BUILD_OWNER_CACHE_LIMIT) -> None:
        self._lock = RLock()
        self._max_entries = max(1, max_entries)
        self.owners: OrderedDict[str, tuple[str, str, str]] = OrderedDict()
        self.metrics_seen: OrderedDict[tuple[str, str], None] = OrderedDict()

    def get_owner(self, build_key: str) -> tuple[str, str, str] | None:
        with self._lock:
            return self.owners.get(build_key)

    def record_owner(self, build_key: str, identity: tuple[str, str, str]) -> None:
        with self._lock:
            self.owners[build_key] = identity
            self.owners.move_to_end(build_key)
            while len(self.owners) > self._max_entries:
                self.owners.popitem(last=False)

    def has_recorded_metric(self, key: tuple[str, str]) -> bool:
        with self._lock:
            return key in self.metrics_seen

    def record_metric_once(
        self,
        key: tuple[str, str],
        write: Callable[[], None],
    ) -> bool:
        """Run ``write`` at most once per key; a failing write is not marked seen."""
        with self._lock:
            if key in self.metrics_seen:
                return False
            write()
            self.metrics_seen[key] = None
            while len(self.metrics_seen) > self._max_entries:
                self.metrics_seen.popitem(last=False)
            return True


@dataclass
class GatewayRuntimeState:
    """All process-wide mutable caches and coalescers for one gateway server."""

    builds: BuildOwnerCache = field(default_factory=BuildOwnerCache)
    metrics_cache: MetricsResponseCache = field(default_factory=MetricsResponseCache)
    fleet_list: SingleflightCoalescer[None, bytes] = field(
        default_factory=SingleflightCoalescer
    )
    fleet_status: SingleflightCoalescer[tuple[str, ...], bytes] = field(
        default_factory=SingleflightCoalescer
    )


@dataclass
class GatewayState:
    """Explicit per-server gateway dependencies, credentials, and runtime state."""

    routing_store: Any
    services: Any
    exec_routing: Any
    image_manager: Any
    build_context_store: Any
    metrics_store: Any
    runtime_state: GatewayRuntimeState
    telemetry: Any
    gateway_bearer_token: str
    sandbox_api_token: str
    heartbeat_bearer_token: str
    node_control_bearer_token: str
    wake_consolidation_policy: Any
    max_concurrent_sandbox_creates: int
    max_sandbox_resources: Any
    sandbox_create_limiter: Any
    upload_memory_limiter: Any
    sandbox_create_busy_sampler: Any
    create_image_pull_tasks: Any
    fleet_snapshot_reader: Any = None
    image_import_submitter: Any = None
    dispatch_environment_roots: bool = False
    image_recipes: Any = None
    image_recipe_contexts: Any = None
    toolkit_composer: Any = None
    gpu_jobs_service: Any = None
    placement_worker: bool = False
    placement_queue: Any = None
    placement_claims: Any = None
    admission_wait_seconds: float = 30.0
    allow_http_keep_alive: bool = False
    max_json_body_bytes: int = DEFAULT_MAX_JSON_BODY_BYTES

    def proxy_request(
        self,
        node_url: str,
        path: str,
        *,
        method: str,
        body: Any = None,
        timeout_seconds: float = DEFAULT_PROXY_TIMEOUT_SECONDS,
        forwarded_headers: Any = None,
        extra_headers: dict[str, str] | None = None,
        allow_body_keep_alive: bool = False,
        on_upload_consumed: Callable[[], None] | None = None,
    ) -> ProxiedResponse:
        prepared = node_rpc.build_request(
            node_url,
            path,
            method=method,
            body=body,
            forwarded_headers=forwarded_headers or {},
            extra_headers=extra_headers,
            node_token=self.node_control_bearer_token,
            telemetry=self.telemetry,
        )
        return node_rpc.proxy(
            prepared,
            node_url,
            path,
            method=method,
            body=body,
            timeout_seconds=timeout_seconds,
            telemetry=self.telemetry,
            on_upload_consumed=on_upload_consumed or (lambda: None),
            allow_body_keep_alive=allow_body_keep_alive,
        )

    def heartbeat_for_route(self, *, job_id: str, include_inventory: bool = True) -> Any:
        return self.services.fleet.heartbeat_for_route(
            job_id=job_id, include_inventory=include_inventory,
        )

    def dispatched_root(self, image: str) -> str | None:
        if not self.dispatch_environment_roots:
            return None
        from ..managed_registry import (
            manifest_digest_from_image_ref,
            registry_repository_tag_from_image_ref,
        )
        roots = getattr(self.services.registry_refs.dependency_resolver, "image_roots", None)
        coordinates = registry_repository_tag_from_image_ref(image)
        digest = manifest_digest_from_image_ref(image)
        return roots.dispatch_root(coordinates[0], digest) if roots is not None and coordinates and digest else None

    def resolve_request_image_reference(
        self,
        image: str,
        *,
        headers: Any = None,
    ) -> tuple[str, dict[str, Any] | None]:
        from .image_resolution import image_reference_kind_from_headers
        try:
            reference_kind = image_reference_kind_from_headers(headers or {})
        except ValueError as exc:
            return image, {
                "error": str(exc),
                "error_code": "invalid_image_reference_kind",
                "retryable": False,
            }
        return self.services.images.resolve(self, image, reference_kind=reference_kind)

    def image_import_failure(self, import_id: str) -> str:
        try:
            records = self.services.builds.records_for_key(self, import_id)
        except Exception:
            return ""
        if not records:
            return ""
        latest = sorted(
            records,
            key=lambda item: (str(item.get("created_at") or ""), str(item.get("build_id") or "")),
        )[-1]
        if str(latest.get("status") or "") != "failed":
            return ""
        return str(latest.get("error") or latest.get("log_tail") or "build failed")[-500:]

    def external_image_import(
        self, image: str, *, wait: bool,
    ) -> tuple[str, dict[str, Any] | None]:
        from ..image_import import import_image_id
        from ..managed_registry import manifest_digest_from_image_ref
        from ..registry_disk import registry_disk_pressure_payload

        submitter = self.image_import_submitter
        image = image.strip()
        if submitter is None or not image:
            return image, None
        images = self.services.images
        if images.is_managed(image):
            return image, None
        import_id = import_image_id(image)
        resolved, resolution_error = images.resolve(self, import_id, reference_kind="name")
        if resolution_error is None and manifest_digest_from_image_ref(resolved):
            return resolved, None
        pressure = images.disk_refusal()
        if pressure is not None:
            return image, (
                registry_disk_pressure_payload(pressure, action="image imports")
                | {"image": image, "import_id": import_id}
                if wait else None
            )
        failure = self.image_import_failure(import_id)
        submitter.ensure_submitted(import_id, image)
        if not wait:
            return image, None
        if failure:
            return image, {
                "error": f"importing {image} failed: {failure}",
                "error_code": "image_import_failed",
                "retryable": False,
                "image": image,
                "import_id": import_id,
            }
        return image, {
            "error": f"image {image} is being imported for immutable workers",
            "error_code": "image_import_pending",
            "retryable": True,
            "image": image,
            "import_id": import_id,
        }

    def prepared_image_reference(self, reference: str) -> str | None:
        repository, _, digest = reference.partition("@")
        roots = getattr(self.services.registry_refs.dependency_resolver, "image_roots", None)
        host = urlparse(self.services.images.registry_url or "").netloc
        row = roots.get(repository, digest) if roots is not None and host else None
        if row is None or row["state"] not in ("switched", "released"):
            return None
        return f"{host}/{repository}@{digest}"

    def release_recipe_images(self, references: dict[str, str]) -> dict[str, str]:
        from ..chunk_migrate import release_oci
        from ..environment_artifact import RafsEnvironmentComponent, load_image_environment
        from ..managed_registry import (
            RegistryClient,
            manifest_digest_from_image_ref,
            registry_repository_tag_from_image_ref,
        )
        refs = self.services.registry_refs
        resolver = refs.dependency_resolver
        roots = getattr(resolver, "image_roots", None)
        if roots is None or refs.usage_store is None or not self.services.images.registry_url:
            return {}
        outcome: dict[str, str] = {}
        keys: dict[tuple[str, str], str] = {}
        for image_id, reference in references.items():
            coordinates = registry_repository_tag_from_image_ref(reference)
            digest = manifest_digest_from_image_ref(reference)
            if coordinates is None or not digest:
                continue
            key = (coordinates[0], digest)
            try:
                row = roots.get(*key)
                if row is None:
                    root, environment = load_image_environment(resolver.registry, *key)
                    if type(resolver.registry.load(environment.environment.base)) is not RafsEnvironmentComponent:
                        outcome[image_id] = "kept"
                        continue
                    roots.record_converted(
                        *key, config_digest=environment.source_image, old_root=root,
                        new_root=root, wave="recipe", build_input=False,
                        detail="built into the chunk store from an image recipe",
                    )
                    row = roots.get(*key)
                for next_state in {"converted": ("switched", "released"), "switched": ("released",)}.get(row["state"], ()):
                    roots.transition(*key, next_state, detail="image recipe")
                keys[key] = image_id
            except Exception as exc:  # noqa: BLE001
                LOGGER.warning("image recipe %s: not released yet: %s", image_id, exc)
        if not keys:
            return outcome
        summary = release_oci(
            roots, RegistryClient(self.services.images.registry_url), refs.usage_store, "recipe",
            routing_store=self.routing_store, keys=set(keys), execute=True,
        )
        done = roots.oci_released()
        released = {key for key in keys if key in done}
        for key, image_id in keys.items():
            outcome[image_id] = "released" if key in released else "pending"
        if summary.get("errors"):
            LOGGER.warning("image recipe release errors: %s", summary["errors"])
        return outcome

    def recipe_ensurer(self) -> Any:
        from ..images import ImageRecord
        from .image_recipes import RecipeEnsurer, Submission, restore_context
        from .image_resolution import image_record_available_to_sandboxes

        def resolve(image_id: str) -> str | None:
            reference, error = self.services.images.resolve(self, image_id, reference_kind="name")
            return None if error is not None or reference == image_id else reference

        def build_status(build_id: str) -> tuple[str | None, dict[str, Any] | None]:
            try:
                records = self.services.builds.records_for_key(self, build_id)
            except Exception:  # noqa: BLE001
                return "unknown", None
            if not records:
                return None, None
            build = records[0]
            status = str(build.get("status") or "")
            return (status if status in {"succeeded", "failed"} else "running"), build

        def adopt(build: dict[str, Any]) -> None:
            image = build.get("image")
            if isinstance(image, dict) and image_record_available_to_sandboxes(image):
                image = self.services.images.record_with_digest(image)
                try:
                    self.image_manager.store.upsert(ImageRecord.from_dict(image))
                except ValueError:
                    return
                self.services.images.invalidate_inventory()

        def submit(payload: dict[str, Any]) -> Any:
            restore_context(
                self.image_recipe_contexts, self.build_context_store,
                payload["context_archive_digest"], payload["context_archive_size"],
            )
            result = self.services.builds.dispatch_build(self, payload)
            body = result.response.json() if result.response is not None else (result.payload or {})
            if 200 <= int(result.status) < 300 and isinstance(body.get("build"), dict):
                build = body["build"]
                if build.get("status") == "failed":
                    return Submission("failed", error=str(build.get("error") or "build failed")[:2000])
                return Submission("building", build_id=str(build.get("build_id") or payload["id"]))
            error = str(body.get("error") or f"build dispatch answered {int(result.status)}")[:2000]
            if int(result.status) >= 500 or body.get("retryable"):
                return Submission("queued", error=error)
            return Submission("failed", error=error)

        def protect(image_id: str) -> None:
            reference = resolve(image_id)
            if reference is not None:
                self.services.registry_refs.ensure_image_reference(reference, f"image-recipe-pinned:{image_id}")

        return RecipeEnsurer(
            self.image_recipes, resolve=resolve, build_status=build_status, adopt=adopt,
            submit=submit, protect=protect, release=self.release_recipe_images,
            resolve_prepared=self.prepared_image_reference,
        )


def image_resolution_error(payload: dict[str, Any]) -> GatewayError:
    from .image_resolution import TRANSIENT_IMAGE_RESOLUTION_ERROR_CODES
    transient = payload.get("error_code") in TRANSIENT_IMAGE_RESOLUTION_ERROR_CODES
    return GatewayError(
        HTTPStatus.SERVICE_UNAVAILABLE if transient else HTTPStatus.BAD_REQUEST,
        payload=payload,
        retry_after=1 if transient else None,
    )


def image_import_error(payload: dict[str, Any]) -> GatewayError:
    from ..image_import import IMPORT_RETRY_AFTER_SECONDS
    from ..registry_disk import REGISTRY_DISK_PRESSURE_ERROR_CODE, REGISTRY_DISK_RETRY_AFTER_SECONDS
    retryable = payload.get("retryable") is True
    retry_after = (
        REGISTRY_DISK_RETRY_AFTER_SECONDS
        if payload.get("error_code") == REGISTRY_DISK_PRESSURE_ERROR_CODE
        else IMPORT_RETRY_AFTER_SECONDS
    )
    return GatewayError(
        HTTPStatus.SERVICE_UNAVAILABLE if retryable else HTTPStatus.BAD_REQUEST,
        payload=payload,
        retry_after=retry_after if retryable else None,
    )


def missing_sandbox_route_error(routing_store: Any, sandbox_id: str) -> GatewayError:
    loss = routing_store.get_sandbox_loss(sandbox_id)
    if loss is not None:
        return GatewayError(
            HTTPStatus.GONE,
            payload={
                "error": "sandbox worker was lost; this sandbox incarnation cannot resume",
                "error_code": "node_lost",
                "reason": loss["reason"],
                "retryable": False,
                "sandbox_id": sandbox_id,
                "sandbox_generation": loss["generation"],
                "lost_at": loss["lost_at"],
            },
        )
    return GatewayError(HTTPStatus.NOT_FOUND, "sandbox route not found")


def wake_unavailable_error(routing_store: Any, outcome: Any) -> GatewayError:
    from .sandbox_proxy import build_wake_unavailable_response
    if outcome.missing_sandbox_id:
        return missing_sandbox_route_error(routing_store, outcome.missing_sandbox_id)
    payload, headers = build_wake_unavailable_response(outcome)
    return GatewayError(HTTPStatus.SERVICE_UNAVAILABLE, payload=payload, headers=headers)
