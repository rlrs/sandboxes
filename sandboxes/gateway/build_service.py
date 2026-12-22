"""Gateway imperative shell for image builds, builder selection, and cache warming."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass, field
from http import HTTPStatus
import json
from threading import RLock
import time
from typing import Any
from urllib.parse import quote
from weakref import WeakValueDictionary

from ..host_locks import HOST_LOCKS
from ..build_context_store import uploaded_build_context_reference
from ..capabilities import DIRECT_RAFS_IMPORT_CAPABILITY
from ..image_models import ImageBuildSpec, ImageRecord, image_id_from_tag
from ..managed_registry import registry_repository_tag_from_image_ref
from ..metrics import MetricsStore
from ..models import NodeHeartbeat, ResourceQuantity
from ..registry import heartbeat_from_dict
from ..registry_disk import REGISTRY_DISK_RETRY_AFTER_SECONDS, registry_disk_pressure_payload
from ..routing import RoutingStore, RoutingUnavailable
from ..telemetry import Telemetry
from .builds import (
    build_terminal_metrics_summary,
    builder_owns_active_build,
    image_build_payload_is_terminal,
    image_build_response_is_terminal,
    image_record_cache_keys,
    is_builder_heartbeat,
    merge_refreshed_builder_heartbeat,
    normalize_build_spec,
    parse_image_pull_request,
    rank_image_cache_candidates,
    retryable_image_pull_payload,
    select_builder_candidate,
    select_latest_build_record,
)
from .fleet import FleetView, node_metadata, requested_image_cache_keys
from .image_resolution import ImageResolution, image_record_available_to_sandboxes
from .node_rpc import ProxiedResponse
from .registry_refs import (
    RegistryImageReferenceUnavailable,
    RegistryReferences,
    registry_operation_lease_owner,
)
from .state import GatewayError, GatewayResponse, image_resolution_error


IMAGE_BUILD_PROXY_TIMEOUT_SECONDS = 30 * 60
IMAGE_PULL_PROXY_TIMEOUT_SECONDS = 30 * 60
IMAGE_PULL_RETRY_ATTEMPTS = 3
IMAGE_PULL_RETRY_BASE_DELAY_SECONDS = 0.25
BUILD_CONTEXT_PROBE_MIN_BYTES = 1024 * 1024
NODE_RECONCILE_PROXY_TIMEOUT_SECONDS = 5
IMAGE_BUILD_CANCEL_PROXY_TIMEOUT_SECONDS = 15


class ImageBuildLookupUnavailableError(RuntimeError):
    """A failed status observation cannot establish that a build is absent."""

    def __init__(self, upstream_status: int = HTTPStatus.SERVICE_UNAVAILABLE) -> None:
        super().__init__("image build status is temporarily unavailable")
        self.status = (
            upstream_status
            if upstream_status in {408, 429, 500, 502, 503, 504}
            else HTTPStatus.BAD_GATEWAY
        )


class BuilderDispatchTracker:
    """Per-process reservation counters preventing simultaneous bursts from piling on one builder."""

    def __init__(self) -> None:
        self._guard = RLock()
        self._counts: dict[str, int] = {}
        self._inflight: dict[str, int] = {}

    def snapshot_baseline(self, candidates: list[NodeHeartbeat]) -> dict[str, int]:
        with self._guard:
            live_ids = {h.job_id for h in candidates}
            for job_id in list(self._counts):
                if job_id not in live_ids and not self._inflight.get(job_id):
                    self._counts.pop(job_id, None)
                    self._inflight.pop(job_id, None)
            return {
                h.job_id: self._counts.get(h.job_id, 0) - self._inflight.get(h.job_id, 0)
                for h in candidates
            }

    def select_and_reserve(
        self,
        candidates: list[NodeHeartbeat],
        baseline: dict[str, int],
        *,
        reserve: bool,
        allow_full: bool = False,
    ) -> NodeHeartbeat | None:
        with self._guard:
            def effective_load(heartbeat: NodeHeartbeat) -> int:
                additions = (
                    self._counts.get(heartbeat.job_id, 0) - baseline.get(heartbeat.job_id, 0)
                    if reserve
                    else 0
                )
                return heartbeat.active_image_builds + max(0, additions)

            selected = select_builder_candidate(
                candidates,
                effective_load=effective_load,
                allow_full=allow_full,
            )
            if selected is not None and reserve:
                job_id = selected.job_id
                self._counts[job_id] = self._counts.get(job_id, 0) + 1
                self._inflight[job_id] = self._inflight.get(job_id, 0) + 1
            return selected

    def release(self, job_id: str) -> None:
        if not job_id:
            return
        with self._guard:
            self._inflight[job_id] = self._inflight.get(job_id, 0) - 1


@dataclass
class ImageBuilds:
    """Shared builder reservations, build status, and image cache warming."""

    routing_store: RoutingStore
    fleet: FleetView
    registry_refs: RegistryReferences
    images: ImageResolution
    metrics_store: MetricsStore | None
    telemetry: Telemetry
    dispatch_tracker: BuilderDispatchTracker = field(default_factory=BuilderDispatchTracker)
    _pull_guard: RLock = field(default_factory=RLock, init=False)
    _pull_locks: WeakValueDictionary = field(default_factory=WeakValueDictionary, init=False)

    def get_build(self, state: Any, build_key: str) -> dict[str, Any]:
        try:
            build = self.find_build(state, build_key)
        except ImageBuildLookupUnavailableError as exc:
            raise GatewayError(exc.status, str(exc), error_code="image_build_status_unavailable",
                               retryable=True, retry_after=2) from exc
        if build is None:
            raise GatewayError(HTTPStatus.NOT_FOUND, "image build not found")
        self.observe_build(state, build, clear_pending=True)
        return {"build": build}

    def cancel_build(self, state: Any, build_key: str) -> tuple[int, dict[str, Any]]:
        def unavailable(error: str) -> GatewayError:
            return GatewayError(HTTPStatus.SERVICE_UNAVAILABLE, error, error_code="image_build_cancel_unavailable",
                                retryable=True, retry_after=2)

        try:
            build = self.find_build(state, build_key)
        except ImageBuildLookupUnavailableError as exc:
            raise unavailable(str(exc)) from exc
        if build is None or build.get("build_id") != build_key:
            raise GatewayError(HTTPStatus.NOT_FOUND, "image build not found")
        owner = next((h for h in self.fleet.ready_heartbeats()
                      if "image-build" in h.capabilities and h.node_id == build["location"]), None)
        if owner is None:
            raise unavailable("the builder that owns this build is not ready")
        try:
            response = state.proxy_request(
                owner.node_url or "", "/v1/images/builds/" + quote(build_key, safe="") + ":cancel",
                method="POST", timeout_seconds=IMAGE_BUILD_CANCEL_PROXY_TIMEOUT_SECONDS,
            )
            payload = response.json()
        except (OSError, ValueError) as exc:
            raise unavailable(f"the builder did not answer the cancellation: {exc}") from exc
        record = payload.get("build")
        if response.status == HTTPStatus.NOT_FOUND:
            raise GatewayError(HTTPStatus.NOT_FOUND, "image build not found")
        if response.status not in {200, 202, 409} or not isinstance(record, dict):
            raise unavailable(str(payload.get("error") or f"the builder answered {response.status}"))
        record = {**record, "location": owner.node_id, "node": node_metadata(owner)}
        self.observe_build(state, record, clear_pending=True)
        answer = {"build": record}
        if response.status == HTTPStatus.CONFLICT:
            answer["error"] = "image build already finished"
        return int(response.status), answer

    @staticmethod
    def _probe_build(ex: Any, node: NodeHeartbeat, key: str) -> dict[str, Any] | None:
        response = ex.proxy_request(
            node.node_url or "", "/v1/images/builds/" + quote(key, safe=""),
            method="GET", timeout_seconds=NODE_RECONCILE_PROXY_TIMEOUT_SECONDS,
        )
        if response.status == HTTPStatus.NOT_FOUND:
            return None
        if response.status != HTTPStatus.OK:
            raise ImageBuildLookupUnavailableError(response.status)
        build = response.json().get("build")
        if not isinstance(build, dict):
            raise ImageBuildLookupUnavailableError(HTTPStatus.BAD_GATEWAY)
        return build

    def find_build(self, ex: Any, key: str) -> dict[str, Any] | None:
        """An exact ID wins. An image name needs the newest result from all builders."""
        builders = [h for h in self.fleet.ready_heartbeats() if "image-build" in h.capabilities]
        cache = ex.runtime_state.builds
        owner = cache.get_owner(key)

        def identity(node: NodeHeartbeat) -> tuple[str, str, str]:
            return node.job_id, node.node_id, node.node_epoch

        if owner:
            if not any(identity(h)[:2] == owner[:2] for h in builders):
                raise ImageBuildLookupUnavailableError()
            builders.sort(key=lambda h: identity(h) != owner)

        builds = []
        failure = None
        for node in builders:
            try:
                raw = self._probe_build(ex, node, key)
                if raw is None:
                    continue
                if key not in (raw.get("build_id"), raw.get("image_id")):
                    raise ImageBuildLookupUnavailableError(HTTPStatus.BAD_GATEWAY)
            except ImageBuildLookupUnavailableError as exc:
                if identity(node) == owner:
                    raise
                failure = failure or exc
                continue
            build = {**raw, "location": node.node_id, "node": node_metadata(node)}
            if raw.get("build_id") == key:
                cache.record_owner(key, identity(node))
                return build
            builds.append(build)
        if failure is not None:
            raise failure
        return select_latest_build_record(builds, key)

    def records_across_nodes(self, ex: Any) -> list[dict[str, Any]]:
        builds = []
        for node in self.fleet.ready_heartbeats():
            if "image-build" not in node.capabilities:
                continue
            response = ex.proxy_request(node.node_url or "", "/v1/images/builds", method="GET",
                                        timeout_seconds=NODE_RECONCILE_PROXY_TIMEOUT_SECONDS)
            records = response.json().get("builds")
            if response.status >= 400 or not isinstance(records, list):
                continue
            for record in records:
                if isinstance(record, dict):
                    build = {**record, "location": node.node_id, "node": node_metadata(node)}
                    self.observe_build(ex, build)
                    builds.append(build)
        return builds

    def observe_build(self, ex: Any, build: dict[str, Any], *, clear_pending: bool = False) -> None:
        """A terminal build may first be seen on any poll, cancel, listing or recipe ensure."""
        if clear_pending and build.get("image_id") and image_build_payload_is_terminal({"build": build}):
            self.routing_store.clear_pending_image_build(build["image_id"])
        self._record_terminal_metrics(ex, build)
        if build.get("status") == "succeeded":
            self._adopt_image(build.get("image"), build)

    def _record_terminal_metrics(self, ex: Any, build: dict[str, Any]) -> None:
        store = self.metrics_store
        if store is None or (parsed := build_terminal_metrics_summary(build)) is None:
            return
        key, summary = parsed
        try:
            ex.runtime_state.builds.record_metric_once(
                key, lambda: store.append("image_build_completed", summary)
            )
        except (OSError, RoutingUnavailable, ValueError):
            return

    def _adopt_image(self, image: Any, build: dict[str, Any]) -> dict[str, Any] | None:
        """Persist a published image so it survives the builder that produced it."""
        if not isinstance(image, dict) or not image_record_available_to_sandboxes(image):
            return None
        if build.get("environment_root") and build.get("source_image"):
            self._record_direct_rafs_root(image, build)
        image = self.images.record_with_digest(image)
        build["image"] = image
        try:
            changed = self.images.image_manager.store.upsert_if_changed(ImageRecord.from_dict(image))
        except ValueError:
            return image
        if changed:
            self.images.invalidate_inventory()
        return image

    def _record_direct_rafs_root(self, image: dict[str, Any], build: dict[str, Any]) -> None:
        roots = self.images.image_roots
        root = str(build["environment_root"]).strip()
        source = str(build["source_image"]).strip()
        digest = str(image.get("manifest_digest") or "").strip()
        coordinates = registry_repository_tag_from_image_ref(str(image.get("tag") or "").strip())
        if roots is None or not root or not source or not digest or coordinates is None:
            return
        repository, tag = coordinates
        key = repository, digest
        row = roots.get(*key)
        if row is None:
            roots.record_converted(
                *key, config_digest=source, old_root=root, new_root=root, wave="import",
                build_input=False, detail="direct RAFS import (no OCI push)",
            )
            row = roots.get(*key)
        roots.release_built_root(*key, row["state"], detail="direct RAFS import")
        roots.record_tags(*key, [tag])
        roots.mark_oci_released(*key, layer_bytes=0, detail="direct-rafs")

    def dispatch_build(self, ex: Any, raw: dict[str, Any], *, importing: bool = False) -> GatewayResponse:
        """One dispatch path for API builds, recipes and external imports."""
        pressure = self.images.disk_refusal()
        if pressure is not None:
            return GatewayResponse.json(
                registry_disk_pressure_payload(pressure, action="image builds"),
                status=HTTPStatus.SERVICE_UNAVAILABLE, close_connection=True,
                headers={"Retry-After": str(REGISTRY_DISK_RETRY_AFTER_SECONDS), "X-UCloud-Sandbox-Retryable": "true"},
            )
        try:
            context = uploaded_build_context_reference(raw, ex.build_context_store)
            ex.build_context_store.touch(context[0])
            payload, spec, push = normalize_build_spec(
                raw, registry_url=self.registry_refs.registry_url,
                registry_worker_url=self.registry_refs.registry_worker_url,
            )
            # One submission per image across gateway processes. A completed
            # import can satisfy retries that waited for this lock.
            with HOST_LOCKS.hold("image-dispatch", spec.id.strip()):
                if importing:
                    existing = self.images.image_manager.get_image(spec.id)
                    if existing and image_record_available_to_sandboxes(existing.to_dict()):
                        self.routing_store.clear_pending_image_build(spec.id)
                        return GatewayResponse.json({"image": existing.to_dict(), "reused": True}, close_connection=True)
                return self._dispatch(ex, payload, spec, push, context, importing)
        except RegistryImageReferenceUnavailable:
            return GatewayResponse.json(
                {"error": "registry image-use state is unavailable", "retryable": True},
                status=HTTPStatus.SERVICE_UNAVAILABLE, headers={"Retry-After": "2"}, close_connection=True,
            )
        except (ValueError, RuntimeError) as exc:
            return GatewayResponse.json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST, close_connection=True)

    def _dispatch(
        self, ex: Any, payload: dict[str, Any], spec: ImageBuildSpec, push: bool,
        context: tuple[str, int], importing: bool,
    ) -> GatewayResponse:
        telemetry = self.telemetry
        attributes = {"image.id": spec.id, "container.image.name": spec.tag, "image.push": push}
        with telemetry.span("gateway.image_build", attributes=attributes) as root, ExitStack() as reservations:
            with telemetry.span("gateway.image_build_select_builder") as span:
                node = self.select_builder_node(ex, image_id=spec.id, reserve=True)
                if node:
                    reservations.callback(self.dispatch_tracker.release, node.job_id)
                span.set_attribute("selected_node_id", node.node_id if node else "")
                span.set_attribute("selected_job_id", node.job_id if node else "")

            node_attrs = {"node.id": node.node_id} if node else {}
            with telemetry.span("gateway.image_build_enqueue", attributes=node_attrs):
                self.routing_store.upsert_pending_image_build(spec.id, spec.tag)
            if node is None:
                pending = self.routing_store.pending_image_build_count()
                root.status = "error"
                root.set_attribute("outcome", "queued_no_builder")
                root.set_attribute("pending_image_builds", pending)
                return GatewayResponse.json(
                    {"error": "no ready builder execution slot is available", "error_code": "builder_not_ready",
                     "retryable": True, "pending_image_builds": pending},
                    status=HTTPStatus.SERVICE_UNAVAILABLE, close_connection=True,
                    headers={"Retry-After": "2", "X-UCloud-Sandbox-Retryable": "true"},
                )

            with telemetry.span("gateway.image_build_context_sync", attributes=node_attrs) as span:
                synced = self.ensure_node_build_context(ex, node.node_url or "", context)
                span.set_attribute("status_code", int(synced.status))
                info = synced.json()
                if "deduplicated" in info:
                    span.set_attribute("deduplicated", bool(info["deduplicated"]))
            if not 200 <= synced.status < 300:
                root.status = "error"
                root.set_attribute("outcome", "context_proxy_failed")
                root.set_attribute("status_code", int(synced.status))
                return GatewayResponse.from_proxied(synced)

            if (importing and push and self.images.image_roots is not None
                    and DIRECT_RAFS_IMPORT_CAPABILITY in node.capabilities):
                payload["direct_rafs"] = True
            else:
                self.registry_refs.protect_build_target(spec, push=push)
            with telemetry.span("gateway.image_build_proxy_builder", attributes=node_attrs) as span:
                response = ex.proxy_request(
                    node.node_url or "", "/v1/images/build", method="POST",
                    body=json.dumps(payload, separators=(",", ":")).encode(),
                    timeout_seconds=IMAGE_BUILD_PROXY_TIMEOUT_SECONDS,
                )
                span.set_attribute("status_code", int(response.status))
                result = response.json()
                build = result.get("build")
                if isinstance(build, dict):
                    self._record_terminal_metrics(ex, build)
                if image_build_response_is_terminal(response.status, result):
                    self.routing_store.clear_pending_image_build(spec.id)
                if isinstance(result.get("timings"), dict):
                    span.add_event("node.timings", result["timings"])
                if 200 <= response.status < 300:
                    image = self._adopt_image(result.get("image"), build if isinstance(build, dict) else {})
                    if image is not None:
                        result["image"] = image
                        response.body = json.dumps(result).encode()
                    root.set_attribute("outcome", "builder_completed")
                    root.set_attribute("node_id", node.node_id)
                else:
                    root.status = "error"
                    root.set_attribute("outcome", "builder_failed")
                    root.set_attribute("status_code", int(response.status))
                return GatewayResponse.from_proxied(response)

    def ensure_node_build_context(
        self,
        ex: Any,
        node_url: str,
        reference: tuple[str, int],
    ) -> ProxiedResponse:
        digest, size = reference
        path = f"/v1/image-contexts/{quote(digest, safe=':')}"
        if size > BUILD_CONTEXT_PROBE_MIN_BYTES:
            probe = ex.proxy_request(node_url, path, method="GET")
            if 200 <= probe.status < 300:
                payload = probe.json()
                if payload.get("digest") == digest and payload.get("size") == size:
                    return probe
            elif probe.status != HTTPStatus.NOT_FOUND:
                return probe

        try:
            with ex.build_context_store.open(digest) as archive:
                return ex.proxy_request(
                    node_url,
                    path,
                    method="PUT",
                    body=archive,
                    extra_headers={
                        "Content-Type": "application/gzip",
                        "Content-Length": str(size),
                    },
                    timeout_seconds=IMAGE_BUILD_PROXY_TIMEOUT_SECONDS,
                )
        except FileNotFoundError:
            return ProxiedResponse(
                HTTPStatus.BAD_REQUEST,
                {"Content-Type": "application/json"},
                json.dumps(
                    {"error": f"build context {digest!r} has not been uploaded"}
                ).encode("utf-8"),
            )

    def route_image_pull(
        self,
        state: Any,
        raw: Any,
        *,
        headers: Any = None,
    ) -> dict[str, Any]:
        try:
            image, count, resources, sandbox_nodes_only, image_id = parse_image_pull_request(raw)
        except (json.JSONDecodeError, ValueError) as exc:
            raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc

        image, image_error = state.resolve_request_image_reference(image, headers=headers)
        if image_error is not None:
            raise image_resolution_error(image_error)

        self.registry_refs.ensure_image_lease(
            image,
            registry_operation_lease_owner(
                "image-pull",
                {
                    "image": image,
                    "image_id": image_id,
                    "count": count,
                    "resources": resources.to_dict(),
                    "sandbox_nodes_only": sandbox_nodes_only,
                },
            ),
            touch=True,
        )
        result = self.warm_image_on_ready_nodes(
            state,
            image,
            count=count,
            resources=resources,
            sandbox_nodes_only=sandbox_nodes_only,
            image_id=image_id,
        )
        if result["ready"] <= 0:
            error_message = (
                "image pull failed on ready image-cache nodes"
                if result["failed"]
                else "no ready image-cache node is available"
            )
            raise GatewayError(
                HTTPStatus.SERVICE_UNAVAILABLE,
                payload={
                    "error": error_message,
                    "image": image,
                    "result": result,
                },
            )
        return result

    def select_builder_node(
        self,
        ex: Any,
        *,
        image_id: str = "",
        reserve: bool = False,
    ) -> NodeHeartbeat | None:
        candidates = [
            heartbeat
            for heartbeat in self.fleet.ready_heartbeats()
            if is_builder_heartbeat(heartbeat)
        ]
        if not candidates:
            return None
        baseline = self.dispatch_tracker.snapshot_baseline(candidates)
        if image_id:
            for heartbeat in candidates:
                try:
                    build = self._probe_build(ex, heartbeat, image_id)
                except ImageBuildLookupUnavailableError:
                    return None
                if build is None:
                    continue
                if build.get("status") not in {"running", "succeeded", "failed"}:
                    return None
                if builder_owns_active_build(build):
                    return self.dispatch_tracker.select_and_reserve(
                        [heartbeat], baseline, reserve=reserve, allow_full=True
                    )
        refreshed = []
        for heartbeat in candidates:
            response = ex.proxy_request(
                heartbeat.node_url or "",
                "/v1/heartbeat",
                method="GET",
                timeout_seconds=NODE_RECONCILE_PROXY_TIMEOUT_SECONDS,
            )
            raw = response.json().get("heartbeat")
            if response.status != HTTPStatus.OK or not isinstance(raw, dict):
                continue
            try:
                current = heartbeat_from_dict(raw)
            except (ValueError, TypeError):
                continue
            merged = merge_refreshed_builder_heartbeat(heartbeat, current)
            if merged is not None:
                refreshed.append(merged)
        return self.dispatch_tracker.select_and_reserve(
            refreshed, baseline, reserve=reserve
        )

    def node_has_image(
        self, ex: Any, heartbeat: NodeHeartbeat, image: str, *, image_id: str = "",
        use_heartbeat_cache: bool = True,
    ) -> bool:
        if not image.strip() and not image_id.strip():
            return False
        keys = requested_image_cache_keys(
            image, image_id, require_digest=self.registry_refs.requires_digest_identity(image),
        )
        if use_heartbeat_cache and heartbeat.cached_images_known:
            return bool(keys.intersection(heartbeat.cached_images))
        response = ex.proxy_request(heartbeat.node_url or "", "/v1/images", method="GET")
        records = response.json().get("images")
        return response.status < 400 and isinstance(records, list) and any(
            keys.intersection(image_record_cache_keys(record)) for record in records if isinstance(record, dict)
        )

    def ensure_image_on_node(
        self, ex: Any, heartbeat: NodeHeartbeat, image: str, environment_root: str | None = None,
    ) -> ProxiedResponse | None:
        if not image.strip() or self.node_has_image(ex, heartbeat, image):
            return None
        # Coalesce simultaneous cold pulls. The lock disappears after the last waiter.
        key = ((heartbeat.node_url or "").rstrip("/"), image)
        with self._pull_guard:
            lock = self._pull_locks.setdefault(key, RLock())
        with lock:
            if self.node_has_image(ex, heartbeat, image, use_heartbeat_cache=False):
                return None
            return self.pull_image_on_node(ex, heartbeat, image, environment_root=environment_root)

    def warm_image_on_ready_nodes(
        self, ex: Any, image: str, *, count: int, resources: ResourceQuantity,
        sandbox_nodes_only: bool, image_id: str = "",
    ) -> dict[str, Any]:
        image, image_id = image.strip(), image_id.strip()
        requested = max(1, count)
        candidates = rank_image_cache_candidates(
            self.fleet.ready_heartbeats(), list(self.routing_store.sandbox_routes_readonly()),
            resources=resources, sandbox_nodes_only=sandbox_nodes_only,
        )
        fallback = {"id": image_id or image_id_from_tag(image), "tag": image}
        hits, pulled, failed = [], [], []
        selected = None
        for node in candidates:
            if len(hits) + len(pulled) >= requested:
                break
            item = {"node": node_metadata(node), "image": fallback}
            if self.node_has_image(ex, node, image, image_id=image_id):
                hits.append(item)
            else:
                response = self.pull_image_on_node(ex, node, image, image_id=image_id)
                payload = response.json()
                item["status"] = int(response.status)
                if isinstance(payload.get("image"), dict):
                    item["image"] = payload["image"]
                if not 200 <= response.status < 300:
                    item["error"] = payload.get("error") or payload
                    failed.append(item)
                    continue
                pulled.append(item)
            selected = selected or item["image"]
        return {
            "image": selected or fallback, "image_ref": image, "requested": requested,
            "ready": len(hits) + len(pulled), "cache_hits": hits, "pulled": pulled, "failed": failed,
        }

    def pull_image_on_node(
        self, ex: Any, heartbeat: NodeHeartbeat, image: str, *, image_id: str = "",
        environment_root: str | None = None,
    ) -> ProxiedResponse:
        payload = {"image": image}
        if image_id:
            payload["id"] = image_id
        root = environment_root or ex.dispatched_root(image)
        if root:
            payload["environment_root"] = root
        body = json.dumps(payload).encode()
        for attempt in range(IMAGE_PULL_RETRY_ATTEMPTS):
            response = ex.proxy_request(
                heartbeat.node_url or "", "/v1/images/pull", method="POST",
                body=body, timeout_seconds=IMAGE_PULL_PROXY_TIMEOUT_SECONDS,
            )
            if not retryable_image_pull_payload(response.status, response.json()):
                break
            if attempt + 1 < IMAGE_PULL_RETRY_ATTEMPTS:
                time.sleep(IMAGE_PULL_RETRY_BASE_DELAY_SECONDS * (2**attempt))
        if 200 <= response.status < 300:
            self.images.invalidate_inventory()
        return response
