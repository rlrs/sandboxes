"""Gateway imperative shell for image builds, builder selection, and cache warming."""

from __future__ import annotations

from dataclasses import dataclass
from http import HTTPStatus
import json
import sqlite3
from threading import RLock
import time
from typing import Any, Callable, Protocol
from urllib.parse import quote

from ..host_locks import HOST_LOCKS
from ..images import ImageManager, ImageRecord, image_id_from_tag, uploaded_build_context_reference
from ..metrics import MetricsStore
from ..models import NodeHeartbeat, ResourceQuantity
from ..registry import heartbeat_from_dict
from ..registry_disk import REGISTRY_DISK_RETRY_AFTER_SECONDS, registry_disk_pressure_payload
from ..routing import RoutingStore
from ..telemetry import Telemetry
from .base_regeneration import BaseRegenerating, BaseReleased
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


@dataclass(frozen=True)
class BuildDispatch:
    """One build dispatch's answer: a proxied builder response, or a JSON one."""

    status: int
    payload: dict[str, Any] | None = None
    headers: dict[str, str] | None = None
    response: ProxiedResponse | None = None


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


class ImagePullLocks:
    """Serialize concurrent cold pulls of the same image onto the same node."""

    def __init__(self) -> None:
        self._guard = RLock()
        self._locks: dict[tuple[str, str], RLock] = {}

    def for_node_image(self, node_url: str, image: str) -> RLock:
        key = (node_url.rstrip("/"), image)
        with self._guard:
            lock = self._locks.get(key)
            if lock is None:
                lock = RLock()
                self._locks[key] = lock
            return lock


def builder_image_dispatch_lock(image_id: str):
    """Serialize one image submission across every gateway process on the host."""
    return HOST_LOCKS.hold("image-dispatch", image_id.strip())


class BuildExchange(Protocol):
    """Request-scoped I/O and handler attachments required by ImageBuilds."""

    max_json_body_bytes: int
    build_context_store: Any
    runtime_state: Any
    sandbox_builds: Any

    def _read_raw_body(self, *, max_bytes: int) -> bytes: ...
    def _write_json(
        self,
        payload: dict[str, Any],
        *,
        status: int = ...,
        headers: dict[str, str] | None = None,
    ) -> None: ...
    def _proxy_request(
        self,
        node_url: str,
        path: str,
        *,
        method: str,
        body: Any = None,
        timeout_seconds: float = ...,
        extra_headers: dict[str, str] | None = None,
    ) -> ProxiedResponse: ...
    def _resolve_request_image_reference(
        self, image: str
    ) -> tuple[str, dict[str, Any] | None]: ...
    def _write_image_resolution_error(self, payload: dict[str, Any]) -> None: ...
    def _dispatched_root(self, image: str) -> str | None: ...


class ImageBuilds:
    """Imperative orchestration for image builds, builder selection, and image cache warming."""

    def __init__(
        self,
        *,
        routing_store: RoutingStore | None,
        fleet: FleetView,
        registry_refs: RegistryReferences,
        images: ImageResolution,
        image_manager: ImageManager | None,
        metrics_store: MetricsStore | None,
        telemetry: Telemetry,
        dispatch_tracker: BuilderDispatchTracker | None = None,
        pull_locks: ImagePullLocks | None = None,
        dispatch_lock: Callable[[str], Any] = builder_image_dispatch_lock,
    ) -> None:
        self.routing_store = routing_store
        self.fleet = fleet
        self.registry_refs = registry_refs
        self.images = images
        self.image_manager = image_manager
        self.metrics_store = metrics_store
        self.telemetry = telemetry
        self.dispatch_tracker = dispatch_tracker or BuilderDispatchTracker()
        self.pull_locks = pull_locks or ImagePullLocks()
        self.dispatch_lock = dispatch_lock

    def _routing(self, ex: Any) -> RoutingStore:
        return self.routing_store if self.routing_store is not None else ex.routing_store

    def _image_manager(self, ex: Any) -> ImageManager:
        return self.image_manager if self.image_manager is not None else ex.image_manager

    def _metrics_store(self, ex: Any) -> MetricsStore | None:
        return self.metrics_store if self.metrics_store is not None else getattr(ex, "metrics_store", None)

    def _telemetry(self, ex: Any) -> Telemetry:
        return getattr(ex, "telemetry", None) or self.telemetry

    def get_build(
        self,
        ex: BuildExchange,
        build_key: str,
        *,
        records_for_key: Callable[[str], list[dict[str, Any]]] | None = None,
        record_successful_image: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        sandbox_builds = getattr(ex, "sandbox_builds", None)
        if sandbox_builds is not None and build_key.startswith("sandbox:"):
            build = sandbox_builds.record(build_key)
            if build is None:
                ex._write_json({"error": "image build not found"}, status=HTTPStatus.NOT_FOUND)
            else:
                ex._write_json({"build": build})
            return
        lookup = records_for_key or (lambda key: self.records_for_key(ex, key))
        record_success = record_successful_image or (
            lambda build: self.record_successful_image(ex, build)
        )
        try:
            builds = lookup(build_key)
        except ImageBuildLookupUnavailableError as exc:
            ex._write_json(
                {
                    "error": str(exc),
                    "error_code": "image_build_status_unavailable",
                    "retryable": True,
                },
                status=exc.status,
                headers={"Retry-After": "2", "X-UCloud-Sandbox-Retryable": "true"},
            )
            return
        selected = select_latest_build_record(builds, build_key)
        if selected is None:
            ex._write_json({"error": "image build not found"}, status=HTTPStatus.NOT_FOUND)
            return
        selected_image_id = str(selected.get("image_id") or "")
        if selected_image_id and image_build_payload_is_terminal({"build": selected}):
            self._routing(ex).clear_pending_image_build(selected_image_id)
        record_success(selected)
        ex._write_json({"build": selected})

    def cancel_build(
        self,
        ex: BuildExchange,
        build_key: str,
        *,
        records_for_key: Callable[[str], list[dict[str, Any]]] | None = None,
        record_successful_image: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        """POST /v1/images/builds/<id>:cancel."""
        def unavailable(error: str) -> None:
            ex._write_json(
                {
                    "error": error,
                    "error_code": "image_build_cancel_unavailable",
                    "retryable": True,
                },
                status=HTTPStatus.SERVICE_UNAVAILABLE,
                headers={"Retry-After": "2", "X-UCloud-Sandbox-Retryable": "true"},
            )

        statuses = {
            "cancelled": HTTPStatus.OK,
            "stopping": HTTPStatus.ACCEPTED,
            "finished": HTTPStatus.CONFLICT,
        }
        sandbox_builds = getattr(ex, "sandbox_builds", None)
        if build_key.startswith("sandbox:"):
            outcome, build = (
                sandbox_builds.cancel(build_key) if sandbox_builds is not None else (None, None)
            )
            if outcome is None:
                ex._write_json({"error": "image build not found"}, status=HTTPStatus.NOT_FOUND)
                return
            payload: dict[str, Any] = {"build": build}
            if outcome == "finished":
                payload["error"] = "image build already finished"
            ex._write_json(payload, status=statuses[outcome])
            return
        lookup = records_for_key or (lambda key: self.records_for_key(ex, key))
        record_success = record_successful_image or (
            lambda build: self.record_successful_image(ex, build)
        )
        try:
            builds = lookup(build_key)
        except ImageBuildLookupUnavailableError as exc:
            unavailable(str(exc))
            return
        build = next((item for item in builds if item.get("build_id") == build_key), None)
        if build is None:
            ex._write_json({"error": "image build not found"}, status=HTTPStatus.NOT_FOUND)
            return
        owner = next(
            (
                heartbeat
                for heartbeat in self.fleet.ready_heartbeats()
                if "image-build" in heartbeat.capabilities
                and heartbeat.node_id == build.get("location")
            ),
            None,
        )
        if owner is None:
            unavailable("the builder that owns this build is not ready")
            return
        try:
            response = ex._proxy_request(
                owner.node_url or "",
                "/v1/images/builds/" + quote(build_key, safe="") + ":cancel",
                method="POST",
                timeout_seconds=IMAGE_BUILD_CANCEL_PROXY_TIMEOUT_SECONDS,
            )
            payload = response.json()
        except (OSError, ValueError) as exc:
            unavailable(f"the builder did not answer the cancellation: {exc}")
            return
        record = payload.get("build") if isinstance(payload, dict) else None
        if response.status == HTTPStatus.NOT_FOUND:
            ex._write_json({"error": "image build not found"}, status=HTTPStatus.NOT_FOUND)
            return
        if response.status not in statuses.values() or not isinstance(record, dict):
            unavailable(str((payload or {}).get("error") or f"the builder answered {response.status}"))
            return
        record = {**record, "location": owner.node_id, "node": node_metadata(owner)}
        if image_build_payload_is_terminal({"build": record}):
            self._routing(ex).clear_pending_image_build(str(record.get("image_id") or ""))
            record_success(record)
        answer: dict[str, Any] = {"build": record}
        if response.status == HTTPStatus.CONFLICT:
            answer["error"] = "image build already finished"
        ex._write_json(answer, status=response.status)

    def records_for_key(self, ex: BuildExchange, build_key: str) -> list[dict[str, Any]]:
        """Read one build, using an incarnation-checked owner hint for exact IDs."""
        builders = [
            h for h in self.fleet.ready_heartbeats() if "image-build" in h.capabilities
        ]
        owner = ex.runtime_state.builds.get_owner(build_key)

        def identity(heartbeat: NodeHeartbeat) -> tuple[str, str, str]:
            return (heartbeat.job_id, heartbeat.node_id, heartbeat.node_epoch)

        def fetch(heartbeat: NodeHeartbeat) -> dict[str, Any] | None:
            response = ex._proxy_request(
                heartbeat.node_url or "",
                "/v1/images/builds/" + quote(build_key, safe=""),
                method="GET",
                timeout_seconds=NODE_RECONCILE_PROXY_TIMEOUT_SECONDS,
            )
            if response.status == HTTPStatus.NOT_FOUND:
                return None
            if not 200 <= response.status < 300:
                raise ImageBuildLookupUnavailableError(response.status)
            raw = response.json().get("build")
            if not isinstance(raw, dict) or build_key not in (
                raw.get("build_id"),
                raw.get("image_id"),
            ):
                raise ImageBuildLookupUnavailableError(HTTPStatus.BAD_GATEWAY)
            build = dict(raw)
            build.update(location=heartbeat.node_id, node=node_metadata(heartbeat))
            if raw.get("build_id") == build_key:
                ex.runtime_state.builds.record_owner(build_key, identity(heartbeat))
            return build

        if owner is not None and not any(
            identity(heartbeat)[:2] == owner[:2] for heartbeat in builders
        ):
            raise ImageBuildLookupUnavailableError()

        tried = None
        for heartbeat in builders:
            if identity(heartbeat) == owner:
                tried = identity(heartbeat)
                build = fetch(heartbeat)
                if build is not None and build.get("build_id") == build_key:
                    return [build]
                break
        builds: list[dict[str, Any]] = []
        failure = None
        for heartbeat in builders:
            if identity(heartbeat) == tried:
                continue
            try:
                build = fetch(heartbeat)
            except ImageBuildLookupUnavailableError as exc:
                failure = failure or exc
                continue
            if build is not None:
                builds.append(build)
                if build.get("build_id") == build_key:
                    return [build]
        if failure is not None:
            raise failure
        return builds

    def records_across_nodes(
        self,
        ex: BuildExchange,
        *,
        record_successful_image: Callable[[dict[str, Any]], None] | None = None,
    ) -> list[dict[str, Any]]:
        record_success = record_successful_image or (
            lambda build: self.record_successful_image(ex, build)
        )
        builds: list[dict[str, Any]] = []
        for heartbeat in self.fleet.ready_heartbeats():
            if "image-build" not in heartbeat.capabilities:
                continue
            response = ex._proxy_request(
                heartbeat.node_url or "",
                "/v1/images/builds",
                method="GET",
                timeout_seconds=NODE_RECONCILE_PROXY_TIMEOUT_SECONDS,
            )
            if response.status >= 400:
                continue
            raw_builds = response.json().get("builds")
            if not isinstance(raw_builds, list):
                continue
            for record in raw_builds:
                if isinstance(record, dict):
                    enriched = dict(record)
                    enriched["location"] = heartbeat.node_id
                    enriched["node"] = node_metadata(heartbeat)
                    record_success(enriched)
                    builds.append(enriched)
        return builds

    def record_terminal_metrics(self, ex: BuildExchange, build: dict[str, Any]) -> None:
        """Retain observed terminal timings after an ephemeral builder exits."""
        if build.get("status") not in {"succeeded", "failed"} or not build.get("build_id"):
            return
        history = getattr(ex, "build_history", None)
        if history is not None:
            try:
                history.record(build)
            except (OSError, sqlite3.Error, ValueError):
                pass
        store = self._metrics_store(ex)
        if store is None:
            return
        parsed = build_terminal_metrics_summary(build)
        if parsed is None:
            return
        key, summary = parsed
        try:
            ex.runtime_state.builds.record_metric_once(
                key, lambda: store.append("image_build_completed", summary)
            )
        except (OSError, sqlite3.Error, ValueError):
            return

    def record_successful_image(
        self,
        ex: BuildExchange,
        build: dict[str, Any],
        *,
        record_terminal_metrics: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        record_metrics = record_terminal_metrics or (
            lambda item: self.record_terminal_metrics(ex, item)
        )
        record_metrics(build)
        if build.get("status") != "succeeded":
            return
        raw_image = build.get("image")
        if not isinstance(raw_image, dict) or not image_record_available_to_sandboxes(raw_image):
            return
        raw_image = self.images.record_with_digest(raw_image)
        build["image"] = raw_image
        try:
            changed = self._image_manager(ex).store.upsert_if_changed(
                ImageRecord.from_dict(raw_image)
            )
        except ValueError:
            return
        if changed:
            self.images.invalidate_inventory()

    def _prepare_build_payload(
        self,
        ex: BuildExchange,
        raw: dict[str, Any],
    ) -> tuple[bytes, Any, bool, tuple[str, int] | None, Any]:
        context_reference = uploaded_build_context_reference(raw, ex.build_context_store)
        if context_reference is not None:
            ex.build_context_store.touch(context_reference[0])
        raw, spec, push = normalize_build_spec(
            raw,
            registry_url=self.registry_refs.registry_url,
            registry_worker_url=self.registry_refs.registry_worker_url,
        )
        prepared_resolution = None
        prepared_catalog = getattr(ex, "prepared_image_catalog", None)
        if prepared_catalog is not None:
            from ..prepared_images import resolve_build

            raw, prepared_resolution = resolve_build(
                prepared_catalog,
                ex.build_context_store,
                raw,
                spec,
                protect=lambda reference: self.registry_refs.ensure_image_lease(
                    reference,
                    registry_operation_lease_owner(
                        "prepared-build",
                        {"id": spec.id, "context": raw["context_archive_digest"]},
                    ),
                    touch=True,
                ),
            )
            context_reference = uploaded_build_context_reference(raw, ex.build_context_store)
        regeneration = getattr(ex, "base_regeneration", None)
        if regeneration is not None and raw.get("context_archive_digest"):
            from .base_regeneration import context_dockerfile

            def texts():
                yield context_dockerfile(
                    ex.build_context_store, raw["context_archive_digest"], spec.dockerfile
                )
                yield from spec.build_args.values()

            contexts, copies = regeneration.contexts(texts())
            for copy in copies:
                self.registry_refs.ensure_image_lease(
                    copy,
                    registry_operation_lease_owner(
                        "regenerated-base",
                        {"id": spec.id, "context": raw["context_archive_digest"]},
                    ),
                    touch=True,
                )
            if contexts:
                raw["base_contexts"] = contexts
        body = json.dumps(raw, separators=(",", ":")).encode("utf-8")
        return body, spec, push, context_reference, prepared_resolution

    def _finalize_build_response(
        self,
        ex: BuildExchange,
        response: ProxiedResponse,
        *,
        spec: Any,
        prepared_resolution: Any,
        record_terminal_metrics: Callable[[dict[str, Any]], None],
    ) -> dict[str, Any]:
        response_payload = response.json()
        if prepared_resolution and 200 <= response.status < 300:
            response_payload["prepared"] = prepared_resolution
            response.body = json.dumps(response_payload).encode("utf-8")
        raw_image = response_payload.get("image")
        if isinstance(raw_image, dict) and image_record_available_to_sandboxes(raw_image):
            raw_image = self.images.record_with_digest(raw_image)
            response_payload["image"] = raw_image
            raw_build = response_payload.get("build")
            if isinstance(raw_build, dict):
                raw_build["image"] = raw_image
            response.body = json.dumps(response_payload).encode("utf-8")
        if isinstance(response_payload.get("build"), dict):
            record_terminal_metrics(response_payload["build"])
        if image_build_response_is_terminal(response.status, response_payload):
            self._routing(ex).clear_pending_image_build(spec.id)
        if 200 <= response.status < 300:
            raw_image = response_payload.get("image")
            if isinstance(raw_image, dict) and image_record_available_to_sandboxes(raw_image):
                try:
                    self._image_manager(ex).store.upsert(ImageRecord.from_dict(raw_image))
                except ValueError:
                    pass
                self.images.invalidate_inventory()
        return response_payload

    def _dispatch_to_builder(
        self,
        ex: BuildExchange,
        *,
        body: bytes,
        spec: Any,
        push: bool,
        context_reference: tuple[str, int] | None,
        prepared_resolution: Any,
        select_builder: Callable[..., NodeHeartbeat | None],
        ensure_context: Callable[[str, tuple[str, int]], ProxiedResponse],
        record_terminal_metrics: Callable[[dict[str, Any]], None],
    ) -> tuple[BuildDispatch, str]:
        telemetry = self._telemetry(ex)
        routing = self._routing(ex)
        reserved_job_id = ""
        with self.dispatch_lock(spec.id):
            with telemetry.span(
                "gateway.image_build",
                attributes={
                    "image.id": spec.id,
                    "container.image.name": spec.tag,
                    "image.push": push,
                },
            ) as root:
                with telemetry.span("gateway.image_build_select_builder") as span:
                    heartbeat = select_builder(image_id=spec.id, reserve=True)
                    reserved_job_id = heartbeat.job_id if heartbeat else ""
                    span.set_attribute("selected_node_id", heartbeat.node_id if heartbeat else "")
                    span.set_attribute("selected_job_id", heartbeat.job_id if heartbeat else "")
                if heartbeat is None:
                    routing.upsert_pending_image_build(spec.id, spec.tag)
                    pending_builds = routing.pending_image_build_count()
                    root.status = "error"
                    root.set_attribute("outcome", "queued_no_builder")
                    root.set_attribute("pending_image_builds", pending_builds)
                    return (
                        BuildDispatch(
                            HTTPStatus.SERVICE_UNAVAILABLE,
                            {
                                "error": "no ready builder execution slot is available",
                                "error_code": "builder_not_ready",
                                "retryable": True,
                                "pending_image_builds": pending_builds,
                            },
                            {"Retry-After": "2", "X-UCloud-Sandbox-Retryable": "true"},
                        ),
                        reserved_job_id,
                    )
                with telemetry.span(
                    "gateway.image_build_enqueue",
                    attributes={"node.id": heartbeat.node_id},
                ):
                    routing.upsert_pending_image_build(spec.id, spec.tag)
                with telemetry.span(
                    "gateway.image_build_context_sync",
                    attributes={"node.id": heartbeat.node_id},
                ) as span:
                    assert context_reference is not None
                    context_response = ensure_context(heartbeat.node_url or "", context_reference)
                    span.set_attribute("status_code", int(context_response.status))
                    context_payload = context_response.json()
                    if "deduplicated" in context_payload:
                        span.set_attribute("deduplicated", bool(context_payload["deduplicated"]))
                if not 200 <= context_response.status < 300:
                    root.status = "error"
                    root.set_attribute("outcome", "context_proxy_failed")
                    root.set_attribute("status_code", int(context_response.status))
                    return BuildDispatch(context_response.status, response=context_response), reserved_job_id
                self.registry_refs.protect_build_target(spec, push=push)
                with telemetry.span(
                    "gateway.image_build_proxy_builder",
                    attributes={"node.id": heartbeat.node_id},
                ) as span:
                    response = ex._proxy_request(
                        heartbeat.node_url or "",
                        "/v1/images/build",
                        method="POST",
                        body=body,
                        timeout_seconds=IMAGE_BUILD_PROXY_TIMEOUT_SECONDS,
                    )
                    span.set_attribute("status_code", int(response.status))
                    response_payload = self._finalize_build_response(
                        ex,
                        response,
                        spec=spec,
                        prepared_resolution=prepared_resolution,
                        record_terminal_metrics=record_terminal_metrics,
                    )
                    node_timings = response_payload.get("timings")
                    if isinstance(node_timings, dict):
                        span.add_event("node.timings", node_timings)
                if 200 <= response.status < 300:
                    root.set_attribute("outcome", "builder_completed")
                    root.set_attribute("node_id", heartbeat.node_id)
                else:
                    root.status = "error"
                    root.set_attribute("outcome", "builder_failed")
                    root.set_attribute("status_code", int(response.status))
                return BuildDispatch(response.status, response=response), reserved_job_id

    def dispatch_build(
        self,
        ex: BuildExchange,
        raw: dict[str, Any],
        *,
        select_builder: Callable[..., NodeHeartbeat | None] | None = None,
        ensure_context: Callable[[str, tuple[str, int]], ProxiedResponse] | None = None,
        record_terminal_metrics: Callable[[dict[str, Any]], None] | None = None,
    ) -> BuildDispatch:
        """Submit one build through the gateway's path (prepared foundations,
        regenerated bases, builder selection): /v1/images/build and image recipes."""
        reserved_job_id = ""
        choose_builder = select_builder or (
            lambda *, image_id="", reserve=False: self.select_builder_node(
                ex, image_id=image_id, reserve=reserve
            )
        )
        sync_context = ensure_context or (
            lambda node_url, reference: self.ensure_node_build_context(ex, node_url, reference)
        )
        record_metrics = record_terminal_metrics or (
            lambda item: self.record_terminal_metrics(ex, item)
        )
        try:
            pressure = self.images.disk_refusal()
            if pressure is not None:
                return BuildDispatch(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    registry_disk_pressure_payload(pressure, action="image builds"),
                    {
                        "Retry-After": str(REGISTRY_DISK_RETRY_AFTER_SECONDS),
                        "X-UCloud-Sandbox-Retryable": "true",
                    },
                )
            body, spec, push, context_reference, prepared_resolution = (
                self._prepare_build_payload(ex, raw)
            )
            result, reserved_job_id = self._dispatch_to_builder(
                ex,
                body=body,
                spec=spec,
                push=push,
                context_reference=context_reference,
                prepared_resolution=prepared_resolution,
                select_builder=choose_builder,
                ensure_context=sync_context,
                record_terminal_metrics=record_metrics,
            )
            return result
        except BaseReleased as exc:
            return BuildDispatch(
                HTTPStatus.CONFLICT,
                {"error": str(exc), "error_code": "base_released"},
            )
        except (json.JSONDecodeError, ValueError) as exc:
            return BuildDispatch(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        except RegistryImageReferenceUnavailable:
            return BuildDispatch(
                HTTPStatus.SERVICE_UNAVAILABLE,
                {"error": "registry image-use state is unavailable", "retryable": True},
                {"Retry-After": "2"},
            )
        except BaseRegenerating as exc:
            return BuildDispatch(
                HTTPStatus.SERVICE_UNAVAILABLE,
                {"error": str(exc), "error_code": "base_regenerating", "retryable": True},
                {"Retry-After": "30", "X-UCloud-Sandbox-Retryable": "true"},
            )
        except RuntimeError as exc:
            return BuildDispatch(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        finally:
            self.dispatch_tracker.release(reserved_job_id)

    def ensure_node_build_context(
        self,
        ex: BuildExchange,
        node_url: str,
        reference: tuple[str, int],
    ) -> ProxiedResponse:
        digest, size = reference
        path = f"/v1/image-contexts/{quote(digest, safe=':')}"
        if size > BUILD_CONTEXT_PROBE_MIN_BYTES:
            probe = ex._proxy_request(node_url, path, method="GET")
            if 200 <= probe.status < 300:
                payload = probe.json()
                if payload.get("digest") == digest and payload.get("size") == size:
                    return probe
            elif probe.status != HTTPStatus.NOT_FOUND:
                return probe

        try:
            with ex.build_context_store.open(digest) as archive:
                return ex._proxy_request(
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
        ex: BuildExchange,
        *,
        warm_image: Callable[..., dict[str, Any]] | None = None,
    ) -> None:
        try:
            body = ex._read_raw_body(max_bytes=ex.max_json_body_bytes)
            raw = json.loads(body.decode("utf-8")) if body else None
            image, count, resources, sandbox_nodes_only, image_id = parse_image_pull_request(raw)
        except (json.JSONDecodeError, ValueError) as exc:
            ex._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
            return

        image, image_error = ex._resolve_request_image_reference(image)
        if image_error is not None:
            ex._write_image_resolution_error(image_error)
            return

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
        warm = warm_image or (
            lambda img, *, count, resources, sandbox_nodes_only, image_id="": (
                self.warm_image_on_ready_nodes(
                    ex,
                    img,
                    count=count,
                    resources=resources,
                    sandbox_nodes_only=sandbox_nodes_only,
                    image_id=image_id,
                )
            )
        )
        result = warm(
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
            ex._write_json(
                {
                    "error": error_message,
                    "image": image,
                    "result": result,
                },
                status=HTTPStatus.SERVICE_UNAVAILABLE,
            )
            return
        ex._write_json(result, status=HTTPStatus.OK)

    def select_builder_node(
        self,
        ex: BuildExchange,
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
                response = ex._proxy_request(
                    heartbeat.node_url or "",
                    f"/v1/images/builds/{quote(image_id, safe='')}",
                    method="GET",
                    timeout_seconds=NODE_RECONCILE_PROXY_TIMEOUT_SECONDS,
                )
                if response.status == HTTPStatus.NOT_FOUND:
                    continue
                if response.status != HTTPStatus.OK:
                    return None
                build = response.json().get("build")
                if not isinstance(build, dict) or build.get("status") not in {
                    "running",
                    "succeeded",
                    "failed",
                }:
                    return None
                if builder_owns_active_build(build):
                    return self.dispatch_tracker.select_and_reserve(
                        [heartbeat], baseline, reserve=reserve, allow_full=True
                    )
        refreshed = []
        for heartbeat in candidates:
            response = ex._proxy_request(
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

    def image_cache_candidates(
        self,
        ex: BuildExchange,
        *,
        resources: ResourceQuantity,
        sandbox_nodes_only: bool,
    ) -> list[NodeHeartbeat]:
        routes = list(self._routing(ex).sandbox_routes_readonly())
        return rank_image_cache_candidates(
            self.fleet.ready_heartbeats(),
            routes,
            resources=resources,
            sandbox_nodes_only=sandbox_nodes_only,
        )

    def nodes_with_image(
        self,
        ex: BuildExchange,
        image: str,
        heartbeats: list[NodeHeartbeat],
        *,
        image_id: str = "",
        use_heartbeat_cache: bool = True,
        probe_uncached: bool = True,
    ) -> set[str]:
        if not image.strip() and not image_id.strip():
            return set()
        node_ids = (
            self.fleet.nodes_with_cached_image(image, heartbeats, image_id=image_id)
            if use_heartbeat_cache
            else set()
        )
        uncached = [
            heartbeat
            for heartbeat in heartbeats
            if not (use_heartbeat_cache and heartbeat.cached_images_known)
        ]
        if not probe_uncached or not uncached:
            return node_ids
        image_keys = requested_image_cache_keys(
            image,
            image_id,
            require_digest=self.registry_refs.requires_digest_identity(image),
        )
        for heartbeat in uncached:
            response = ex._proxy_request(
                heartbeat.node_url or "",
                "/v1/images",
                method="GET",
            )
            if response.status >= 400:
                continue
            raw_images = response.json().get("images")
            if not isinstance(raw_images, list):
                continue
            for record in raw_images:
                if not isinstance(record, dict):
                    continue
                if image_keys.intersection(image_record_cache_keys(record)):
                    node_ids.add(heartbeat.node_id)
                    break
        return node_ids

    def node_has_image(
        self,
        ex: BuildExchange,
        heartbeat: NodeHeartbeat,
        image: str,
        *,
        image_id: str = "",
        use_heartbeat_cache: bool = True,
        nodes_with_image: Callable[..., set[str]] | None = None,
    ) -> bool:
        if not image.strip() and not image_id.strip():
            return False
        image_keys = requested_image_cache_keys(
            image,
            image_id,
            require_digest=self.registry_refs.requires_digest_identity(image),
        )
        if use_heartbeat_cache and heartbeat.cached_images_known:
            return bool(image_keys.intersection(heartbeat.cached_images))
        lookup_nodes = nodes_with_image or (
            lambda img, hbs, *, image_id="", use_heartbeat_cache=True: self.nodes_with_image(
                ex, img, hbs, image_id=image_id, use_heartbeat_cache=use_heartbeat_cache
            )
        )
        return heartbeat.node_id in lookup_nodes(
            image,
            [heartbeat],
            image_id=image_id,
            use_heartbeat_cache=use_heartbeat_cache,
        )

    def ensure_image_on_node(
        self,
        ex: BuildExchange,
        heartbeat: NodeHeartbeat,
        image: str,
        environment_root: str | None = None,
        *,
        node_has_image: Callable[..., bool] | None = None,
        pull_image: Callable[..., ProxiedResponse] | None = None,
    ) -> ProxiedResponse | None:
        node_url = heartbeat.node_url or ""
        has_image = node_has_image or (
            lambda hb, img, *, use_heartbeat_cache=True: self.node_has_image(
                ex, hb, img, use_heartbeat_cache=use_heartbeat_cache
            )
        )
        pull = pull_image or (
            lambda hb, img, *, environment_root=None: self.pull_image_on_node(
                ex, hb, img, environment_root=environment_root
            )
        )
        if not image.strip() or has_image(heartbeat, image):
            return None
        with self.pull_locks.for_node_image(node_url, image):
            if has_image(heartbeat, image, use_heartbeat_cache=False):
                return None
            return pull(heartbeat, image, environment_root=environment_root)

    def warm_image_on_ready_nodes(
        self,
        ex: BuildExchange,
        image: str,
        *,
        count: int,
        resources: ResourceQuantity,
        sandbox_nodes_only: bool,
        image_id: str = "",
        node_has_image: Callable[..., bool] | None = None,
        pull_image: Callable[..., ProxiedResponse] | None = None,
    ) -> dict[str, Any]:
        image = image.strip()
        image_id = image_id.strip()
        requested = max(1, count)
        candidates = self.image_cache_candidates(
            ex,
            resources=resources,
            sandbox_nodes_only=sandbox_nodes_only,
        )
        has_image = node_has_image or (
            lambda hb, img, *, image_id="": self.node_has_image(ex, hb, img, image_id=image_id)
        )
        pull = pull_image or (
            lambda hb, img, *, image_id="": self.pull_image_on_node(ex, hb, img, image_id=image_id)
        )
        cache_hits: list[dict[str, Any]] = []
        pulled: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []
        selected_image: dict[str, Any] | None = None
        for heartbeat in candidates:
            if len(cache_hits) + len(pulled) >= requested:
                break
            if has_image(heartbeat, image, image_id=image_id):
                hit = {
                    "node": node_metadata(heartbeat),
                    "image": {
                        "id": image_id or image_id_from_tag(image),
                        "tag": image,
                    },
                }
                cache_hits.append(hit)
                selected_image = selected_image or hit["image"]
                continue
            response = pull(heartbeat, image, image_id=image_id)
            payload = response.json()
            raw_image = payload.get("image")
            image_record = (
                dict(raw_image)
                if isinstance(raw_image, dict)
                else {"id": image_id or image_id_from_tag(image), "tag": image}
            )
            item = {
                "node": node_metadata(heartbeat),
                "status": int(response.status),
                "image": image_record,
            }
            if 200 <= response.status < 300:
                pulled.append(item)
                selected_image = selected_image or image_record
            else:
                item["error"] = payload.get("error") or payload
                failed.append(item)
        ready = len(cache_hits) + len(pulled)
        return {
            "image": selected_image
            or {"id": image_id or image_id_from_tag(image), "tag": image},
            "image_ref": image,
            "requested": requested,
            "ready": ready,
            "cache_hits": cache_hits,
            "pulled": pulled,
            "failed": failed,
        }

    def pull_image_on_node(
        self,
        ex: BuildExchange,
        heartbeat: NodeHeartbeat,
        image: str,
        *,
        image_id: str = "",
        environment_root: str | None = None,
        dispatched_root: Callable[[str], str | None] | None = None,
    ) -> ProxiedResponse:
        payload: dict[str, Any] = {"image": image}
        if image_id:
            payload["id"] = image_id
        resolve_root = dispatched_root or ex._dispatched_root
        environment_root = environment_root or resolve_root(image)
        if environment_root:
            payload["environment_root"] = environment_root
        response: ProxiedResponse | None = None
        for attempt in range(IMAGE_PULL_RETRY_ATTEMPTS):
            response = ex._proxy_request(
                heartbeat.node_url or "",
                "/v1/images/pull",
                method="POST",
                body=json.dumps(payload).encode("utf-8"),
                timeout_seconds=IMAGE_PULL_PROXY_TIMEOUT_SECONDS,
            )
            if not retryable_image_pull_payload(response.status, response.json()):
                if 200 <= response.status < 300:
                    self.images.invalidate_inventory()
                return response
            if attempt + 1 < IMAGE_PULL_RETRY_ATTEMPTS:
                time.sleep(IMAGE_PULL_RETRY_BASE_DELAY_SECONDS * (2**attempt))
        assert response is not None
        if 200 <= response.status < 300:
            self.images.invalidate_inventory()
        return response
