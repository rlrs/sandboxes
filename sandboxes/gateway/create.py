"""Power-of-k create placement (C4.3 phase 1, docs/architecture.md).

A create samples k capable workers from the shared heartbeats, plus incoming
migrations' reservations, and charges this process's in-flight overlay. It
writes the route intent and lets the worker's admission decide: no fleet route
scan and no capacity transaction. A definite reject moves the intent to the
next candidate. An ambiguous answer keeps it, so a retry replays the same
incarnation on the same worker.
"""

from __future__ import annotations

from dataclasses import replace
from http import HTTPStatus
import json
import random
from typing import Any
from uuid import uuid4

from ..admission import ADMISSION_WAIT_HEADER
from ..control_state import ControlStateStore, detached_heartbeat
from ..metrics import MetricsStore, record_sandbox_scheduled
from ..models import NodeHeartbeat, ResourceQuantity, sandbox_route_state_from_observation, utc_now
from ..placement_choice import (
    DEFAULT_K, FleetView, InflightOverlay, PlacementRequest, PowerOfKChooser, SandboxIncarnation,
    node_fits,
)
from ..routing import (
    PendingSandboxDemand, RoutingStore, SandboxGroup, SandboxRoute, SandboxRouteAllocation,
    SandboxRouteConflictError,
)
from ..sandbox import SandboxSpec, sandbox_spec_fingerprint, sandbox_specs_match
from ..telemetry import Telemetry
from ..worker_receipts import (
    route_with_sandbox_record, sandbox_create_request_body, sandbox_record_matches_route,
)
from .node_rpc import ProxiedResponse
from .placement import sandbox_required_capabilities
from .registry_refs import RegistryImageReferenceUnavailable, RegistryReferences
from .state import (
    GatewayError,
    GatewayResponse,
    PlacementWait,
    create_in_progress_error,
    image_import_error,
    image_resolution_error,
    route_worker_unreachable_error,
)

# Creation includes quota allocation, rootfs preparation, networking, and
# runsc startup. Those idempotent lifecycle operations can legitimately queue
# behind other creates on a dense direct node.
SANDBOX_CREATE_PROXY_TIMEOUT_SECONDS = 10 * 60
SANDBOX_CREATE_BUSY_RETRY_AFTER_SECONDS = 2
# A candidate with another behind it waits this long for a startup slot and
# memory before rejecting; the last candidate waits the node's full time, so
# a busy fleet does not turn all k away at once.
SHORT_ADMISSION_WAIT_SECONDS = 1.0
# Rounds of k candidates; a second round resamples without the first.
CREATE_ROUNDS = 2


class SandboxShapeUnschedulableError(ValueError):
    def __init__(
        self,
        requested: ResourceQuantity,
        maximum: ResourceQuantity,
    ) -> None:
        super().__init__("sandbox resources exceed the schedulable node shape")
        self.requested = requested
        self.maximum = maximum


class CreatePlacement:
    """One overlay and chooser per process, shared by every request thread.

    ``api_processes`` counts the processes placing creates on this fleet.
    """

    def __init__(
        self, routing_store: RoutingStore, heartbeats: ControlStateStore, *,
        heartbeat_ttl_seconds: int, registry_refs: RegistryReferences,
        metrics_store: MetricsStore | None, telemetry: Telemetry,
        target_creates_per_node: int, api_processes: int, k: int = DEFAULT_K,
        rng: random.Random | None = None,
    ) -> None:
        self.routing_store, self.heartbeats = routing_store, heartbeats
        self.heartbeat_ttl_seconds, self.registry_refs = heartbeat_ttl_seconds, registry_refs
        self.metrics_store, self.telemetry = metrics_store, telemetry
        self.overlay = InflightOverlay()
        self.chooser = PowerOfKChooser(
            self.overlay, rng=rng or random.Random(), k=k,
            target_creates_per_node=target_creates_per_node, api_processes=api_processes,
        )

    def view(self) -> FleetView:
        return FleetView.ready(
            self.heartbeats.load_heartbeats(shared=True).values(), now=utc_now(),
            ttl_seconds=self.heartbeat_ttl_seconds,
        )

    def create(
        self,
        state: Any,
        spec: SandboxSpec,
        root: Any,
        *,
        headers: Any = None,
        excluded_job_ids: tuple[str, ...] = (),
        last_failure_reason: str = "",
    ) -> GatewayResponse:
        spec_dict = spec.to_dict()
        request = PlacementRequest(
            spec.requested_resources(), capabilities=sandbox_required_capabilities(spec_dict),
            image=spec.image, spec=spec_dict,
        )
        spec_hash = sandbox_spec_fingerprint(spec)
        excluded, reason, rejections = set(excluded_job_ids), last_failure_reason, 0
        route: SandboxRoute | None = None
        pending: PendingSandboxDemand | None = None
        root.set_attribute("sandbox.placement.mode", "power_of_k")
        holds: list[tuple[str, Any]] = []  # This choice's provisional overlay charge.

        def release_hold():
            while holds:
                self.overlay.release(*holds.pop())

        try:
            for _round in range(CREATE_ROUNDS):
                with self.telemetry.span("gateway.sandbox_select_node", attributes={
                    "container.image.name": spec.image,
                }) as span:
                    view = self.view()  # I/O, outside the planning lock.
                    with self.chooser.planning:
                        candidates = self.chooser.choose(
                            view, replace(request, excluded_job_ids=frozenset(excluded)),
                        )
                        if candidates:
                            holds.append((candidates[0].job_id, self.overlay.hold(candidates[0], request)))
                    span.set_attribute("candidate_count", len(candidates))
                if not candidates:
                    break
                for index, shared in enumerate(candidates):
                    excluded.add(shared.job_id)
                    if index:
                        # Fit when chosen, but concurrent creates may have filled it since.
                        with self.chooser.planning:
                            if not node_fits(shared, request.resources,
                                             [*view.routes.routes_for(shared), *self.overlay.records(shared)],
                                             dedicated=spec.resource_class == "dedicated",
                                             gpu=spec.gpu):
                                continue
                            holds.append((shared.job_id, self.overlay.hold(shared, request)))
                    heartbeat = detached_heartbeat(shared)
                    allocation = SandboxRouteAllocation(
                        sandbox_id=spec.id, node_id=heartbeat.node_id, job_id=heartbeat.job_id,
                        node_url=heartbeat.node_url or "", resources=request.resources,
                        spec=dict(spec_dict), node_epoch=heartbeat.node_epoch,
                        activity_epoch=heartbeat.activity_epoch,
                    )
                    operation_id = f"create-{uuid4().hex}"
                    if route is None:
                        try:
                            route, pending = self.routing_store.reserve_create_intent(
                                allocation, spec_hash=spec_hash, create_operation_id=operation_id,
                            )
                        except SandboxRouteConflictError as exc:
                            root.status = "error"
                            root.set_attribute("outcome", "concurrent_spec_conflict")
                            raise GatewayError(
                                HTTPStatus.CONFLICT,
                                f"sandbox already exists with different spec: {spec.id}",
                            ) from exc
                        if route.create_operation_id != operation_id:
                            root.set_attribute("outcome", "concurrent_route_won")
                            return retry_sandbox_create_on_assigned_node(
                                state, route, spec, headers=headers,
                            )
                        self._ensure_reference(spec, route)
                        root.set_attribute("reserved_route", True)
                    else:
                        moved = self.routing_store.retarget_create_intent(
                            route, allocation, create_operation_id=operation_id,
                        )
                        if moved is None:
                            root.status = "error"
                            root.set_attribute("outcome", "route_changed_during_reselect")
                            raise create_in_progress_error(spec.id)
                        route, previous = moved, route
                        try:
                            self._ensure_reference(spec, route)
                        finally:
                            self.registry_refs.release_route_reference(previous)
                    self.overlay.reserve(shared, sandbox_incarnation(route), request)
                    release_hold()
                    result = self._attempt(
                        state, spec, route, heartbeat, pending, root,
                        headers=headers, last=index == len(candidates) - 1,
                    )
                    if isinstance(result, GatewayResponse):
                        return result
                    self.overlay.release(route.job_id, sandbox_incarnation(route))
                    reason, rejections = result, rejections + 1
                    root.set_attribute("rejected_jobs", rejections)
        finally:
            release_hold()  # Early returns and every rejected round.
        demand_fence: dict[str, Any] = {}
        if route is not None:
            removed = self.routing_store.delete_sandbox_if_current(
                spec.id, generation=route.generation, create_operation_id=route.create_operation_id,
            )
            if removed is None:
                root.status = "error"
                root.set_attribute("outcome", "route_changed_during_reselect")
                raise create_in_progress_error(spec.id)
            self.registry_refs.release_route_reference(removed)
            demand_fence = {"generation": route.generation, "operation_id": route.create_operation_id,
                            "spec_hash": route.spec_hash}
        _pending, demand = self.routing_store.upsert_pending_with_demand(
            spec.id, request.resources, failure_reason=reason,
            resource_class=spec.resource_class, gpu=spec.gpu, **demand_fence,
        )
        root.status = "deferred"
        root.set_attribute("outcome", "queued_no_ready_node" if route is None else "rejected_by_all")
        root.set_attribute("pending_resources", demand.pending_resources.to_dict())
        raise GatewayError(
            HTTPStatus.SERVICE_UNAVAILABLE,
            "no ready node has resources for sandbox request",
            error_code=reason or "no_ready_node",
            payload={
                "pending_resources": demand.pending_resources.to_dict(),
                "oldest_pending_seconds": demand.oldest_pending_seconds,
            },
            retryable=True,
            retry_after=SANDBOX_CREATE_BUSY_RETRY_AFTER_SECONDS,
        )

    def _attempt(
        self,
        state: Any,
        spec: SandboxSpec,
        route: SandboxRoute,
        heartbeat: NodeHeartbeat,
        pending: PendingSandboxDemand | None,
        root: Any,
        *,
        headers: Any = None,
        last: bool,
    ) -> GatewayResponse | str:
        """Dispatch to one candidate: a definite reject's reason, else a GatewayResponse."""

        with self.telemetry.span("gateway.sandbox_ensure_image", attributes={
            "node.id": heartbeat.node_id, "container.image.name": spec.image,
        }) as span:
            image_response = state.ensure_image_for_create(heartbeat, spec.image, spec.environment_root)
            span.set_attribute("pulled", image_response is not None)
            if image_response is not None:
                span.set_attribute("status_code", int(image_response.status))
        if image_response is not None:
            if image_response.json().get("error_code") == "image_warmup_pending":
                # Retain the assigned generation while its pull continues.
                root.set_attribute("outcome", "image_warmup_pending")
                return GatewayResponse.from_proxied(image_response)
            if image_response.status >= 400:
                rejected = image_check_rejection_reason(image_response)
                if rejected is not None:
                    return rejected  # No create was dispatched.
                self._abandon(spec, route, f"image_pull_http_{image_response.status}")
                root.status = "error"
                root.set_attribute("outcome", "image_pull_failed")
                raise GatewayError(
                    HTTPStatus.BAD_GATEWAY,
                    "image is not available on selected sandbox node; pull failed. "
                    "For gateway-managed images, resubmit the build by image id "
                    "before creating sandboxes.",
                    payload={"pull": image_response.json()},
                )
        wait = None if last else SHORT_ADMISSION_WAIT_SECONDS
        create_headers: dict[str, str] = {}
        if wait is not None:
            create_headers[ADMISSION_WAIT_HEADER] = f"{wait:g}"
        if route.node_epoch:
            create_headers["X-UCloud-Expected-Node-Epoch"] = route.node_epoch
        with self.telemetry.span("gateway.sandbox_proxy_create", attributes={
            "node.id": heartbeat.node_id, "admission_wait_seconds": wait or 0.0,
        }) as span:
            response = state.proxy_request(
                heartbeat.node_url or "", "/v1/sandboxes", method="POST",
                body=sandbox_create_request_body(spec, route),
                timeout_seconds=SANDBOX_CREATE_PROXY_TIMEOUT_SECONDS,
                forwarded_headers=headers,
                extra_headers=create_headers or None,
            )
            span.set_attribute("status_code", int(response.status))
            payload = response.json()
            if isinstance(payload.get("timings"), dict):
                span.add_event("node.timings", payload["timings"])
        if is_duplicate_sandbox_response(response, spec.id):
            existing_resp = send_existing_sandbox_response(
                state, route, spec, status=HTTPStatus.CREATED, pending=pending,
            )
            if existing_resp is not None:
                root.set_attribute("outcome", "recovered_duplicate")
                return existing_resp
        if 200 <= response.status < 300:
            record = payload.get("sandbox")
            if not isinstance(record, dict) or not sandbox_record_matches_route(record, route, spec):
                root.status = "error"
                root.set_attribute("outcome", "invalid_create_confirmation")
                raise GatewayError(
                    HTTPStatus.BAD_GATEWAY,
                    "node create response did not confirm the assigned sandbox generation and spec hash",
                    retryable=True,
                )
            confirmed = state.confirm_sandbox_observation(
                route_with_sandbox_record(route, record), self.routing_store.confirm_create,
            )
            record_sandbox_scheduled(
                self.metrics_store, sandbox_id=spec.id, route=confirmed,
                resources=spec.requested_resources(), pending=pending,
            )
            self.registry_refs.record_image_used(spec.image)
            root.set_attribute("outcome", "scheduled")
            root.set_attribute("node_id", heartbeat.node_id)
            from .sandbox_proxy import gateway_route_hint_headers
            return GatewayResponse.from_proxied(
                response, extra_headers=gateway_route_hint_headers(headers, confirmed),
            )
        rejected = node_create_rejection_reason(response)
        if rejected is not None:
            return rejected
        root.status = "error"
        root.set_attribute("outcome", "node_create_failed")
        root.set_attribute("status_code", int(response.status))
        if node_create_may_still_be_running(response):
            root.set_attribute("kept_durable_route", True)
        else:
            self.overlay.release(route.job_id, sandbox_incarnation(route))
            removed = self.routing_store.delete_sandbox_if_current(
                spec.id, generation=route.generation, create_operation_id=route.create_operation_id,
            )
            if removed is not None:
                self.registry_refs.release_route_reference(removed)
        return GatewayResponse.from_proxied(response)

    def _ensure_reference(self, spec: SandboxSpec, route: SandboxRoute) -> None:
        try:
            self.registry_refs.ensure_route_reference(route, touch=True)
        except RegistryImageReferenceUnavailable:
            # Nothing was dispatched for this incarnation: fail closed and
            # keep the demand. A retry allocates a new route incarnation.
            self._abandon(spec, route, "registry_lease_unavailable")
            raise

    def _abandon(self, spec: SandboxSpec, route: SandboxRoute, reason: str) -> SandboxRoute | None:
        self.overlay.release(route.job_id, sandbox_incarnation(route))
        removed = self.routing_store.delete_sandbox_if_current(
            spec.id, generation=route.generation, create_operation_id=route.create_operation_id,
        )
        if removed is not None:
            self.registry_refs.release_route_reference(removed)
            self.routing_store.upsert_pending(
                spec.id, spec.requested_resources(), generation=route.generation,
                operation_id=route.create_operation_id, spec_hash=route.spec_hash,
                failure_reason=reason, resource_class=spec.resource_class, gpu=spec.gpu,
            )
        return removed


def sandbox_incarnation(route: SandboxRoute) -> SandboxIncarnation:
    return SandboxIncarnation(
        route.sandbox_id, route.generation, route.spec_hash, route.create_operation_id,
    )


def is_duplicate_sandbox_response(response: ProxiedResponse, sandbox_id: str) -> bool:
    if response.status not in {HTTPStatus.BAD_REQUEST, HTTPStatus.CONFLICT}:
        return False
    error_message = str(response.json().get("error") or "").lower()
    return "already exists" in error_message and sandbox_id.lower() in error_message


def node_create_may_still_be_running(response: ProxiedResponse) -> bool:
    if response.transport_error_kind == "dns":
        # DNS lookup failed before an HTTP connection could be established, so
        # the node cannot have received or persisted this create operation.
        return False
    return response.status in {408, 425, 429, 500, 502, 503, 504}


def node_create_rejection_reason(response: ProxiedResponse) -> str | None:
    if response.status != HTTPStatus.SERVICE_UNAVAILABLE:
        return None
    payload = response.json()
    error_code = str(payload.get("error_code") or "")
    if error_code in {
        "node_admission_closed",
        "node_active_admission_deferred",
    }:
        return error_code
    return None


def image_check_rejection_reason(response: ProxiedResponse) -> str | None:
    """The image check runs before any create is dispatched, so a refusal there,
    explicit or retryable (the worker unreachable, timed out, busy), moves the
    create to another worker or back to pending. Other errors fail it."""

    reason = node_create_rejection_reason(response)
    if reason is not None:
        return reason
    payload = response.json()
    if response.status >= HTTPStatus.INTERNAL_SERVER_ERROR and payload.get("retryable") is True:
        return str(payload.get("error_code") or payload.get("code") or f"image_pull_http_{response.status}")
    return None


def _placement_headers(headers: Any) -> dict[str, str]:
    if not headers:
        return {}
    return {
        key: headers[key]
        for key in (
            "X-UCloud-Image-Reference-Kind",
            "X-UCloud-Request-Timeout-Seconds",
            "traceparent",
            "tracestate",
        )
        if key in headers
    }


def _shape_unschedulable_error(exc: SandboxShapeUnschedulableError) -> GatewayError:
    return GatewayError(
        HTTPStatus.UNPROCESSABLE_ENTITY,
        str(exc),
        error_code="sandbox_shape_unschedulable",
        payload={
            "requested_resources": exc.requested.to_dict(),
            "maximum_resources": exc.maximum.to_dict(),
        },
        retryable=False,
    )


def _gpu_target_uses_environment_roots(state: Any, spec: SandboxSpec) -> bool:
    if spec.gpu is None or spec.environment_root is not None or spec.toolkits:
        return True
    from ..capabilities import ENVIRONMENT_ROOT_CAPABILITY, GPU_CAPABILITY, has_capability

    heartbeats = state.services.heartbeats.store.load_heartbeats()
    now = utc_now()
    ttl = state.services.heartbeats.heartbeat_ttl_seconds
    return any(
        hb.is_fresh(now, ttl)
        and has_capability(hb.capabilities, GPU_CAPABILITY)
        and has_capability(hb.capabilities, ENVIRONMENT_ROOT_CAPABILITY)
        for hb in heartbeats.values()
    )


def _compose_toolkits(state: Any, spec: SandboxSpec, root: Any) -> SandboxSpec:
    from .toolkits import ToolkitError

    composer = state.toolkit_composer
    if composer is None:
        raise GatewayError(
            HTTPStatus.BAD_REQUEST,
            "toolkits are not available on this deployment",
            error_code="toolkits_unavailable",
        )
    try:
        pinned = composer.pin(spec.toolkits)
        image_root = spec.environment_root or state.services.registry_refs.dependency_resolver.root(spec.image)
        if image_root is None:
            raise ToolkitError("toolkits need an image with a signed environment")
        composed = composer.compose(image_root, pinned)
    except ToolkitError as exc:
        root.set_attribute("outcome", "toolkit_refused")
        raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc), error_code="toolkit_refused") from exc
    except Exception as exc:  # noqa: BLE001
        root.set_attribute("outcome", "toolkit_composition_unavailable")
        raise GatewayError(
            HTTPStatus.SERVICE_UNAVAILABLE,
            f"toolkit composition is unavailable: {exc}",
            error_code="toolkit_composition_unavailable",
            retryable=True,
            retry_after=1,
        ) from exc
    root.set_attribute("environment_root", composed)
    return replace(spec, toolkits=pinned, environment_root=composed)


def resolve_create_spec(state: Any, spec: SandboxSpec, root: Any, *, headers: Any = None) -> SandboxSpec:
    if not _gpu_target_uses_environment_roots(state, spec):
        return spec
    if state.image_recipes is not None and state.image_recipes.has(spec.image):
        status = state.recipe_ensurer().ensure([spec.image])[spec.image]
        root.set_attribute("image_recipe_state", status["state"])
        if status["state"] != "ready":
            root.status = "error"
            root.set_attribute("outcome", "image_recipe_" + status["state"])
            if status["state"] == "failed":
                raise GatewayError(
                    HTTPStatus.CONFLICT,
                    f"image {spec.image} failed to build: {status.get('error')}",
                    error_code="image_build_failed",
                    payload={"image_id": status.get("image_id")},
                )
            raise GatewayError(
                HTTPStatus.SERVICE_UNAVAILABLE,
                f"image {spec.image} is being built ({status['state']})",
                error_code="image_building",
                payload={"image_id": status.get("image_id")},
                retryable=True,
                retry_after=15,
            )
        spec = replace(spec, image=status["reference"])
    with state.telemetry.span(
        "gateway.sandbox_resolve_image",
        attributes={"container.image.name": spec.image},
    ) as span:
        resolved_image, image_error = state.resolve_request_image_reference(spec.image, headers=headers)
        span.set_attribute("resolved_image", resolved_image)
        if image_error is not None:
            span.status = "error"
            root.status = "error"
            root.set_attribute("outcome", "image_reference_unavailable")
            raise image_resolution_error(image_error)
        if resolved_image != spec.image:
            spec = replace(spec, image=resolved_image)
            root.set_attribute("resolved_image", resolved_image)
    imported_image, import_error = state.external_image_import(spec.image, wait=True)
    if import_error is not None:
        root.set_attribute("outcome", str(import_error.get("error_code")))
        raise image_import_error(import_error)
    if imported_image != spec.image:
        spec = replace(spec, image=imported_image)
        root.set_attribute("imported_image", imported_image)
    if state.dispatch_environment_roots and spec.environment_root is None:
        dispatched = state.services.registry_refs.dependency_resolver.root(spec.image)
        if dispatched is not None:
            spec = replace(spec, environment_root=dispatched)
            root.set_attribute("environment_root", dispatched)
    if spec.toolkits:
        spec = _compose_toolkits(state, spec, root)
    return spec


def send_existing_sandbox_response(
    state: Any,
    route: SandboxRoute,
    spec: SandboxSpec,
    *,
    status: HTTPStatus,
    pending: PendingSandboxDemand | None = None,
) -> GatewayResponse | None:
    if not state.route_worker_is_fresh(route):
        return None
    record = state.sandbox_record_on_node(route.node_url, spec.id)
    if (
        record is None
        or not sandbox_record_matches_route(record, route, spec)
        or sandbox_route_state_from_observation(record.get("state")) is None
    ):
        return None
    confirmed = state.confirm_sandbox_observation(route_with_sandbox_record(route, record))
    state.services.registry_refs.ensure_route_reference(confirmed, touch=True)
    if pending is not None:
        record_sandbox_scheduled(
            state.metrics_store,
            sandbox_id=spec.id,
            route=confirmed,
            resources=spec.requested_resources(),
            pending=pending,
        )
    state.services.registry_refs.record_image_used(spec.image)
    return GatewayResponse.json({"sandbox": record, "recovered": True}, status=status)


def retry_sandbox_create_on_assigned_node(
    state: Any,
    route: SandboxRoute,
    spec: SandboxSpec,
    *,
    headers: Any = None,
) -> GatewayResponse:
    if route.spec_hash != sandbox_spec_fingerprint(spec):
        raise GatewayError(
            HTTPStatus.CONFLICT, f"sandbox already exists with different spec: {spec.id}",
        )
    if not state.route_worker_is_fresh(route, pull=True):
        raise route_worker_unreachable_error(route)
    state.services.registry_refs.ensure_route_reference(route, touch=True)
    heartbeat = state.heartbeat_for_route(job_id=route.job_id)
    if heartbeat is None:
        raise route_worker_unreachable_error(route)
    image_response = state.ensure_image_for_create(heartbeat, spec.image, spec.environment_root)
    if image_response is not None and image_response.status >= 400:
        return GatewayResponse.from_proxied(image_response)
    response = state.proxy_request(
        route.node_url,
        "/v1/sandboxes",
        method="POST",
        body=sandbox_create_request_body(spec, route),
        timeout_seconds=SANDBOX_CREATE_PROXY_TIMEOUT_SECONDS,
        forwarded_headers=headers,
    )
    payload = response.json()
    record = payload.get("sandbox")
    if 200 <= response.status < 300:
        if not isinstance(record, dict) or not sandbox_record_matches_route(record, route, spec):
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY,
                "node create response did not confirm the assigned sandbox generation and spec hash",
                retryable=True,
            )
        stored = state.confirm_sandbox_observation(route_with_sandbox_record(route, record))
        state.services.registry_refs.ensure_route_reference(stored, touch=True)
        state.services.registry_refs.record_image_used(spec.image)
        return GatewayResponse.json({"sandbox": record, "recovered": True}, status=HTTPStatus.OK)
    if is_duplicate_sandbox_response(response, spec.id):
        existing_resp = send_existing_sandbox_response(state, route, spec, status=HTTPStatus.OK)
        if existing_resp is not None:
            return existing_resp
    rejection_reason = node_create_rejection_reason(response)
    if rejection_reason is not None:
        removed = state.routing_store.delete_sandbox_if_current(
            spec.id, generation=route.generation, create_operation_id=route.create_operation_id,
        )
        if removed is not None:
            state.services.registry_refs.release_route_reference(removed)
            state.routing_store.upsert_pending(
                spec.id,
                spec.requested_resources(),
                generation=route.generation,
                operation_id=route.create_operation_id,
                spec_hash=route.spec_hash,
                failure_reason=rejection_reason,
            )
            return create_sandbox_locked(
                state,
                spec,
                headers=headers,
                excluded_job_ids=(route.job_id,),
                last_failure_reason=rejection_reason,
                image_resolved=True,
            )
    return GatewayResponse.from_proxied(response)


def create_sandbox_locked(
    state: Any,
    spec: SandboxSpec,
    *,
    headers: Any = None,
    excluded_job_ids: tuple[str, ...] = (),
    last_failure_reason: str = "",
    image_resolved: bool = False,
) -> GatewayResponse:
    requested = spec.requested_resources()
    with state.telemetry.span(
        "gateway.sandbox_create",
        attributes={
            "sandbox.id": spec.id,
            "container.image.name": spec.image,
            "sandbox.request.vcpu": requested.vcpu,
            "sandbox.request.memory_mb": requested.memory_mb,
            "sandbox.request.disk_mb": requested.disk_mb,
            "sandbox.placement.excluded_jobs": len(excluded_job_ids),
        },
    ) as root:
        if not image_resolved:
            spec = resolve_create_spec(state, spec, root, headers=headers)
        with state.telemetry.span("gateway.sandbox_existing_route_check") as span:
            existing = state.routing_store.get_sandbox_readonly(spec.id)
            span.set_attribute("existing_route", existing is not None)
            if existing is not None:
                if existing.spec and spec.environment_root != existing.spec.get("environment_root"):
                    spec = replace(spec, environment_root=existing.spec.get("environment_root"))
                pinned_toolkits = tuple(existing.spec.get("toolkits") or ()) if existing.spec else ()
                if spec.toolkits and [ref.split("@")[0] for ref in pinned_toolkits] == [
                    ref.split("@")[0] for ref in spec.toolkits
                ]:
                    spec = replace(spec, toolkits=pinned_toolkits)
                requested_hash = sandbox_spec_fingerprint(spec)
                existing_spec_matches = True
                if existing.spec:
                    try:
                        existing_spec_matches = sandbox_specs_match(
                            SandboxSpec.from_dict(existing.spec), spec,
                        )
                    except (TypeError, ValueError):
                        existing_spec_matches = False
                if (existing.spec_hash and existing.spec_hash != requested_hash) or not existing_spec_matches:
                    root.status = "error"
                    root.set_attribute("outcome", "generation_spec_conflict")
                    raise GatewayError(
                        HTTPStatus.CONFLICT,
                        f"sandbox already exists with different spec: {spec.id}",
                    )
                existing_resp = send_existing_sandbox_response(
                    state, existing, spec, status=HTTPStatus.OK,
                )
                if existing_resp is not None:
                    root.set_attribute("outcome", "recovered_existing")
                    return existing_resp
                if existing.spec_hash == requested_hash and existing.state.lower() in {"creating", "unknown"}:
                    root.set_attribute("outcome", "retry_same_generation")
                    return retry_sandbox_create_on_assigned_node(state, existing, spec, headers=headers)
                root.status = "error"
                root.set_attribute("outcome", "route_pending")
                raise create_in_progress_error(spec.id)
        return state.services.creates.create(
            state, spec, root, headers=headers,
            excluded_job_ids=excluded_job_ids, last_failure_reason=last_failure_reason,
        )


def create_sandbox_request(
    state: Any,
    body: bytes,
    *,
    headers: Any = None,
    placement_worker: bool = False,
) -> GatewayResponse | PlacementWait:
    with state.startup_request_admission(creating=True):
        try:
            raw = json.loads(body.decode("utf-8")) if body else None
            if not isinstance(raw, dict):
                raise ValueError("sandbox payload must be a JSON object")
            spec = SandboxSpec.from_dict(raw)
            if spec.environment_root is not None:
                raise ValueError("environment_root is set by the gateway, not by clients")
            spec.validate()
            requested = spec.requested_resources()
            if not requested.fits_within(state.max_sandbox_resources):
                raise SandboxShapeUnschedulableError(requested, state.max_sandbox_resources)
        except SandboxShapeUnschedulableError as exc:
            raise _shape_unschedulable_error(exc) from exc
        except (json.JSONDecodeError, ValueError) as exc:
            raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
        if not placement_worker and state.placement_queue is not None:
            return PlacementWait("create", spec.id, "/v1/sandboxes", _placement_headers(headers), body)
        return create_sandbox_locked(state, spec, headers=headers)


def create_sandbox_group_request(
    state: Any,
    body: bytes,
    *,
    headers: Any = None,
    placement_worker: bool = False,
) -> GatewayResponse | PlacementWait:
    from .groups import GROUP_PATH, parse_group_request

    try:
        group_request = parse_group_request(json.loads(body.decode("utf-8")) if body else None)
        requested = group_request.member().requested_resources()
        if not requested.fits_within(state.max_sandbox_resources):
            raise SandboxShapeUnschedulableError(requested, state.max_sandbox_resources)
    except SandboxShapeUnschedulableError as exc:
        raise _shape_unschedulable_error(exc) from exc
    except (json.JSONDecodeError, TypeError, ValueError) as exc:
        raise GatewayError(HTTPStatus.BAD_REQUEST, str(exc)) from exc
    if not placement_worker and state.placement_queue is not None:
        return PlacementWait("group", group_request.group_id, GROUP_PATH, _placement_headers(headers), body)
    limiter = state.sandbox_create_limiter
    weight = min(group_request.count, limiter.capacity) if limiter is not None else 1
    with state.startup_request_admission(creating=True, weight=weight):
        with state.telemetry.span("gateway.sandbox_group_create", attributes={
            "sandbox.group.id": group_request.group_id, "sandbox.group.count": group_request.count,
        }) as root:
            group = state.routing_store.sandbox_group(group_request.group_id)
            if group is None:
                spec = resolve_create_spec(state, group_request.member(), root, headers=headers)
                template = {key: value for key, value in spec.to_dict().items() if key != "id"}
                group = state.routing_store.ensure_sandbox_group(SandboxGroup(
                    group_request.group_id, group_request.request_hash, template, group_request.count,
                ))
            if group.request_hash != group_request.request_hash or group.state != "active":
                root.status = "error"
                raise GatewayError(
                    HTTPStatus.CONFLICT,
                    f"sandbox group {group_request.group_id} "
                    + ("exists with a different request" if group.state == "active" else "was deleted"),
                    error_code="sandbox_group_conflict" if group.state == "active" else "sandbox_group_deleted",
                    retryable=False,
                )
            status, payload, resp_headers = state.services.groups.create(
                state, group, group_request.policy, root,
            )
            return GatewayResponse.json(payload, status=status, headers=resp_headers)
