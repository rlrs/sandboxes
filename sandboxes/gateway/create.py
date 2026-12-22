"""Power-of-k create placement (C4.3 phase 1, docs/architecture.md).

A create samples k capable workers from the shared heartbeats, plus incoming
migrations' reservations, and charges this process's in-flight overlay. It
writes the route intent and lets the worker's admission decide: no fleet route
scan and no capacity transaction. A definite reject moves the intent to the
next candidate. An ambiguous answer keeps it, so a retry replays the same
incarnation on the same worker.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from dataclasses import dataclass, replace
from http import HTTPStatus
import json
import random
from typing import Any, Literal
from uuid import uuid4

from ..admission import ADMISSION_WAIT_HEADER
from ..control_state import ControlStateStore, detached_heartbeat
from ..metrics import MetricsStore, record_sandbox_scheduled
from ..models import NodeHeartbeat, ResourceQuantity, SandboxDemand, utc_now
from ..placement_choice import (
    DEFAULT_K, FleetView, InflightOverlay, PlacementRequest, PowerOfKChooser, SandboxIncarnation,
    node_fits,
)
from ..routing import (
    CreateIntent, PendingSandboxDemand, RoutingStore, SandboxGroup, SandboxRoute, SandboxRouteAllocation,
)
from ..sandbox import SandboxSpec, sandbox_spec_fingerprint, sandbox_specs_match
from ..telemetry import Telemetry
from ..worker_receipts import matching_sandbox_route, record_generation, sandbox_create_request_body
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


@dataclass(eq=False)
class CreateMember:
    spec: SandboxSpec
    route: SandboxRoute | None = None
    pending: PendingSandboxDemand | None = None
    replay: bool = False  # A previous POST may have reached this worker.

    @property
    def id(self) -> str:
        return self.spec.id

    def intent(self, node: NodeHeartbeat) -> CreateIntent:
        allocation = SandboxRouteAllocation(
            sandbox_id=self.id, node_id=node.node_id, job_id=node.job_id, node_url=node.node_url or "",
            resources=self.spec.requested_resources(), spec=self.spec.to_dict(),
            node_epoch=node.node_epoch, activity_epoch=node.activity_epoch,
        )
        return CreateIntent(allocation, sandbox_spec_fingerprint(self.spec), f"create-{uuid4().hex}", self.route)


@dataclass(frozen=True)
class Created:
    route: SandboxRoute
    record: dict[str, Any]
    response: ProxiedResponse | None = None  # Absent on recovery by GET.


@dataclass(frozen=True)
class CreateFailure:
    kind: Literal["rejected", "pending", "invalid", "failed", "image_failed"]
    response: ProxiedResponse
    reason: str = ""


def placement_request(spec: SandboxSpec) -> PlacementRequest:
    raw = spec.to_dict()
    return PlacementRequest(
        spec.requested_resources(), capabilities=sandbox_required_capabilities(raw), image=spec.image, spec=raw,
    )


def _receipt(member: CreateMember, record: Any, response: ProxiedResponse | None = None) -> Created | None:
    route = matching_sandbox_route(record, member.route, member.spec)
    return Created(route, record, response) if route else None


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

    def assign(
        self, members: list[CreateMember], node: NodeHeartbeat, request: PlacementRequest, *, group_id: str = "",
    ) -> list[CreateMember]:
        """Only charge and dispatch intents won by this request."""
        intents = [member.intent(node) for member in members]
        assigned = self.routing_store.assign_creates(intents, group_id=group_id)
        owned = []
        for member, intent, result in zip(members, intents, assigned, strict=True):
            member.replay = False
            if result is None:  # Spec conflict or lost ownership while moving.
                continue
            route, pending = result
            member.route = route
            if route.create_operation_id != intent.operation_id:
                member.replay = True
                continue
            if intent.previous is None:
                member.pending = pending
            try:
                self.registry_refs.ensure_route_reference(route, touch=True)
            except RegistryImageReferenceUnavailable:
                self.release_intents([member], "registry_lease_unavailable", group_id=group_id)
                raise
            finally:
                if intent.previous is not None:
                    self.registry_refs.release_route_reference(intent.previous)
            self.overlay.reserve(node, sandbox_incarnation(route), request)
            owned.append(member)
        return owned

    def release(self, route: SandboxRoute) -> None:
        self.overlay.release(route.job_id, sandbox_incarnation(route))

    def release_intents(
        self, members: list[CreateMember], reason: str | None, *, group_id: str = "",
    ) -> tuple[dict[str, SandboxRoute | None], SandboxDemand | None]:
        """Only release registry leases for intents removed by the committed transaction."""
        for member in members:
            if member.route is not None:
                self.release(member.route)
        spec = members[0].spec
        deferred, demand = self.routing_store.release_create_intents(
            group_id, {m.id: m.route for m in members}, spec.requested_resources(),
            failure_reason=reason, resource_class=spec.resource_class, gpu=spec.gpu,
        )
        for route in deferred.values():
            if route is not None:
                self.registry_refs.release_route_reference(route)
        return deferred, demand

    def dispatch(
        self, state: Any, node: NodeHeartbeat, members: list[CreateMember], *,
        group_id: str = "", posts: ThreadPoolExecutor | None = None,
        headers: Any = None, short_wait: bool = False,
    ) -> dict[CreateMember, Created | CreateFailure]:
        """Run one worker's batch. Singles run inline, groups share a bounded POST pool."""
        for member in members:
            if member.replay:  # A previous process may have crashed before acquiring the lease.
                self.registry_refs.ensure_route_reference(member.route, touch=True)
        image = self._check_image(state, node, members[0].spec)
        results: dict[CreateMember, Created | CreateFailure]
        if image is not None:
            # Even a definitive pull failure says nothing about an earlier POST.
            waiting = replace(image, kind="pending")
            results = {m: waiting if m.replay else image for m in members}
        elif posts is None:
            member, = members
            results = {member: self._post(state, member, headers=headers, short_wait=short_wait)}
        else:
            futures = {m: posts.submit(copy_context().run, self._post, state, m) for m in members}
            results = {m: future.result() for m, future in futures.items()}

        failed: list[CreateMember] = []
        for member, result in results.items():
            if isinstance(result, Created):
                continue
            if result.kind == "rejected":
                self.release(member.route)
            elif result.kind in {"image_failed", "failed"}:
                failed.append(member)
        if failed:
            # The entire batch either failed before POST or received worker answers.
            released, _ = self.release_intents(failed, image.reason if image else None, group_id=group_id)
            for member in failed:
                if member.id not in released:  # A concurrent request already changed this route.
                    results[member] = replace(results[member], kind="pending")
        return results

    def _check_image(self, state: Any, node: NodeHeartbeat, spec: SandboxSpec) -> CreateFailure | None:
        """One image check per worker batch, including dispatched environment roots."""
        with self.telemetry.span("gateway.sandbox_ensure_image", attributes={
            "node.id": node.node_id, "container.image.name": spec.image,
        }) as span:
            response = state.ensure_image_for_create(
                detached_heartbeat(node, include_inventory=False), spec.image, spec.environment_root,
            )
            span.set_attribute("pulled", response is not None)
            if response is None:
                return None
            span.set_attribute("status_code", int(response.status))
        payload = response.json()
        if payload.get("error_code") == "image_warmup_pending":
            return CreateFailure("pending", response, "image_warmup_pending")
        if response.status >= 400:
            reason = _admission_rejection(response, payload)
            if not reason and response.status >= 500 and payload.get("retryable") is True:
                reason = str(payload.get("error_code") or payload.get("code") or f"image_pull_http_{response.status}")
            if reason:
                return CreateFailure("rejected", response, reason)
            return CreateFailure("image_failed", response, f"image_pull_http_{response.status}")
        return None

    def _post(
        self, state: Any, member: CreateMember, *, headers: Any = None, short_wait: bool = False,
    ) -> Created | CreateFailure:
        """One worker POST. Only a proven rejection authorizes another assignment."""
        route = member.route
        extra = {}
        if short_wait:
            extra[ADMISSION_WAIT_HEADER] = f"{SHORT_ADMISSION_WAIT_SECONDS:g}"
        if route.node_epoch:
            extra["X-UCloud-Expected-Node-Epoch"] = route.node_epoch
        with self.telemetry.span("gateway.sandbox_proxy_create", attributes={
            "node.id": route.node_id, "admission_wait_seconds": SHORT_ADMISSION_WAIT_SECONDS if short_wait else 0.0,
        }) as span:
            response = state.proxy_request(
                route.node_url, "/v1/sandboxes", method="POST",
                body=sandbox_create_request_body(member.spec, route),
                timeout_seconds=SANDBOX_CREATE_PROXY_TIMEOUT_SECONDS,
                forwarded_headers=headers, extra_headers=extra or None,
            )
            span.set_attribute("status_code", int(response.status))
            payload = response.json()
            if isinstance(payload.get("timings"), dict):
                span.add_event("node.timings", payload["timings"])
        if 200 <= response.status < 300:
            return _receipt(member, payload.get("sandbox"), response) or CreateFailure("invalid", response)
        error = str(payload.get("error") or "").lower()
        if response.status in {400, 409} and "already exists" in error and member.id.lower() in error:
            record = state.sandbox_record_on_node(route.node_url, member.id)
            generation = record_generation(record)
            if generation is not None and generation < route.generation:
                return CreateFailure("rejected", response, "node_superseded_incarnation")
            return _receipt(member, record) or CreateFailure("pending", response)
        reason = _admission_rejection(response, payload)
        if reason:
            return CreateFailure("rejected", response, reason)
        # A boot mismatch prevents this POST, but cannot disprove a previous POST.
        if not member.replay and response.status == 409 and payload.get("error_code") == "node_epoch_mismatch":
            return CreateFailure("rejected", response, "node_epoch_mismatch")
        uncertain = response.status in {408, 425, 429, 500, 502, 503, 504} and response.transport_error_kind != "dns"
        if member.replay or uncertain:
            return CreateFailure("pending", response, str(payload.get("error_code") or ""))
        return CreateFailure("failed", response)

    def scheduled(self, member: CreateMember, route: SandboxRoute) -> None:
        record_sandbox_scheduled(
            self.metrics_store, sandbox_id=member.id, route=route,
            resources=member.spec.requested_resources(), pending=member.pending,
        )

    def create(
        self, state: Any, spec: SandboxSpec, root: Any, *, headers: Any = None,
        existing: SandboxRoute | None = None,
    ) -> GatewayResponse:
        member = CreateMember(spec, existing, replay=existing is not None)
        excluded: set[str] = set()
        reason = ""
        if existing is not None:
            result = self._attempt(state, member, root, headers)
            if isinstance(result, GatewayResponse):
                return result
            reason = result
            excluded.add(existing.job_id)

        request = placement_request(spec)
        rejections = len(excluded)
        root.set_attribute("sandbox.placement.mode", "power_of_k")
        for _round in range(CREATE_ROUNDS):
            with self.telemetry.span("gateway.sandbox_select_node", attributes={
                "container.image.name": spec.image,
            }) as span:
                view = self.view()
                with self.chooser.planning:
                    candidates = self.chooser.choose(view, replace(request, excluded_job_ids=frozenset(excluded)))
                    if candidates:
                        hold = self.overlay.hold(candidates[0], request)
                span.set_attribute("candidate_count", len(candidates))
            if not candidates:
                break
            for index, node in enumerate(candidates):
                if node.job_id in excluded:  # A concurrent winner already rejected it.
                    continue
                excluded.add(node.job_id)
                if index:
                    # Another create may have filled this candidate since the choice.
                    with self.chooser.planning:
                        if not node_fits(node, request.resources,
                                         [*view.routes.routes_for(node), *self.overlay.records(node)],
                                         dedicated=spec.resource_class == "dedicated", gpu=spec.gpu):
                            continue
                        hold = self.overlay.hold(node, request)
                try:
                    owned = self.assign([member], node, request)
                finally:
                    self.overlay.release(node.job_id, hold)
                if not owned:
                    if member.route is None:
                        root.status = "error"
                        root.set_attribute("outcome", "concurrent_spec_conflict")
                        raise GatewayError(HTTPStatus.CONFLICT, f"sandbox already exists with different spec: {spec.id}")
                    if not member.replay:
                        raise create_in_progress_error(spec.id)
                    root.set_attribute("outcome", "concurrent_route_won")
                else:
                    root.set_attribute("reserved_route", True)
                result = self._attempt(state, member, root, headers, node, short_wait=index + 1 < len(candidates))
                if isinstance(result, GatewayResponse):
                    return result
                excluded.add(member.route.job_id)
                reason = result
                rejections += 1
                root.set_attribute("rejected_jobs", rejections)

        deferred, demand = self.release_intents([member], reason)
        if spec.id not in deferred:
            root.status = "error"
            root.set_attribute("outcome", "route_changed_during_reselect")
            raise create_in_progress_error(spec.id)
        root.status = "deferred"
        root.set_attribute("outcome", "queued_no_ready_node" if member.route is None else "rejected_by_all")
        root.set_attribute("pending_resources", demand.pending_resources.to_dict())
        raise GatewayError(
            HTTPStatus.SERVICE_UNAVAILABLE, "no ready node has resources for sandbox request",
            error_code=reason or "no_ready_node", retryable=True, retry_after=SANDBOX_CREATE_BUSY_RETRY_AFTER_SECONDS,
            payload={"pending_resources": demand.pending_resources.to_dict(),
                     "oldest_pending_seconds": demand.oldest_pending_seconds},
        )

    def _attempt(
        self, state: Any, member: CreateMember, root: Any, headers: Any,
        node: NodeHeartbeat | None = None, *, short_wait: bool = False,
    ) -> GatewayResponse | str:
        """A single member either returns its HTTP response or rejects this worker."""
        route = member.route
        if member.replay:
            fresh = state.route_worker_is_fresh(route)
            if fresh:
                found = _receipt(member, state.sandbox_record_on_node(route.node_url, member.id))
                if found is not None:
                    root.set_attribute("outcome", "recovered_existing")
                    return self._created(state, member, found, headers)
            if route.delete_operation_id or route.state.lower() not in {"creating", "unknown"}:
                root.status = "error"
                root.set_attribute("outcome", "route_pending")
                raise create_in_progress_error(member.id)
            root.set_attribute("outcome", "retry_same_generation")
            if not fresh and not state.route_worker_is_fresh(route, pull=True):
                raise route_worker_unreachable_error(route)
            node = state.heartbeat_for_route(job_id=route.job_id, include_inventory=False)
            if node is None:
                raise route_worker_unreachable_error(route)
        result = self.dispatch(
            state, node, [member], headers=headers, short_wait=short_wait and not member.replay,
        )[member]
        if isinstance(result, Created):
            root.set_attribute("outcome", "recovered_duplicate" if result.response is None else "scheduled")
            root.set_attribute("node_id", route.node_id)
            return self._created(state, member, result, headers)
        if result.kind == "rejected":
            return result.reason
        if result.reason == "image_warmup_pending":
            root.set_attribute("outcome", result.reason)
            return GatewayResponse.from_proxied(result.response)
        root.status = "error"
        if result.kind == "image_failed":
            root.set_attribute("outcome", "image_pull_failed")
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY,
                "image is not available on selected sandbox node; pull failed. "
                "For gateway-managed images, resubmit the build by image id before creating sandboxes.",
                payload={"pull": result.response.json()},
            )
        if result.kind == "invalid":
            root.set_attribute("outcome", "invalid_create_confirmation")
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY,
                "node create response did not confirm the assigned sandbox generation and spec hash",
                retryable=True,
            )
        root.set_attribute("outcome", "node_create_failed")
        root.set_attribute("status_code", int(result.response.status))
        root.set_attribute("kept_durable_route", result.kind == "pending")
        return GatewayResponse.from_proxied(result.response)

    def _created(self, state: Any, member: CreateMember, result: Created, headers: Any) -> GatewayResponse:
        confirmed = state.confirm_sandbox_observation(result.route, self.routing_store.confirm_create)
        recovered = member.replay or result.response is None
        if recovered:
            self.registry_refs.ensure_route_reference(confirmed, touch=True)
        if not recovered or member.pending is not None:
            self.scheduled(member, confirmed)
        self.registry_refs.record_image_used(member.spec.image)
        if recovered:
            return GatewayResponse.json(
                {"sandbox": result.record, "recovered": True},
                status=HTTPStatus.OK if member.replay else HTTPStatus.CREATED,
            )
        from .sandbox_proxy import gateway_route_hint_headers
        return GatewayResponse.from_proxied(
            result.response, extra_headers=gateway_route_hint_headers(headers, confirmed),
        )


def _admission_rejection(response: ProxiedResponse, payload: dict[str, Any]) -> str:
    code = str(payload.get("error_code") or "")
    if response.status == 503 and code in {"node_admission_closed", "node_active_admission_deferred"}:
        return code
    return ""


def sandbox_incarnation(route: SandboxRoute) -> SandboxIncarnation:
    return SandboxIncarnation(
        route.sandbox_id, route.generation, route.spec_hash, route.create_operation_id,
    )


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


def create_sandbox_locked(
    state: Any,
    spec: SandboxSpec,
    *,
    headers: Any = None,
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
        },
    ) as root:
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
                try:
                    matches = not existing.spec or sandbox_specs_match(SandboxSpec.from_dict(existing.spec), spec)
                except (TypeError, ValueError):
                    matches = False
                if not matches or existing.spec_hash != sandbox_spec_fingerprint(spec):
                    root.status = "error"
                    root.set_attribute("outcome", "generation_spec_conflict")
                    raise GatewayError(
                        HTTPStatus.CONFLICT,
                        f"sandbox already exists with different spec: {spec.id}",
                    )
        return state.services.creates.create(state, spec, root, headers=headers, existing=existing)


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
            return PlacementWait.from_request("create", spec.id, "/v1/sandboxes", headers, body)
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
        return PlacementWait.from_request("group", group_request.group_id, GROUP_PATH, headers, body)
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
