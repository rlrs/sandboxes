"""Gateway imperative shell for sandbox worker detach and Detach->Claim relocations."""

from __future__ import annotations

from http import HTTPStatus
import json
import sqlite3
import time
from typing import Any, Callable, Protocol
from urllib.parse import quote
from uuid import uuid4

from ..exec_routing import heartbeat_proves_route_absent
from ..host_locks import HOST_LOCKS
from ..lifecycle_commit import route_with_snapshot_payload
from ..models import NodeHeartbeat, ResourceQuantity, utc_now
from ..routing import (
    RoutingStore,
    SandboxRoute,
    SandboxRouteConflictError,
    cold_offload_fence,
    is_portable_parked_route,
    is_worker_detachable_parked_route,
)
from ..wake_admission import WakeAdmission
from ..wake_placement import WakePlacementStopped, WakeUnavailable
from .fleet import FleetView
from .migrations import (
    build_claimed_destination_route,
    cold_offload_fence_matches,
    migration_pending_demand_id,
    parse_detach_request,
    parse_migration_request,
    select_migration_destination,
    validate_staged_migration_metadata,
)
from .node_rpc import ProxiedResponse
from .placement import Placement
from .registry_refs import (
    RegistryImageReferenceUnavailable,
    RegistryReferences,
    portable_snapshot_for_route,
)

RETRY_AFTER_SECONDS = 5
MIGRATION_RPC_TIMEOUT_SECONDS = 3600


def migration_operation_lock(sandbox_id: str):
    """Serialize one sandbox's detach/import relocation across gateway processes."""
    return HOST_LOCKS.hold("migration", sandbox_id.strip())


def precise_elapsed_ms(started: float) -> float:
    return round(max(0.0, (time.monotonic() - started) * 1000), 3)


class MigrationExchange(Protocol):
    """Request-scoped I/O surface required by SandboxMigrations."""

    path: str

    def _read_json_body(self) -> Any: ...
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
    def _heartbeat_for_route(
        self,
        *,
        job_id: str,
        include_inventory: bool = True,
    ) -> NodeHeartbeat | None: ...
    def _ensure_image_on_node(
        self,
        heartbeat: NodeHeartbeat,
        image: str,
        environment_root: str | None = None,
    ) -> ProxiedResponse | None: ...
    def _write_missing_sandbox_route(self, sandbox_id: str) -> None: ...
    def _write_registry_lease_unavailable(
        self, exc: RegistryImageReferenceUnavailable
    ) -> None: ...
    def _write_routing_store_unavailable(
        self, exc: sqlite3.DatabaseError
    ) -> None: ...
    def _write_wake_unavailable(self, outcome: WakeUnavailable) -> None: ...


class SandboxMigrations:
    """Orchestration for sandbox worker detach and Detach->Import->Claim relocation."""

    def __init__(
        self,
        *,
        routing_store: RoutingStore | None,
        registry_refs: RegistryReferences,
        fleet: FleetView,
        placement: Placement,
        operation_lock: Callable[[str], Any] = migration_operation_lock,
    ) -> None:
        self.routing_store = routing_store
        self.registry_refs = registry_refs
        self.fleet = fleet
        self.placement = placement
        self.operation_lock = operation_lock

    def _routing(self, ex: Any) -> RoutingStore:
        if self.routing_store is not None:
            return self.routing_store
        return ex.routing_store

    def detach_sandbox(
        self,
        ex: MigrationExchange,
        sandbox_id: str,
        *,
        publish_for_detach: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]] | None = None,
        finish_detach: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]] | None = None,
    ) -> None:
        routing = self._routing(ex)
        publish = publish_for_detach or (lambda route: self.publish_route_for_detach(ex, route))
        finish = finish_detach or (lambda route: self.finish_sandbox_detach(ex, route))
        retry_headers = {
            "Retry-After": str(RETRY_AFTER_SECONDS),
            "X-UCloud-Sandbox-Retryable": "true",
        }
        try:
            require_cold, if_cold = parse_detach_request(ex._read_json_body())
            route = routing.get_sandbox_readonly(sandbox_id)
            if route is None:
                ex._write_missing_sandbox_route(sandbox_id)
                return
            if require_cold:
                assert if_cold is not None
                if not cold_offload_fence_matches(cold_offload_fence(route), if_cold):
                    raise SandboxRouteConflictError(
                        "cold offload observation no longer owns the snapshot"
                    )
            if route.worker_state == "detached":
                ex._write_json({"ok": True, "sandbox": route.to_dict()})
                return
            if route.worker_state == "attached" and not is_portable_parked_route(route):
                if not is_worker_detachable_parked_route(route):
                    raise SandboxRouteConflictError(
                        "only a parked sandbox can detach from a worker"
                    )
                route, publication_error = publish(route)
                if route is None:
                    ex._write_json(
                        {
                            "error": publication_error
                            or "parked snapshot publication is incomplete",
                            "retryable": True,
                        },
                        status=HTTPStatus.SERVICE_UNAVAILABLE,
                        headers=retry_headers,
                    )
                    return
            if not is_portable_parked_route(route):
                raise SandboxRouteConflictError(
                    "only a fully published parked sandbox can detach from a worker"
                )
            portable_snapshot_for_route(route)
            self.registry_refs.ensure_route_reference(route, touch=True)
            fenced = routing.begin_sandbox_detach(route, require_cold=require_cold)
            if fenced is None:
                raise SandboxRouteConflictError(
                    "sandbox route changed before worker detach began"
                )
            detached, error_message = finish(fenced)
            if detached is None:
                ex._write_json(
                    {
                        "error": error_message or "worker detach is incomplete",
                        "retryable": True,
                    },
                    status=HTTPStatus.SERVICE_UNAVAILABLE,
                    headers=retry_headers,
                )
                return
            ex._write_json({"ok": True, "sandbox": detached.to_dict()})
        except RegistryImageReferenceUnavailable as exc:
            ex._write_registry_lease_unavailable(exc)
        except (SandboxRouteConflictError, ValueError) as exc:
            ex._write_json({"error": str(exc)}, status=HTTPStatus.CONFLICT)

    def publish_route_for_detach(
        self,
        ex: MigrationExchange,
        route: SandboxRoute,
    ) -> tuple[SandboxRoute | None, str]:
        routing = self._routing(ex)
        response = ex._proxy_request(
            route.node_url,
            f"/v1/sandboxes/{quote(route.sandbox_id, safe='')}/publish-parked",
            method="POST",
            body=json.dumps(
                {
                    "generation": route.generation,
                    "create_operation_id": route.create_operation_id,
                    "spec_hash": route.spec_hash,
                },
                separators=(",", ":"),
            ).encode("utf-8"),
            extra_headers={"Content-Type": "application/json"},
            timeout_seconds=MIGRATION_RPC_TIMEOUT_SECONDS,
        )
        if response.status >= 400:
            error_message = str(response.json().get("error") or "").strip()
            return (
                None,
                error_message
                or f"worker parked publication returned HTTP {response.status}",
            )
        try:
            payload = response.json()
            candidate = route_with_snapshot_payload(route, payload)
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            return None, f"worker returned invalid parked publication: {exc}"
        self.registry_refs.ensure_snapshot_reference(
            candidate,
            repository=candidate.snapshot_repository,
            tag=candidate.snapshot_tag,
            digest=candidate.snapshot_manifest_digest,
        )
        try:
            stored = routing.set_sandbox_state_if_current(
                route,
                expected_states={"parked"},
                state="parked",
                storage_schema=candidate.storage_schema,
                snapshot_manifest_digest=candidate.snapshot_manifest_digest,
                snapshot_repository=candidate.snapshot_repository,
                snapshot_tag=candidate.snapshot_tag,
                storage_snapshot=candidate.storage_snapshot,
            )
        except BaseException:
            current = routing.get_sandbox_readonly(route.sandbox_id)
            self.registry_refs.release_snapshot_reference(candidate, keep_route=current)
            raise
        if stored is None:
            self.registry_refs.release_snapshot_reference(
                candidate,
                keep_route=routing.get_sandbox_readonly(route.sandbox_id),
            )
            return None, "sandbox route changed while its parked snapshot published"
        self.registry_refs.release_snapshot_reference(route, keep_route=stored)
        return stored, ""

    def finish_sandbox_detach(
        self,
        ex: MigrationExchange,
        route: SandboxRoute,
    ) -> tuple[SandboxRoute | None, str]:
        routing = self._routing(ex)
        current = routing.get_sandbox_readonly(route.sandbox_id)
        if current is None:
            return None, "sandbox route disappeared during worker detach"
        if not WakeAdmission.same_incarnation(current, route) or current.delete_operation_id:
            return None, "sandbox route changed during worker detach"
        if current.worker_state == "detached":
            return current, ""
        if current.worker_state != "detaching" or not is_portable_parked_route(current):
            return None, "sandbox route changed during worker detach"
        heartbeat = ex._heartbeat_for_route(job_id=current.job_id)
        if heartbeat_proves_route_absent(
            heartbeat,
            sandbox_id=current.sandbox_id,
            route_created_at=current.created_at,
            route_updated_at=current.updated_at,
            heartbeat_ttl_seconds=self.fleet.heartbeat_ttl_seconds,
        ):
            completed = routing.complete_sandbox_detach(current)
            return completed, "" if completed is not None else "detach fence changed"
        response = ex._proxy_request(
            current.node_url,
            f"/v1/sandboxes/{quote(current.sandbox_id, safe='')}/evict-published",
            method="POST",
            body=json.dumps(
                {
                    "generation": current.generation,
                    "snapshot_manifest_digest": current.snapshot_manifest_digest,
                },
                separators=(",", ":"),
            ).encode("utf-8"),
            extra_headers={"Content-Type": "application/json"},
        )
        if response.status >= 400:
            error_message = str(response.json().get("error") or "").strip()
            return (
                None,
                error_message
                or f"worker published eviction returned HTTP {response.status}",
            )
        completed = routing.complete_sandbox_detach(current)
        if completed is None:
            return None, "sandbox route changed before worker detach committed"
        return completed, ""

    def select_destination(
        self,
        ex: MigrationExchange,
        source: SandboxRoute,
        *,
        requested_node_id: str,
        require_active_resources: bool = False,
    ) -> NodeHeartbeat | None:
        routes = self.placement.routes()
        ready_heartbeats = self.fleet.ready_sandbox_heartbeats()
        source_heartbeat = next(
            (
                heartbeat
                for heartbeat in ready_heartbeats
                if heartbeat.node_id == source.node_id
                or (
                    source.node_url
                    and heartbeat.node_url
                    and heartbeat.node_url.rstrip("/") == source.node_url.rstrip("/")
                )
            ),
            None,
        )
        if source_heartbeat is None and source.worker_state == "attached":
            owner = ex._heartbeat_for_route(job_id=source.job_id)
            if (
                owner is not None
                and owner.node_id == source.node_id
                and owner.is_fresh(utc_now(), self.fleet.heartbeat_ttl_seconds)
            ):
                source_heartbeat = owner
        return select_migration_destination(
            source,
            ready_heartbeats=ready_heartbeats,
            routes=routes,
            source_heartbeat=source_heartbeat,
            requested_node_id=requested_node_id,
            require_active_resources=require_active_resources,
        )

    def prepare_destination_image(
        self,
        ex: MigrationExchange,
        source: SandboxRoute,
        destination: NodeHeartbeat,
    ) -> None:
        image = str(source.spec.get("image") or "").strip()
        response = ex._ensure_image_on_node(
            destination, image, source.spec.get("environment_root")
        )
        if response is not None and response.status >= 400:
            error = response.json()
            raise WakePlacementStopped(
                WakeUnavailable(
                    "migration destination could not prepare the sandbox image",
                    details={
                        "image": image,
                        "node_id": destination.node_id,
                        "node_error": error.get("error") or error,
                    },
                )
            )

    def relocate_sandbox(
        self,
        ex: MigrationExchange,
        source: SandboxRoute,
        destination: NodeHeartbeat,
        *,
        migration_id: str = "",
        wake_on_complete: bool = False,
        timings_ms: dict[str, float] | None = None,
        publish_for_detach: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]] | None = None,
        finish_detach: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]] | None = None,
        prepare_destination_image: Callable[[SandboxRoute, NodeHeartbeat], None] | None = None,
    ) -> SandboxRoute:
        """Move a parked sandbox via Detach -> Import -> Atomic Claim (no migration journal)."""
        routing = self._routing(ex)
        publish = publish_for_detach or (lambda r: self.publish_route_for_detach(ex, r))
        finish = finish_detach or (lambda r: self.finish_sandbox_detach(ex, r))
        prepare_image = prepare_destination_image or (
            lambda r, d: self.prepare_destination_image(ex, r, d)
        )
        reloc_id = migration_id.strip() or f"relocate-{uuid4().hex}"
        measured = timings_ms if timings_ms is not None else {}
        total_started = time.monotonic()

        with self.operation_lock(source.sandbox_id):
            current = routing.get_sandbox_readonly(source.sandbox_id)
            if current is None:
                raise WakePlacementStopped(
                    WakeUnavailable("sandbox route not found", missing_sandbox_id=source.sandbox_id)
                )
            if not WakeAdmission.same_incarnation(current, source) or current.delete_operation_id:
                raise SandboxRouteConflictError("sandbox route changed before relocation began")

            # Step 1: Ensure destination image is warm before detaching source.
            prepare_image(current, destination)

            # Step 2: Publish & detach source so at most one worker ever owns the sandbox (P1).
            detach_started = time.monotonic()
            if current.worker_state == "attached":
                if not is_portable_parked_route(current):
                    published, pub_err = publish(current)
                    if published is None:
                        raise WakePlacementStopped(
                            WakeUnavailable(
                                pub_err or "parked snapshot publication is incomplete",
                                error_code="migration_source_not_parked",
                                retry_after=1,
                            )
                        )
                    current = published
                self.registry_refs.ensure_route_reference(current, touch=True)
                fenced = routing.begin_sandbox_detach(current)
                if fenced is None:
                    raise SandboxRouteConflictError(
                        "sandbox route changed before worker detach began"
                    )
                current = fenced
            if current.worker_state == "detaching":
                detached, detach_err = finish(current)
                if detached is None:
                    raise WakePlacementStopped(
                        WakeUnavailable(detach_err or "worker detach is incomplete")
                    )
                current = detached
            if current.worker_state != "detached" or not is_portable_parked_route(current):
                raise SandboxRouteConflictError("sandbox is not a detached portable park")
            measured["detach_source"] = precise_elapsed_ms(detach_started)

            # Step 3: Import immutable S3/registry snapshot onto destination worker.
            snapshot = portable_snapshot_for_route(current)
            import_started = time.monotonic()
            import_response = ex._proxy_request(
                destination.node_url or "",
                "/v1/migrations/import",
                method="POST",
                body=json.dumps(
                    {
                        "migration_id": reloc_id,
                        "sandbox_id": current.sandbox_id,
                        "sandbox_generation": current.generation,
                        "snapshot_sha256": snapshot.sha256,
                        "storage_schema": snapshot.schema,
                        "storage_snapshot": snapshot.to_dict(),
                        "snapshot": snapshot.to_dict(),
                    }
                ).encode("utf-8"),
                extra_headers={"Content-Type": "application/json"},
                timeout_seconds=MIGRATION_RPC_TIMEOUT_SECONDS,
            )
            measured["transfer_and_stage"] = precise_elapsed_ms(import_started)
            if import_response.status >= 400:
                detail = str(import_response.json().get("error") or "").strip()
                raise WakePlacementStopped(
                    WakeUnavailable(
                        detail
                        or f"destination snapshot import returned HTTP {import_response.status}"
                    )
                )
            try:
                destination_snapshot = validate_staged_migration_metadata(
                    import_response.json(),
                    expected_schema=snapshot.schema,
                    source_snapshot=snapshot.to_dict(),
                )
            except ValueError as exc:
                raise WakePlacementStopped(
                    WakeUnavailable(f"destination returned invalid snapshot: {exc}")
                ) from exc

            # Step 4: Protect destination registry leases, then atomically claim the route.
            claim_started = time.monotonic()
            destination_route = build_claimed_destination_route(
                current,
                destination=destination,
                storage_schema=snapshot.schema,
                storage_snapshot=destination_snapshot,
            )
            try:
                self.registry_refs.ensure_route_reference(destination_route, touch=True)
            except (RegistryImageReferenceUnavailable, ValueError) as exc:
                self.registry_refs.release_route_reference(destination_route, keep_route=current)
                raise WakePlacementStopped(
                    WakeUnavailable(
                        f"destination registry references could not be persisted: {exc}"
                    )
                ) from exc
            try:
                claimed = routing.claim_detached_sandbox(
                    current,
                    destination_node_id=destination.node_id,
                    destination_job_id=destination.job_id,
                    destination_node_url=destination.node_url or "",
                    storage_schema=snapshot.schema,
                    storage_snapshot=destination_snapshot,
                    wake_destination=wake_on_complete,
                )
            except BaseException:
                latest = routing.get_sandbox_readonly(current.sandbox_id)
                self.registry_refs.release_route_reference(destination_route, keep_route=latest)
                raise
            measured["route_commit"] = precise_elapsed_ms(claim_started)
            if claimed is None:
                latest = routing.get_sandbox_readonly(current.sandbox_id)
                self.registry_refs.release_route_reference(destination_route, keep_route=latest)
                raise SandboxRouteConflictError("sandbox route changed before relocation claim")
            self.registry_refs.release_route_reference(current, keep_route=claimed)
            measured["protocol_total"] = precise_elapsed_ms(total_started)
            return claimed

    def migrate_sandbox(
        self,
        ex: MigrationExchange,
        sandbox_id: str,
        *,
        publish_for_detach: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]] | None = None,
        select_destination: Callable[..., NodeHeartbeat | None] | None = None,
        relocate: Callable[..., SandboxRoute] | None = None,
    ) -> None:
        routing = self._routing(ex)
        publish = publish_for_detach or (lambda r: self.publish_route_for_detach(ex, r))
        choose_destination = select_destination or (
            lambda source, *, requested_node_id: self.select_destination(
                ex, source, requested_node_id=requested_node_id
            )
        )
        run_relocate = relocate or (
            lambda source, destination, **kw: self.relocate_sandbox(
                ex, source, destination, publish_for_detach=publish, **kw
            )
        )
        try:
            migration_id, requested_destination, soft_drain = parse_migration_request(
                ex._read_json_body(),
                default_migration_id=f"migration-{uuid4().hex}",
            )
            source = routing.get_sandbox_readonly(sandbox_id)
            if source is None:
                ex._write_missing_sandbox_route(sandbox_id)
                return
            if soft_drain and source.worker_state == "attached" and not is_portable_parked_route(source):
                if source.state.lower() != "parked" or source.delete_operation_id:
                    ex._write_wake_unavailable(
                        WakeUnavailable(
                            "sandbox is no longer a parked sandbox",
                            error_code="migration_source_not_parked",
                            retry_after=1,
                        )
                    )
                    return
                published, pub_err = publish(source)
                if published is None:
                    ex._write_wake_unavailable(
                        WakeUnavailable(
                            pub_err or "sandbox is no longer a parked sandbox",
                            error_code="migration_source_not_parked",
                            retry_after=1,
                        )
                    )
                    return
                source = published
            if soft_drain and not is_portable_parked_route(source):
                ex._write_wake_unavailable(
                    WakeUnavailable(
                        "sandbox is no longer a published park",
                        error_code="migration_source_not_parked",
                        retry_after=1,
                    )
                )
                return
            destination = choose_destination(source, requested_node_id=requested_destination)
            if destination is None:
                if not soft_drain:
                    _, demand = routing.upsert_pending_with_demand(
                        migration_pending_demand_id(sandbox_id),
                        ResourceQuantity(disk_mb=source.resources.disk_mb),
                        failure_reason="migration_destination_unavailable",
                    )
                    pending_res = demand.pending_resources
                else:
                    pending_res = None
                ex._write_wake_unavailable(
                    WakeUnavailable(
                        "no ready destination has disk capacity for parked sandbox migration",
                        error_code="migration_destination_unavailable",
                        retry_after=1,
                        pending_resources=pending_res,
                    )
                )
                return
            routing.clear_pending(migration_pending_demand_id(sandbox_id))
            timings_ms: dict[str, float] = {}
            claimed = run_relocate(
                source,
                destination,
                migration_id=migration_id,
                wake_on_complete=False,
                timings_ms=timings_ms,
            )
        except WakePlacementStopped as stopped:
            ex._write_wake_unavailable(stopped.outcome)
            return
        except (SandboxRouteConflictError, ValueError) as exc:
            ex._write_json({"error": str(exc)}, status=HTTPStatus.CONFLICT)
            return
        except sqlite3.DatabaseError as exc:
            ex._write_routing_store_unavailable(exc)
            return
        ex._write_json(
            {
                "migration": {
                    "migration_id": migration_id,
                    "sandbox_id": claimed.sandbox_id,
                    "phase": "complete",
                    "source_node_id": source.node_id,
                    "destination_node_id": claimed.node_id,
                    "generation": claimed.generation,
                },
                "sandbox": claimed.to_dict(),
                "timings_ms": timings_ms,
            }
        )

    def cancel_migration(self, ex: MigrationExchange, sandbox_id: str) -> None:
        _ = sandbox_id
        ex._write_json(
            {"error": "sandbox migration not found"},
            status=HTTPStatus.NOT_FOUND,
        )
