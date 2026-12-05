"""Gateway imperative shell for sandbox worker detach and live migrations."""

from __future__ import annotations

from http import HTTPStatus
import json
import sqlite3
import time
from typing import Any, Callable, Protocol
from urllib.parse import parse_qs, quote, urlparse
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
from ..storage_native_migration import (
    STORAGE_NATIVE_MIGRATION_SCHEMA,
    SUPPORTED_STORAGE_NATIVE_MIGRATION_SCHEMAS,
    StorageNativeMigration,
)
from ..wake_admission import WakeAdmission
from ..wake_placement import WakePlacementStopped, WakeUnavailable
from .fleet import FleetView
from .migrations import (
    build_migration_destination_route,
    cold_offload_fence_matches,
    migration_pending_demand_id,
    parse_detach_request,
    parse_migration_request,
    select_migration_destination,
    validate_prepared_migration_metadata,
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


def migration_operation_lock(migration_id: str):
    """Serialize one migration's worker export and stage calls across processes.

    Phase commits are compare-and-set in PostgreSQL, but the worker calls between
    them are not; the public gateways and the placement worker all advance
    migrations.
    """
    return HOST_LOCKS.hold("migration", migration_id.strip())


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
    """Imperative orchestration for sandbox worker detach and parked migrations."""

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
            # Commit acknowledgement can fail after the candidate became
            # durable. Reconcile against a successful read-back and otherwise
            # retain the candidate reference conservatively.
            try:
                current = routing.get_sandbox_readonly(route.sandbox_id)
            except BaseException:
                raise
            self.registry_refs.release_snapshot_reference(
                candidate,
                keep_route=current,
            )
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

    def _ensure_soft_drain_published(
        self,
        routing: RoutingStore,
        sandbox_id: str,
        *,
        publish: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]],
    ) -> WakeUnavailable | None:
        source = routing.get_sandbox_readonly(sandbox_id)
        if (
            source is None
            or source.state.lower() != "parked"
            or source.worker_state != "attached"
            or source.delete_operation_id
            or is_portable_parked_route(source)
        ):
            return None
        published, error = publish(source)
        if published is None:
            return WakeUnavailable(
                error or "sandbox is no longer a parked sandbox",
                error_code="migration_source_not_parked",
                retry_after=1,
            )
        return None

    def _reserve_migration(
        self,
        routing: RoutingStore,
        *,
        sandbox_id: str,
        migration_id: str,
        requested_destination: str,
        soft_drain: bool,
        select_destination: Callable[..., NodeHeartbeat | None],
    ):
        def reserve():
            existing = routing.get_sandbox_migration(migration_id)
            if existing is not None:
                if existing.sandbox_id != sandbox_id:
                    raise SandboxRouteConflictError("migration id belongs to another sandbox")
                return existing
            source = routing.get_sandbox_readonly(sandbox_id)
            if source is None:
                return WakeUnavailable("sandbox route not found", missing_sandbox_id=sandbox_id)
            if soft_drain and not is_portable_parked_route(source):
                return WakeUnavailable(
                    "sandbox is no longer a published park",
                    error_code="migration_source_not_parked",
                    retry_after=1,
                )
            destination = select_destination(source, requested_node_id=requested_destination)
            if destination is None and soft_drain:
                return WakeUnavailable(
                    "no ready destination for soft-drain move",
                    error_code="migration_destination_unavailable",
                    retry_after=1,
                )
            if destination is None:
                _, demand = routing.upsert_pending_with_demand(
                    migration_pending_demand_id(sandbox_id),
                    ResourceQuantity(disk_mb=source.resources.disk_mb),
                    failure_reason="migration_destination_unavailable",
                )
                return WakeUnavailable(
                    "no ready destination has disk capacity for parked sandbox migration",
                    error_code="migration_destination_unavailable",
                    retry_after=1,
                    pending_resources=demand.pending_resources,
                )
            return routing.begin_sandbox_migration(
                source,
                migration_id=migration_id,
                destination_node_id=destination.node_id,
                destination_job_id=destination.job_id,
                destination_node_url=destination.node_url or "",
            )

        return self.placement.atomic(reserve)

    def migrate_sandbox(
        self,
        ex: MigrationExchange,
        sandbox_id: str,
        *,
        publish_for_detach: Callable[[SandboxRoute], tuple[SandboxRoute | None, str]] | None = None,
        select_destination: Callable[..., NodeHeartbeat | None] | None = None,
        prepare_and_advance: Callable[..., Any] | None = None,
        abort_migration: Callable[[Any], tuple[Any, str]] | None = None,
    ) -> None:
        routing = self._routing(ex)
        publish = publish_for_detach or (lambda route: self.publish_route_for_detach(ex, route))
        choose_destination = select_destination or (
            lambda source, *, requested_node_id: self.select_destination(
                ex, source, requested_node_id=requested_node_id
            )
        )
        run_migration = prepare_and_advance or (
            lambda migration, *, timings_ms=None: self.prepare_and_advance(
                ex, migration, timings_ms=timings_ms
            )
        )
        abort = abort_migration or (lambda migration: self.abort_migration(ex, migration))
        try:
            migration_id, requested_destination, soft_drain = parse_migration_request(
                ex._read_json_body(),
                default_migration_id=f"migration-{uuid4().hex}",
            )
            migration = routing.get_sandbox_migration(migration_id)
            if migration is not None and migration.sandbox_id != sandbox_id:
                raise SandboxRouteConflictError("migration id belongs to another sandbox")
            if migration is None and soft_drain:
                # The gateway learns a worker's publication from its next
                # heartbeat; agents that wake every few seconds are rarely seen
                # as published parks. Ask the owner now, outside the placement
                # lock (the worker reuses an existing publication).
                unavailable = self._ensure_soft_drain_published(
                    routing, sandbox_id, publish=publish
                )
                if unavailable is not None:
                    ex._write_wake_unavailable(unavailable)
                    return
            if migration is None:
                reserved = self._reserve_migration(
                    routing,
                    sandbox_id=sandbox_id,
                    migration_id=migration_id,
                    requested_destination=requested_destination,
                    soft_drain=soft_drain,
                    select_destination=choose_destination,
                )
                if isinstance(reserved, WakeUnavailable):
                    ex._write_wake_unavailable(reserved)
                    return
                migration = reserved
            assert migration is not None
            routing.clear_pending(migration_pending_demand_id(sandbox_id))
            migration_timings_ms: dict[str, float] = {}
            migration = run_migration(migration, timings_ms=migration_timings_ms)
            if migration is None:
                return
        except WakePlacementStopped as stopped:
            ex._write_wake_unavailable(stopped.outcome)
            return
        except (SandboxRouteConflictError, ValueError) as exc:
            ex._write_json({"error": str(exc)}, status=HTTPStatus.CONFLICT)
            return
        except sqlite3.DatabaseError as exc:
            ex._write_routing_store_unavailable(exc)
            return
        if migration.phase != "complete":
            aborted = False
            if soft_drain and migration.phase in {"planned", "prepared", "staged"}:
                # A drain move is optional: roll it back at once so the source
                # is never left fenced (unable to wake) by a failed import.
                migration, abort_error = abort(migration)
                aborted = not abort_error
            ex._write_json(
                {
                    "error": migration.error or "sandbox migration is incomplete",
                    "migration": migration.to_dict(),
                    "retryable": True,
                    "aborted": aborted,
                    "timings_ms": migration_timings_ms,
                },
                status=HTTPStatus.SERVICE_UNAVAILABLE,
            )
            return
        route = routing.get_sandbox_readonly(sandbox_id)
        ex._write_json(
            {
                "migration": migration.to_dict(),
                "sandbox": route.to_dict() if route is not None else None,
                "timings_ms": migration_timings_ms,
            }
        )

    def select_destination(
        self,
        ex: MigrationExchange,
        source: SandboxRoute,
        *,
        requested_node_id: str,
        require_active_resources: bool = False,
    ) -> NodeHeartbeat | None:
        routing = self._routing(ex)
        routes = self.placement.routes()
        active_migrations = routing.sandbox_migrations(active_only=True)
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
            # Closed admission/draining excludes a destination, not a source.
            # Busy workers must still be able to export their parked state.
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
            active_migrations=active_migrations,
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

    def prepare_and_advance(
        self,
        ex: MigrationExchange,
        migration: Any,
        *,
        timings_ms: dict[str, float] | None = None,
        wake_on_complete: bool = False,
        prepare_destination_image: Callable[[SandboxRoute, NodeHeartbeat], None] | None = None,
        advance: Callable[..., Any] | None = None,
    ):
        """Existing migration authority, with domain failures rather than HTTP writes."""
        routing = self._routing(ex)
        prepare_image = prepare_destination_image or (
            lambda source, destination: self.prepare_destination_image(ex, source, destination)
        )
        advance_fn = advance or (
            lambda current, *, timings_ms=None, wake_on_complete=False: self.advance(
                ex, current, timings_ms=timings_ms, wake_on_complete=wake_on_complete
            )
        )
        with self.operation_lock(migration.migration_id):
            current = routing.get_sandbox_migration(migration.migration_id)
            if current is None:
                raise WakePlacementStopped(WakeUnavailable("sandbox migration disappeared"))
            if current.phase == "complete":
                return (
                    routing.complete_sandbox_migration(
                        current.migration_id, wake_destination=wake_on_complete
                    )
                    or current
                )
            if current.phase == "planned":
                source = routing.get_sandbox_readonly(current.sandbox_id)
                destination = next(
                    (
                        heartbeat
                        for heartbeat in self.fleet.ready_sandbox_heartbeats()
                        if heartbeat.node_id == current.destination_node_id
                        and heartbeat.job_id == current.destination_job_id
                        and (heartbeat.node_url or "").rstrip("/")
                        == current.destination_node_url.rstrip("/")
                    ),
                    None,
                )
                if source is None or destination is None:
                    raise WakePlacementStopped(
                        WakeUnavailable(
                            "migration source or destination is unavailable",
                            migration=current,
                        )
                    )
                prepare_image(source, destination)
            return advance_fn(
                current, timings_ms=timings_ms, wake_on_complete=wake_on_complete
            )

    def _record_error(
        self,
        routing: RoutingStore,
        migration: Any,
        response: ProxiedResponse | None = None,
        *,
        error_message: str = "",
    ):
        detail = error_message
        if response is not None:
            payload = response.json()
            detail = str(payload.get("error") or "").strip()
            if not detail:
                detail = f"node migration request returned HTTP {response.status}"
        return (
            routing.advance_sandbox_migration(
                migration.migration_id,
                expected_phases={migration.phase},
                phase=migration.phase,
                error=detail,
            )
            or migration
        )

    def _advance_planned(
        self,
        ex: MigrationExchange,
        routing: RoutingStore,
        migration: Any,
        measured: dict[str, float],
    ):
        source_route = routing.get_sandbox_readonly(migration.sandbox_id)
        route_snapshot: StorageNativeMigration | None = None
        if source_route is not None and is_portable_parked_route(source_route):
            try:
                route_snapshot = portable_snapshot_for_route(source_route)
            except ValueError:
                route_snapshot = None
        phase_started = time.monotonic()
        if source_route is None:
            return self._record_error(
                routing, migration, error_message="migration source route disappeared"
            )
        if source_route.worker_state == "detached":
            if route_snapshot is None:
                return self._record_error(
                    routing,
                    migration,
                    error_message="detached route has no valid published snapshot",
                )
            measured["prepare_export"] = precise_elapsed_ms(phase_started)
            # Detached portable snapshots skip the redundant `prepared` DB phase and stage directly.
            return self._stage_destination(
                ex,
                routing,
                migration,
                measured,
                expected_phases={"planned"},
                storage_schema=route_snapshot.schema,
                snapshot_sha256=route_snapshot.sha256,
                storage_snapshot=route_snapshot.to_dict(),
                source_fenced=False,
            )
        elif source_route.worker_state == "attached":
            response = ex._proxy_request(
                migration.source_node_url,
                f"/v1/sandboxes/{quote(migration.sandbox_id, safe='')}/migration/prepare",
                method="POST",
                body=json.dumps(
                    {
                        "migration_id": migration.migration_id,
                        "format": STORAGE_NATIVE_MIGRATION_SCHEMA,
                    }
                ).encode("utf-8"),
                extra_headers={"Content-Type": "application/json"},
                timeout_seconds=MIGRATION_RPC_TIMEOUT_SECONDS,
            )
            if response.status >= 400:
                return self._record_error(routing, migration, response)
            prepared = response.json().get("migration")
            if not isinstance(prepared, dict):
                return self._record_error(
                    routing,
                    migration,
                    error_message="source returned invalid migration metadata",
                )
            try:
                storage_schema, snapshot_sha256, snapshot_dict = (
                    validate_prepared_migration_metadata(prepared)
                )
            except ValueError as exc:
                return self._record_error(
                    routing,
                    migration,
                    error_message=f"source returned invalid snapshot: {exc}",
                )
            migration = (
                routing.advance_sandbox_migration(
                    migration.migration_id,
                    expected_phases={"planned"},
                    phase="prepared",
                    storage_schema=storage_schema,
                    snapshot_sha256=snapshot_sha256,
                    storage_snapshot=snapshot_dict,
                    source_fenced=True,
                    error="",
                )
                or migration
            )
        else:
            return self._record_error(
                routing, migration, error_message="migration source is still detaching"
            )
        measured["prepare_export"] = precise_elapsed_ms(phase_started)
        return migration

    def _stage_destination(
        self,
        ex: MigrationExchange,
        routing: RoutingStore,
        migration: Any,
        measured: dict[str, float],
        *,
        expected_phases: set[str],
        storage_schema: str,
        snapshot_sha256: str,
        storage_snapshot: dict[str, Any],
        source_fenced: bool | None = None,
    ):
        phase_started = time.monotonic()
        if storage_schema not in SUPPORTED_STORAGE_NATIVE_MIGRATION_SCHEMAS:
            return self._record_error(
                routing,
                migration,
                error_message="migration is missing storage-native metadata",
            )
        import_payload = {
            "migration_id": migration.migration_id,
            "sandbox_id": migration.sandbox_id,
            "snapshot_sha256": snapshot_sha256,
            "storage_schema": storage_schema,
            "storage_snapshot": storage_snapshot,
        }
        response = ex._proxy_request(
            migration.destination_node_url,
            "/v1/migrations/import",
            method="POST",
            body=json.dumps(import_payload).encode("utf-8"),
            extra_headers={"Content-Type": "application/json"},
            timeout_seconds=MIGRATION_RPC_TIMEOUT_SECONDS,
        )
        measured["transfer_and_stage"] = precise_elapsed_ms(phase_started)
        if response.status >= 400:
            return self._record_error(routing, migration, response)
        try:
            destination_snapshot = validate_staged_migration_metadata(
                response.json(),
                expected_schema=storage_schema,
                source_snapshot=storage_snapshot,
            )
        except ValueError as exc:
            return self._record_error(
                routing,
                migration,
                error_message=f"destination returned invalid snapshot: {exc}",
            )
        return (
            routing.advance_sandbox_migration(
                migration.migration_id,
                expected_phases=expected_phases,
                phase="staged",
                storage_schema=storage_schema,
                snapshot_sha256=snapshot_sha256,
                storage_snapshot=destination_snapshot,
                source_fenced=source_fenced,
                error="",
            )
            or migration
        )

    def _advance_prepared(
        self,
        ex: MigrationExchange,
        routing: RoutingStore,
        migration: Any,
        measured: dict[str, float],
    ):
        return self._stage_destination(
            ex,
            routing,
            migration,
            measured,
            expected_phases={"prepared"},
            storage_schema=migration.storage_schema,
            snapshot_sha256=migration.snapshot_sha256,
            storage_snapshot=migration.storage_snapshot,
        )

    def _advance_staged(
        self,
        routing: RoutingStore,
        migration: Any,
        measured: dict[str, float],
    ):
        phase_started = time.monotonic()
        source_route = routing.get_sandbox_readonly(migration.sandbox_id)
        destination_route: SandboxRoute | None = None
        try:
            destination_route = build_migration_destination_route(source_route, migration)
            # Both the image and portable snapshot must be protected under
            # the destination owner before routing can point at it.
            self.registry_refs.ensure_route_reference(destination_route, touch=True)
        except (RegistryImageReferenceUnavailable, ValueError) as exc:
            if destination_route is not None and source_route is not None:
                self.registry_refs.release_route_reference(
                    destination_route, keep_route=source_route
                )
            return self._record_error(
                routing,
                migration,
                error_message=(
                    f"destination registry references could not be persisted: {exc}"
                ),
            )
        try:
            routed = routing.route_sandbox_migration(migration.migration_id)
        except BaseException:
            try:
                current_route = routing.get_sandbox_readonly(migration.sandbox_id)
            except BaseException:
                raise
            self.registry_refs.release_route_reference(
                destination_route, keep_route=current_route
            )
            raise
        measured["route_commit"] = precise_elapsed_ms(phase_started)
        if routed is None:
            self.registry_refs.release_route_reference(
                destination_route, keep_route=source_route
            )
            return self._record_error(
                routing,
                migration,
                error_message="sandbox route changed before migration commit",
            )
        migration, destination_route = routed
        self.registry_refs.release_route_reference(
            source_route, keep_route=destination_route
        )
        return migration

    def _advance_routed(
        self,
        ex: MigrationExchange,
        routing: RoutingStore,
        migration: Any,
        measured: dict[str, float],
        *,
        wake_on_complete: bool = False,
    ):
        phase_started = time.monotonic()
        response = ex._proxy_request(
            migration.destination_node_url,
            f"/v1/sandboxes/{quote(migration.sandbox_id, safe='')}/migration/activate",
            method="POST",
            body=json.dumps(
                {
                    "snapshot_sha256": migration.snapshot_sha256,
                    "migration_id": migration.migration_id,
                }
            ).encode("utf-8"),
            extra_headers={"Content-Type": "application/json"},
            timeout_seconds=MIGRATION_RPC_TIMEOUT_SECONDS,
        )
        measured["activate_destination"] = precise_elapsed_ms(phase_started)
        if response.status >= 400:
            return self._record_error(routing, migration, response)
        if not migration.source_fenced:
            measured["finalize_source"] = 0.0
            return (
                routing.complete_sandbox_migration(
                    migration.migration_id, wake_destination=wake_on_complete
                )
                or migration
            )
        return (
            routing.advance_sandbox_migration(
                migration.migration_id,
                expected_phases={"routed"},
                phase="activated",
                error="",
            )
            or migration
        )

    def _advance_activated(
        self,
        ex: MigrationExchange,
        routing: RoutingStore,
        migration: Any,
        measured: dict[str, float],
        *,
        wake_on_complete: bool,
    ):
        phase_started = time.monotonic()
        if not migration.source_fenced:
            measured["finalize_source"] = 0.0
            return (
                routing.complete_sandbox_migration(
                    migration.migration_id, wake_destination=wake_on_complete
                )
                or migration
            )
        response = ex._proxy_request(
            migration.source_node_url,
            f"/v1/sandboxes/{quote(migration.sandbox_id, safe='')}/migration/finalize",
            method="POST",
            body=json.dumps(
                {
                    "snapshot_sha256": migration.snapshot_sha256,
                    "migration_id": migration.migration_id,
                }
            ).encode("utf-8"),
            extra_headers={"Content-Type": "application/json"},
            timeout_seconds=MIGRATION_RPC_TIMEOUT_SECONDS,
        )
        measured["finalize_source"] = precise_elapsed_ms(phase_started)
        if response.status >= 400:
            return self._record_error(routing, migration, response)
        return (
            routing.complete_sandbox_migration(
                migration.migration_id, wake_destination=wake_on_complete
            )
            or migration
        )

    def advance(
        self,
        ex: MigrationExchange,
        migration: Any,
        *,
        timings_ms: dict[str, float] | None = None,
        wake_on_complete: bool = False,
    ):
        routing = self._routing(ex)
        advance_started = time.monotonic()
        measured = timings_ms if timings_ms is not None else {}
        if migration.phase == "planned":
            migration = self._advance_planned(ex, routing, migration, measured)
        if migration.phase == "prepared":
            migration = self._advance_prepared(ex, routing, migration, measured)
        if migration.phase == "staged":
            migration = self._advance_staged(routing, migration, measured)
        if migration.phase == "routed":
            migration = self._advance_routed(
                ex, routing, migration, measured, wake_on_complete=wake_on_complete
            )
        if migration.phase == "activated":
            migration = self._advance_activated(
                ex, routing, migration, measured, wake_on_complete=wake_on_complete
            )
        measured["protocol_total"] = precise_elapsed_ms(advance_started)
        return migration

    def cancel_migration(
        self,
        ex: MigrationExchange,
        sandbox_id: str,
        *,
        abort_migration: Callable[[Any], tuple[Any, str]] | None = None,
    ) -> None:
        routing = self._routing(ex)
        abort = abort_migration or (lambda migration: self.abort_migration(ex, migration))
        query = parse_qs(urlparse(ex.path).query, keep_blank_values=True)
        migration_id = (query.get("migration_id") or [""])[0].strip()
        migration = routing.get_sandbox_migration(migration_id)
        if migration is None or migration.sandbox_id != sandbox_id:
            ex._write_json(
                {"error": "sandbox migration not found"},
                status=HTTPStatus.NOT_FOUND,
            )
            return
        if migration.phase in {"routed", "activated"}:
            ex._write_json(
                {
                    "error": (
                        "migration routing is already committed; retry the "
                        "migration to finish it"
                    )
                },
                status=HTTPStatus.CONFLICT,
            )
            return
        if migration.phase == "complete":
            ex._write_json({"migration": migration.to_dict()})
            return
        migration, error_message = abort(migration)
        if error_message:
            ex._write_json(
                {
                    "error": error_message,
                    "migration": migration.to_dict(),
                    "retryable": True,
                },
                status=HTTPStatus.SERVICE_UNAVAILABLE,
            )
            return
        ex._write_json({"migration": migration.to_dict()})

    def abort_migration(
        self,
        ex: MigrationExchange,
        migration: Any,
    ) -> tuple[Any, str]:
        """Roll back an uncommitted migration using its durable journal."""
        routing = self._routing(ex)
        payload = json.dumps(
            {
                "snapshot_sha256": migration.snapshot_sha256,
                "migration_id": migration.migration_id,
            }
        ).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if migration.phase in {"prepared", "staged"}:
            destination = ex._proxy_request(
                migration.destination_node_url,
                f"/v1/sandboxes/{quote(migration.sandbox_id, safe='')}/migration/abort-import",
                method="POST",
                body=payload,
                extra_headers=headers,
                timeout_seconds=MIGRATION_RPC_TIMEOUT_SECONDS,
            )
            if destination.status >= 400:
                migration = self._record_error(routing, migration, destination)
                return migration, migration.error
        if migration.source_fenced:
            source = ex._proxy_request(
                migration.source_node_url,
                f"/v1/sandboxes/{quote(migration.sandbox_id, safe='')}/migration/abort",
                method="POST",
                body=payload,
                extra_headers=headers,
                timeout_seconds=MIGRATION_RPC_TIMEOUT_SECONDS,
            )
            if source.status >= 400:
                migration = self._record_error(routing, migration, source)
                return migration, migration.error
        migration = (
            routing.advance_sandbox_migration(
                migration.migration_id,
                expected_phases={migration.phase},
                phase="complete",
                error="cancelled before route commit",
            )
            or migration
        )
        return migration, ""

    def resolve_for_delete(
        self,
        ex: MigrationExchange,
        sandbox_id: str,
        *,
        advance: Callable[[Any], Any] | None = None,
        abort_migration: Callable[[Any], tuple[Any, str]] | None = None,
    ) -> str:
        """Finish or roll back migration journals before replaying deletion."""
        routing = self._routing(ex)
        advance_fn = advance or (lambda migration: self.advance(ex, migration))
        abort = abort_migration or (lambda migration: self.abort_migration(ex, migration))
        active = [
            migration
            for migration in routing.sandbox_migrations(active_only=True)
            if migration.sandbox_id == sandbox_id
        ]
        for migration in active:
            if migration.phase in {"routed", "activated"}:
                migration = advance_fn(migration)
                if migration.phase != "complete":
                    return (
                        migration.error or "committed sandbox migration is incomplete"
                    )
                continue
            migration, error_message = abort(migration)
            if error_message:
                return error_message
        return ""
