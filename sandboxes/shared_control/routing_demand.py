"""Pending demand, image build demand, prepared capacity, and snapshot loading for RoutingStore."""

from __future__ import annotations

from datetime import datetime, timedelta
import json
from typing import Any, Iterable

from .. import routing as _routing
from ..models import GpuSpec, ResourceQuantity, SandboxDemand
from .routing_tx import TableSpec, transactional


DEMAND_TABLES: dict[str, TableSpec[Any]] = {
    "pending": TableSpec(
        table="pending",
        pk="sandbox_id",
        columns=(
            "sandbox_id", "resources_json", "created_at", "updated_at", "attempts",
            "generation", "operation_id", "spec_hash", "failure_reason",
            "resource_class", "gpu_json",
        ),
        from_row=_routing._pending_from_row,
        encoders={
            "resources_json": lambda item: _routing._resources_json(item.resources),
            "gpu_json": lambda item: json.dumps(item.gpu.to_dict(), sort_keys=True) if item.gpu is not None else "",
        },
        has_expires_at=False,
    ),
    "image_builds": TableSpec(
        table="image_builds",
        pk="image_id",
        columns=("image_id", "tag", "created_at", "updated_at", "attempts"),
        from_row=_routing._image_build_from_row,
        has_expires_at=False,
    ),
    "prepared_capacity": TableSpec(
        table="prepared_capacity",
        pk="prepare_id",
        columns=(
            "prepare_id", "resources_json", "count", "created_at",
            "updated_at", "expires_at", "image",
        ),
        from_row=_routing._prepared_from_row,
        encoders={"resources_json": lambda item: _routing._resources_json(item.resources)},
        has_expires_at=True,
    ),
    "prepared_builders": TableSpec(
        table="prepared_builders",
        pk="prepare_id",
        columns=("prepare_id", "count", "created_at", "updated_at", "expires_at"),
        from_row=_routing._prepared_builder_from_row,
        has_expires_at=True,
    ),
}

_EXPIRED_SIGNAL_PREDICATE = """
    CASE WHEN pg_input_is_valid(COALESCE(NULLIF(updated_at,''),created_at),'timestamptz')
    THEN COALESCE(NULLIF(updated_at,''),created_at)::timestamptz END <= %s::timestamptz
"""


class RoutingDemandMixin:
    """Demand tables, prepared capacity claiming, expiry pruning, and full snapshot loads."""

    @transactional
    def load(self) -> _routing.RoutingState:
        """Prune expired signals and read one coherent routing snapshot."""
        with self._transaction() as conn:
            self._prune_expired_unlocked(conn, _routing.utc_now())
            return self._load_unlocked(conn)

    def load_metrics(self) -> _routing.RoutingState:
        """Load dashboard state without pruning."""
        with self._connect() as conn:
            return self._load_unlocked(conn)

    def _claim_prepared_capacity_unlocked(
        self,
        conn: Any,
        route: _routing.SandboxRoute,
    ) -> _routing.PreparedCapacityDemand | None:
        route_image = str(route.spec.get("image") or "").strip()
        now = _routing.utc_now()
        spec = DEMAND_TABLES["prepared_capacity"]
        matching = [
            item
            for item in spec.select_all(conn)
            if not item.is_expired(now)
            and item.resources == route.resources
            and (not item.image or item.image == route_image)
        ]
        if not matching:
            return None
        selected = min(
            matching,
            key=lambda item: (
                0 if item.image == route_image and item.image else 1,
                item.created_at,
                item.prepare_id,
            ),
        )
        if selected.count <= 1:
            conn.execute(
                "DELETE FROM prepared_capacity WHERE prepare_id = %s",
                (selected.prepare_id,),
            )
        else:
            spec.upsert(
                conn,
                _routing.PreparedCapacityDemand(
                    prepare_id=selected.prepare_id,
                    resources=selected.resources,
                    count=selected.count - 1,
                    created_at=selected.created_at,
                    updated_at=now.isoformat(),
                    expires_at=selected.expires_at,
                    image=selected.image,
                ),
            )
        return selected

    def _active_demand_unlocked(self, kind: str, now: datetime) -> dict[str, Any]:
        spec = DEMAND_TABLES[kind]
        with self._transaction() as conn:
            if spec.has_expires_at:
                conn.execute(f"DELETE FROM {spec.table} WHERE expires_at <= %s", (now.isoformat(),))
            items = {getattr(item, spec.pk): item for item in spec.select_all(conn)}
            if not spec.has_expires_at:
                expired = [key for key, item in items.items() if item.is_expired(now)]
                if expired:
                    conn.execute(f"DELETE FROM {spec.table} WHERE {spec.pk} = ANY(%s)", (expired,))
                    expired_set = set(expired)
                    items = {key: item for key, item in items.items() if key not in expired_set}
        return items

    def _consume_demand(
        self,
        kind: str,
        match_cols: tuple[str, ...],
        items: Iterable[Any] | None = None,
    ) -> list[Any]:
        spec = DEMAND_TABLES[kind]
        active = self._active_demand_unlocked(kind, _routing.utc_now())
        if not active:
            return []
        targets = list(items) if items is not None else list(active.values())
        if not targets:
            return []
        where = " AND ".join(f"{col} = %s" for col in match_cols)
        sql = f"DELETE FROM {spec.table} WHERE {where}"
        consumed: list[Any] = []
        with self._transaction() as conn:
            for item in targets:
                cursor = conn.execute(sql, tuple(getattr(item, col) for col in match_cols))
                if cursor.rowcount:
                    consumed.append(item)
        return consumed

    def _delete_demand(self, kind: str, key: str) -> Any:
        spec = DEMAND_TABLES[kind]
        with self._transaction() as conn:
            existing = spec.get(conn, key)
            conn.execute(f"DELETE FROM {spec.table} WHERE {spec.pk} = %s", (key,))
        return existing

    def get_pending(self, sandbox_id: str) -> _routing.PendingSandboxDemand | None:
        with self._connect() as conn:
            return DEMAND_TABLES["pending"].get(conn, sandbox_id)

    @transactional
    def upsert_pending(
        self, sandbox_id: str, resources: ResourceQuantity, **kwargs: Any,
    ) -> None:
        with self._transaction() as conn:
            self._upsert_pending_unlocked(conn, sandbox_id, resources, now=_routing.utc_now(), **kwargs)

    @transactional
    def upsert_pending_with_demand(
        self, sandbox_id: str, resources: ResourceQuantity, **kwargs: Any,
    ) -> tuple[_routing.PendingSandboxDemand, SandboxDemand]:
        """Persist pending demand and return aggregate demand in one transaction."""
        now_datetime = _routing.utc_now()
        with self._transaction() as conn:
            stored = self._upsert_pending_unlocked(conn, sandbox_id, resources, now=now_datetime, **kwargs)
            self._prune_expired_unlocked(conn, now_datetime)
            return stored, self._sandbox_demand_unlocked(conn, now_datetime)

    @transactional
    def clear_pending(self, sandbox_id: str) -> None:
        with self._transaction() as conn:
            conn.execute("DELETE FROM pending WHERE sandbox_id = %s", (sandbox_id,))

    @transactional
    def consume_pending_demand(
        self,
        items: Iterable[_routing.PendingSandboxDemand] | None = None,
    ) -> list[_routing.PendingSandboxDemand]:
        return self._consume_demand("pending", ("sandbox_id", "updated_at", "attempts"), items)

    @transactional
    def pending_sandboxes(self) -> list[_routing.PendingSandboxDemand]:
        return list(self._active_demand_unlocked("pending", _routing.utc_now()).values())

    @transactional
    def upsert_pending_image_build(self, image_id: str, tag: str) -> None:
        now = _routing.utc_now().isoformat()
        spec = DEMAND_TABLES["image_builds"]
        with self._transaction() as conn:
            existing = spec.get(conn, image_id)
            stored = _routing.PendingImageBuildDemand(
                image_id=image_id,
                tag=tag,
                created_at=existing.created_at if existing else now,
                updated_at=now,
                attempts=(existing.attempts + 1) if existing else 1,
            )
            spec.upsert(conn, stored)

    @transactional
    def clear_pending_image_build(self, image_id: str) -> None:
        with self._transaction() as conn:
            conn.execute("DELETE FROM image_builds WHERE image_id = %s", (image_id,))

    @transactional
    def consume_pending_image_builds(
        self,
        items: Iterable[_routing.PendingImageBuildDemand] | None = None,
    ) -> list[_routing.PendingImageBuildDemand]:
        return self._consume_demand("image_builds", ("image_id", "tag", "updated_at", "attempts"), items)

    @transactional
    def upsert_prepared_capacity(
        self,
        prepare_id: str,
        resources: ResourceQuantity,
        *,
        count: int,
        ttl_seconds: int,
        image: str = "",
    ) -> _routing.PreparedCapacityDemand:
        now = _routing.utc_now()
        spec = DEMAND_TABLES["prepared_capacity"]
        with self._transaction() as conn:
            existing = spec.get(conn, prepare_id)
            stored = _routing.PreparedCapacityDemand(
                prepare_id=prepare_id,
                resources=resources,
                count=count,
                created_at=existing.created_at if existing else now.isoformat(),
                updated_at=now.isoformat(),
                expires_at=(now + timedelta(seconds=max(1, ttl_seconds))).isoformat(),
                image=image.strip(),
            )
            spec.upsert(conn, stored)
        return stored

    @transactional
    def delete_prepared_capacity(
        self, prepare_id: str
    ) -> _routing.PreparedCapacityDemand | None:
        return self._delete_demand("prepared_capacity", prepare_id)

    @transactional
    def prepared_capacity(self) -> list[_routing.PreparedCapacityDemand]:
        return list(self._active_demand_unlocked("prepared_capacity", _routing.utc_now()).values())

    @transactional
    def upsert_prepared_builder(
        self,
        prepare_id: str,
        *,
        count: int,
        ttl_seconds: int,
    ) -> _routing.PreparedBuilderDemand:
        now = _routing.utc_now()
        spec = DEMAND_TABLES["prepared_builders"]
        with self._transaction() as conn:
            existing = spec.get(conn, prepare_id)
            stored = _routing.PreparedBuilderDemand(
                prepare_id=prepare_id,
                count=max(1, count),
                created_at=existing.created_at if existing else now.isoformat(),
                updated_at=now.isoformat(),
                expires_at=(now + timedelta(seconds=max(1, ttl_seconds))).isoformat(),
            )
            spec.upsert(conn, stored)
        return stored

    @transactional
    def delete_prepared_builder(self, prepare_id: str) -> _routing.PreparedBuilderDemand | None:
        return self._delete_demand("prepared_builders", prepare_id)

    @transactional
    def prepared_builders(self) -> list[_routing.PreparedBuilderDemand]:
        return list(self._active_demand_unlocked("prepared_builders", _routing.utc_now()).values())

    @transactional
    def consume_prepared_builders(
        self,
        items: Iterable[_routing.PreparedBuilderDemand] | None = None,
    ) -> list[_routing.PreparedBuilderDemand]:
        return self._consume_demand("prepared_builders", ("prepare_id", "count", "updated_at", "expires_at"), items)

    @transactional
    def prepared_builder_count(self) -> int:
        return sum(
            item.count
            for item in self._active_demand_unlocked("prepared_builders", _routing.utc_now()).values()
        )

    @transactional
    def pending_image_build_count(self) -> int:
        return len(self._active_demand_unlocked("image_builds", _routing.utc_now()))

    @transactional
    def pending_demand(self) -> SandboxDemand:
        now = _routing.utc_now()
        with self._transaction() as conn:
            self._prune_expired_unlocked(conn, now)
            return self._sandbox_demand_unlocked(conn, now)

    def _prune_expired_unlocked(self, conn: Any, now: datetime) -> None:
        pending_cutoff = (
            now - timedelta(seconds=_routing.PENDING_DEMAND_TTL_SECONDS)
        ).isoformat()
        for table in ("pending", "image_builds"):
            conn.execute(
                f"DELETE FROM {table} WHERE {_EXPIRED_SIGNAL_PREDICATE}",
                (pending_cutoff,),
            )
        timestamp = now.isoformat()
        conn.execute("DELETE FROM prepared_capacity WHERE expires_at <= %s", (timestamp,))
        conn.execute("DELETE FROM prepared_builders WHERE expires_at <= %s", (timestamp,))
        terminal_cutoff = (
            now - timedelta(seconds=_routing.PROGRAM_TERMINAL_RETENTION_SECONDS)
        ).isoformat()
        conn.execute("DELETE FROM sandbox_losses WHERE lost_at <= %s", (terminal_cutoff,))
        conn.execute(
            "DELETE FROM program_requests WHERE state = 'terminal' AND updated_at <= %s",
            (terminal_cutoff,),
        )

    def _load_demand_table_unlocked(self, conn: Any, kind: str) -> dict[str, Any]:
        spec = DEMAND_TABLES[kind]
        return {getattr(item, spec.pk): item for item in spec.select_all(conn)}

    def _sandbox_demand_unlocked(self, conn: Any, now: datetime) -> SandboxDemand:
        return _routing._build_sandbox_demand(
            self._load_demand_table_unlocked(conn, "pending").values(),
            self._load_demand_table_unlocked(conn, "prepared_capacity").values(),
            lookup_route=lambda sid: self._get_sandbox_unlocked(conn, sid),
            now=now,
            include_owner_image=False,
        )

    def _load_unlocked(self, conn: Any) -> _routing.RoutingState:
        return _routing.RoutingState(
            sandboxes={
                route.sandbox_id: route
                for route in self._select_all_sandboxes_unlocked(conn)
            },
            pending=self._load_demand_table_unlocked(conn, "pending"),
            image_builds=self._load_demand_table_unlocked(conn, "image_builds"),
            prepared=self._load_demand_table_unlocked(conn, "prepared_capacity"),
            prepared_builders=self._load_demand_table_unlocked(conn, "prepared_builders"),
        )

    def _upsert_pending_unlocked(
        self, conn: Any, sandbox_id: str, resources: ResourceQuantity, **kwargs: Any,
    ) -> _routing.PendingSandboxDemand:
        spec = DEMAND_TABLES["pending"]
        stored = self._pending_update(spec.get(conn, sandbox_id), sandbox_id, resources, **kwargs)
        spec.upsert(conn, stored)
        return stored

    def _upsert_create_demand(
        self, conn: Any, members: dict[str, _routing.SandboxRoute | None],
        resources: ResourceQuantity, **kwargs: Any,
    ) -> None:
        spec = DEMAND_TABLES["pending"]
        rows = conn.execute(
            f"{spec.select_sql} WHERE sandbox_id = ANY(%s) ORDER BY sandbox_id FOR UPDATE",
            (list(members),),
        )
        existing = {row["sandbox_id"]: spec.from_row(row) for row in rows}
        now = _routing.utc_now()
        updates = (
            self._pending_update(
                existing.get(sid), sid, resources, now=now,
                generation=route.generation if route else 0,
                operation_id=route.create_operation_id if route else "",
                spec_hash=route.spec_hash if route else "", **kwargs,
            )
            for sid, route in members.items()
        )
        if len(members) == 1:
            spec.upsert(conn, next(updates))
        else:
            with conn.cursor() as cursor:
                cursor.executemany(spec.upsert_sql, (spec.params(item) for item in updates))

    @staticmethod
    def _pending_update(
        existing: _routing.PendingSandboxDemand | None, sandbox_id: str, resources: ResourceQuantity,
        *,
        now: datetime,
        generation: int = 0,
        operation_id: str = "",
        spec_hash: str = "",
        failure_reason: str = "",
        resource_class: str = "shared",
        gpu: GpuSpec | None = None,
    ) -> _routing.PendingSandboxDemand:
        timestamp = now.isoformat()
        same_incarnation = bool(
            existing is not None
            and existing.generation == max(0, generation)
            and existing.operation_id == operation_id
            and existing.spec_hash == spec_hash
        )
        normalized_class = (
            resource_class.strip() if resource_class and resource_class.strip() else "shared"
        )
        return _routing.PendingSandboxDemand(
            sandbox_id=sandbox_id,
            resources=resources,
            created_at=(
                existing.created_at if same_incarnation and existing else timestamp
            ),
            updated_at=timestamp,
            attempts=(existing.attempts + 1) if same_incarnation and existing else 1,
            generation=max(0, generation),
            operation_id=operation_id.strip(),
            spec_hash=spec_hash.strip(),
            failure_reason=failure_reason.strip(),
            resource_class=normalized_class,
            gpu=gpu,
        )
