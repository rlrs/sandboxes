#!/usr/bin/env python3
"""Migrate legacy gateway SQLite catalogs into the PostgreSQL routing schema.

Copies existing rows from the five gateway SQLite databases retired in v0.12.0
into the additive PostgreSQL tables in the shared routing schema:
  - image-recipes.sqlite3  -> recipes, recipe_images, name_tasks
  - image-roots.sqlite3    -> image_roots, image_roots_journal, image_tags, image_oci_releases
  - images.sqlite          -> gateway_images (from image_state_v1_images)
  - registry-usage.sqlite  -> registry_meta, registry_images, registry_leases
  - toolkits.sqlite3       -> toolkits, toolkit_roots, toolkit_compositions

Idempotent: safe to re-run (uses ON CONFLICT DO NOTHING, GREATEST for
registry_meta.generation, and advances image_roots_journal's sequence).
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from typing import Any

from psycopg import sql

from sandboxes.routing import open_routing_store


@dataclass(frozen=True)
class TableCopySpec:
    sqlite_file: str
    sqlite_table: str
    pg_table: str
    columns: tuple[str, ...]
    sequence_column: str | None = None


TABLE_SPECS: tuple[TableCopySpec, ...] = (
    TableCopySpec(
        "image-recipes.sqlite3",
        "recipes",
        "recipes",
        ("name", "image_id", "retention", "registered", "environment", "source"),
    ),
    TableCopySpec(
        "image-recipes.sqlite3",
        "recipe_images",
        "recipe_images",
        (
            "image_id",
            "recipe_sha256",
            "recipe",
            "state",
            "build_id",
            "error",
            "attempts",
            "changed",
            "oci",
            "kind",
            "base",
        ),
    ),
    TableCopySpec(
        "image-recipes.sqlite3",
        "name_tasks",
        "name_tasks",
        ("environment", "task_id", "name"),
    ),
    TableCopySpec(
        "image-roots.sqlite3",
        "image_roots",
        "image_roots",
        (
            "repository",
            "manifest_digest",
            "config_digest",
            "old_root",
            "new_root",
            "wave",
            "state",
            "build_input",
            "updated",
        ),
    ),
    TableCopySpec(
        "image-roots.sqlite3",
        "image_roots_journal",
        "image_roots_journal",
        (
            "seq",
            "at",
            "repository",
            "manifest_digest",
            "from_state",
            "to_state",
            "new_root",
            "detail",
        ),
        sequence_column="seq",
    ),
    TableCopySpec(
        "image-roots.sqlite3",
        "image_tags",
        "image_tags",
        ("repository", "tag", "manifest_digest", "recorded"),
    ),
    TableCopySpec(
        "image-roots.sqlite3",
        "image_oci_releases",
        "image_oci_releases",
        ("repository", "manifest_digest", "layer_bytes", "released"),
    ),
    TableCopySpec(
        "images.sqlite",
        "image_state_v1_images",
        "gateway_images",
        ("record_id", "record_json"),
    ),
    TableCopySpec(
        "registry-usage.sqlite",
        "registry_images",
        "registry_images",
        ("image_ref", "repository", "tag", "last_used_at"),
    ),
    TableCopySpec(
        "registry-usage.sqlite",
        "registry_leases",
        "registry_leases",
        (
            "repository",
            "tag",
            "owner",
            "acquired_at",
            "renewed_at",
            "expires_at",
            "digest",
        ),
    ),
    TableCopySpec(
        "toolkits.sqlite3",
        "toolkits",
        "toolkits",
        ("name", "tag", "root", "recorded"),
    ),
    TableCopySpec(
        "toolkits.sqlite3",
        "toolkit_roots",
        "toolkit_roots",
        ("name", "root", "recorded"),
    ),
    TableCopySpec(
        "toolkits.sqlite3",
        "toolkit_compositions",
        "toolkit_compositions",
        ("image_root", "toolkits", "root", "recorded"),
    ),
)


def _sqlite_has_table(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchone()
    return row is not None


def _copy_table(
    sqlite_conn: sqlite3.Connection, pg_conn: Any, spec: TableCopySpec
) -> dict[str, int]:
    pg_ident = sql.Identifier(spec.pg_table)
    col_idents = sql.SQL(", ").join(sql.Identifier(col) for col in spec.columns)

    before = int(
        pg_conn.execute(sql.SQL("SELECT count(*) FROM {}").format(pg_ident)).fetchone()[0]
    )
    if not _sqlite_has_table(sqlite_conn, spec.sqlite_table):
        return {"sqlite_rows": 0, "pg_rows_before": before, "pg_rows_after": before}

    sqlite_cols = ", ".join(f'"{col}"' for col in spec.columns)
    cur = sqlite_conn.execute(f'SELECT {sqlite_cols} FROM "{spec.sqlite_table}"')

    pg_conn.execute(
        sql.SQL(
            "CREATE TEMP TABLE _mig_stage (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP"
        ).format(pg_ident)
    )
    sqlite_rows = 0
    with pg_conn.cursor() as pg_cur:
        with pg_cur.copy(
            sql.SQL("COPY _mig_stage ({}) FROM STDIN").format(col_idents)
        ) as copy:
            while True:
                batch = cur.fetchmany(4096)
                if not batch:
                    break
                for row in batch:
                    copy.write_row(row)
                sqlite_rows += len(batch)

    pg_conn.execute(
        sql.SQL(
            "INSERT INTO {} ({cols}) SELECT {cols} FROM _mig_stage ON CONFLICT DO NOTHING"
        ).format(pg_ident, cols=col_idents)
    )
    if spec.sequence_column is not None:
        pg_conn.execute(
            sql.SQL(
                "SELECT setval("
                "pg_get_serial_sequence({table_lit}, {col_lit}), "
                "COALESCE((SELECT MAX({col_id}) FROM {table_id}), 1), "
                "(SELECT COUNT(*) > 0 FROM {table_id}))"
            ).format(
                table_lit=sql.Literal(spec.pg_table),
                col_lit=sql.Literal(spec.sequence_column),
                col_id=sql.Identifier(spec.sequence_column),
                table_id=pg_ident,
            )
        )
    after = int(
        pg_conn.execute(sql.SQL("SELECT count(*) FROM {}").format(pg_ident)).fetchone()[0]
    )
    return {
        "sqlite_rows": sqlite_rows,
        "pg_rows_before": before,
        "pg_rows_after": after,
    }


def _copy_registry_meta(sqlite_conn: sqlite3.Connection, pg_conn: Any) -> dict[str, int]:
    before = int(
        pg_conn.execute("SELECT generation FROM registry_meta WHERE singleton = TRUE").fetchone()[0]
    )
    if not _sqlite_has_table(sqlite_conn, "registry_meta"):
        return {"sqlite_generation": 0, "pg_generation_before": before, "pg_generation_after": before}
    row = sqlite_conn.execute(
        "SELECT generation FROM registry_meta WHERE singleton = 1"
    ).fetchone()
    generation = int(row[0]) if row is not None else 0
    pg_conn.execute(
        "INSERT INTO registry_meta (singleton, generation) VALUES (TRUE, %s) "
        "ON CONFLICT (singleton) DO UPDATE SET generation = GREATEST(registry_meta.generation, EXCLUDED.generation)",
        (generation,),
    )
    after = int(
        pg_conn.execute("SELECT generation FROM registry_meta WHERE singleton = TRUE").fetchone()[0]
    )
    return {
        "sqlite_generation": generation,
        "pg_generation_before": before,
        "pg_generation_after": after,
    }


def migrate_gateway_sqlite_to_pg(
    state_dir: Path,
    *,
    routes_file: Path | None = None,
) -> dict[str, Any]:
    state_root = Path(state_dir)
    descriptor = routes_file if routes_file is not None else state_root / "routes.sqlite"
    routing = open_routing_store(descriptor)

    summary: dict[str, Any] = {"state_dir": str(state_root), "tables": {}}
    opened: dict[str, sqlite3.Connection] = {}
    try:
        for spec in TABLE_SPECS:
            db_path = state_root / spec.sqlite_file
            if not db_path.is_file() or db_path.stat().st_size == 0:
                summary["tables"][spec.pg_table] = {"skipped": f"missing {spec.sqlite_file}"}
                continue
            if spec.sqlite_file not in opened:
                opened[spec.sqlite_file] = sqlite3.connect(str(db_path))
            with routing.advisory_transaction(f"sqlite-migrate:{spec.pg_table}") as pg_conn:
                summary["tables"][spec.pg_table] = _copy_table(
                    opened[spec.sqlite_file], pg_conn, spec
                )

        reg_path = state_root / "registry-usage.sqlite"
        if reg_path.is_file() and reg_path.stat().st_size > 0:
            if "registry-usage.sqlite" not in opened:
                opened["registry-usage.sqlite"] = sqlite3.connect(str(reg_path))
            with routing.advisory_transaction("sqlite-migrate:registry_meta") as pg_conn:
                summary["tables"]["registry_meta"] = _copy_registry_meta(
                    opened["registry-usage.sqlite"], pg_conn
                )
        else:
            summary["tables"]["registry_meta"] = {"skipped": "missing registry-usage.sqlite"}
    finally:
        for conn in opened.values():
            conn.close()
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=Path("/var/lib/ucloud-sandboxes/state"),
        help="Gateway state directory holding legacy SQLite files and routes.sqlite",
    )
    parser.add_argument(
        "--routes-file",
        type=Path,
        default=None,
        help="Override path to PostgreSQL routing descriptor (default: <state-dir>/routes.sqlite)",
    )
    args = parser.parse_args(argv)
    result = migrate_gateway_sqlite_to_pg(args.state_dir, routes_file=args.routes_file)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
