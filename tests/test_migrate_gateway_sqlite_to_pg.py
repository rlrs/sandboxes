from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from scripts.ops.migrate_gateway_sqlite_to_pg import migrate_gateway_sqlite_to_pg
from sandboxes.gateway.image_recipes import ImageRecipeStore
from sandboxes.gateway.image_resolution import GatewayImageStore
from sandboxes.gateway.image_roots import ImageRootsStore
from sandboxes.gateway.toolkits import ToolkitStore
from sandboxes.managed_registry import RegistryUsageStore
from tests.support import routing_store_for

TEST_TIER = "contract"

ROOT_A = "sha256:" + "a" * 64
ROOT_B = "sha256:" + "b" * 64
DIGEST_1 = "sha256:" + "1" * 64
DIGEST_2 = "sha256:" + "2" * 64


class TestMigrateGatewaySqliteToPg(unittest.TestCase):
    def test_migrates_all_five_sqlite_stores_idempotently(self) -> None:
        with tempfile.TemporaryDirectory() as raw_dir:
            state_dir = Path(raw_dir)
            routes_path = state_dir / "routes.sqlite"
            routing = routing_store_for(self, routes_path)

            # 1. image-recipes.sqlite3
            with sqlite3.connect(state_dir / "image-recipes.sqlite3") as db:
                db.executescript(
                    """
                    CREATE TABLE recipes (
                        name TEXT PRIMARY KEY, image_id TEXT NOT NULL, retention TEXT NOT NULL,
                        registered REAL NOT NULL, environment TEXT, source TEXT NOT NULL DEFAULT '{}'
                    );
                    CREATE TABLE recipe_images (
                        image_id TEXT PRIMARY KEY, recipe_sha256 TEXT NOT NULL, recipe TEXT NOT NULL,
                        state TEXT NOT NULL DEFAULT 'absent', build_id TEXT, error TEXT,
                        attempts INTEGER NOT NULL DEFAULT 0, changed REAL NOT NULL,
                        oci TEXT NOT NULL DEFAULT 'present', kind TEXT NOT NULL DEFAULT 'build', base TEXT
                    );
                    CREATE TABLE name_tasks (
                        environment TEXT NOT NULL, task_id TEXT NOT NULL, name TEXT NOT NULL,
                        PRIMARY KEY (environment, task_id)
                    );
                    """
                )
                db.execute(
                    "INSERT INTO recipes VALUES (?, ?, ?, ?, ?, ?)",
                    ("env-a/task-1", "img-1", "keep", 100.0, "env-a", '{"k":"v"}'),
                )
                db.execute(
                    "INSERT INTO recipe_images VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("img-1", "a" * 64, '{"dockerfile":"FROM alpine\\n"}', "ready", None, None, 1, 100.0, "present", "build", None),
                )
                db.execute(
                    "INSERT INTO name_tasks VALUES (?, ?, ?)",
                    ("env-a", "task-1", "env-a/task-1"),
                )

            # 2. image-roots.sqlite3
            with sqlite3.connect(state_dir / "image-roots.sqlite3") as db:
                db.executescript(
                    """
                    CREATE TABLE image_roots (
                        repository TEXT NOT NULL, manifest_digest TEXT NOT NULL, config_digest TEXT NOT NULL,
                        old_root TEXT NOT NULL, new_root TEXT NOT NULL, wave TEXT NOT NULL, state TEXT NOT NULL,
                        build_input INTEGER NOT NULL, updated REAL NOT NULL,
                        PRIMARY KEY (repository, manifest_digest)
                    );
                    CREATE TABLE image_roots_journal (
                        seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL, repository TEXT NOT NULL,
                        manifest_digest TEXT NOT NULL, from_state TEXT, to_state TEXT NOT NULL,
                        new_root TEXT NOT NULL, detail TEXT NOT NULL
                    );
                    CREATE TABLE image_tags (
                        repository TEXT NOT NULL, tag TEXT NOT NULL, manifest_digest TEXT NOT NULL,
                        recorded REAL NOT NULL, PRIMARY KEY (repository, tag)
                    );
                    CREATE TABLE image_oci_releases (
                        repository TEXT NOT NULL, manifest_digest TEXT NOT NULL, layer_bytes INTEGER NOT NULL,
                        released REAL NOT NULL, PRIMARY KEY (repository, manifest_digest)
                    );
                    """
                )
                db.execute(
                    "INSERT INTO image_roots VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("ucloud-managed/demo", DIGEST_1, DIGEST_2, "", ROOT_A, "w1", "released", 0, 200.0),
                )
                db.execute(
                    "INSERT INTO image_roots_journal (seq, at, repository, manifest_digest, from_state, to_state, new_root, detail) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (42, 200.0, "ucloud-managed/demo", DIGEST_1, None, "cutover", ROOT_A, "migrated"),
                )
                db.execute(
                    "INSERT INTO image_tags VALUES (?, ?, ?, ?)",
                    ("ucloud-managed/demo", "latest", DIGEST_1, 200.0),
                )
                db.execute(
                    "INSERT INTO image_oci_releases VALUES (?, ?, ?, ?)",
                    ("ucloud-managed/demo", DIGEST_1, 123456, 201.0),
                )

            # 3. images.sqlite
            with sqlite3.connect(state_dir / "images.sqlite") as db:
                db.execute(
                    "CREATE TABLE image_state_v1_images (record_id TEXT PRIMARY KEY, record_json TEXT NOT NULL)"
                )
                record = {
                    "id": "img-cat-1",
                    "tag": "ucloud-managed/demo:latest",
                    "source": "build",
                    "state": "ready",
                    "created_at": "2026-12-13T00:00:00Z",
                    "updated_at": "2026-12-13T00:00:00Z",
                    "labels": {},
                    "pushed": True,
                    "manifest_digest": DIGEST_1,
                }
                db.execute(
                    "INSERT INTO image_state_v1_images VALUES (?, ?)",
                    ("img-cat-1", json.dumps(record)),
                )

            # 4. registry-usage.sqlite
            with sqlite3.connect(state_dir / "registry-usage.sqlite") as db:
                db.executescript(
                    """
                    CREATE TABLE registry_meta (singleton INTEGER PRIMARY KEY, generation INTEGER NOT NULL);
                    CREATE TABLE registry_images (image_ref TEXT NOT NULL, repository TEXT NOT NULL, tag TEXT NOT NULL, last_used_at TEXT NOT NULL, PRIMARY KEY (repository, tag));
                    CREATE TABLE registry_leases (repository TEXT NOT NULL, tag TEXT NOT NULL, owner TEXT NOT NULL, acquired_at TEXT NOT NULL, renewed_at TEXT NOT NULL, expires_at TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY (repository, tag, owner));
                    """
                )
                db.execute("INSERT INTO registry_meta VALUES (1, 17)")
                db.execute(
                    "INSERT INTO registry_images VALUES (?, ?, ?, ?)",
                    ("reg:5000/ucloud-managed/demo:latest", "ucloud-managed/demo", "latest", "2026-12-13T00:00:00Z"),
                )
                db.execute(
                    "INSERT INTO registry_leases VALUES (?, ?, ?, ?, ?, ?, ?)",
                    ("ucloud-managed/demo", "latest", "owner-1", "2026-12-13T00:00:00Z", "2026-12-13T00:00:00Z", "2026-12-13T01:00:00Z", DIGEST_1),
                )

            # 5. toolkits.sqlite3
            with sqlite3.connect(state_dir / "toolkits.sqlite3") as db:
                db.executescript(
                    """
                    CREATE TABLE toolkits (name TEXT NOT NULL, tag TEXT NOT NULL, root TEXT NOT NULL, recorded REAL NOT NULL, PRIMARY KEY (name, tag));
                    CREATE TABLE toolkit_roots (name TEXT NOT NULL, root TEXT NOT NULL, recorded REAL NOT NULL, PRIMARY KEY (name, root));
                    CREATE TABLE toolkit_compositions (image_root TEXT NOT NULL, toolkits TEXT NOT NULL, root TEXT NOT NULL, recorded REAL NOT NULL, PRIMARY KEY (image_root, toolkits));
                    """
                )
                db.execute("INSERT INTO toolkits VALUES (?, ?, ?, ?)", ("vf-agents", "latest", ROOT_A, 300.0))
                db.execute("INSERT INTO toolkit_roots VALUES (?, ?, ?)", ("vf-agents", ROOT_A, 300.0))
                db.execute("INSERT INTO toolkit_compositions VALUES (?, ?, ?, ?)", (ROOT_B, "vf-agents@" + ROOT_A, ROOT_A, 300.0))

            first = migrate_gateway_sqlite_to_pg(state_dir)
            second = migrate_gateway_sqlite_to_pg(state_dir)

            self.assertEqual(first["tables"]["gateway_images"]["pg_rows_after"], 1)
            self.assertEqual(second["tables"]["gateway_images"]["pg_rows_after"], 1)
            self.assertEqual(first["tables"]["registry_meta"]["pg_generation_after"], 17)
            self.assertEqual(second["tables"]["registry_meta"]["pg_generation_after"], 17)

            # Verify through the real PostgreSQL-backed store classes
            images = GatewayImageStore(routing)
            img = images.get("img-cat-1")
            self.assertIsNotNone(img)
            self.assertEqual(img.tag, "ucloud-managed/demo:latest")

            toolkits = ToolkitStore(routing)
            self.assertEqual(toolkits.resolve("vf-agents", "latest"), ROOT_A)
            self.assertTrue(toolkits.known("vf-agents", ROOT_A))
            self.assertEqual(toolkits.composition(ROOT_B, "vf-agents@" + ROOT_A), ROOT_A)

            roots = ImageRootsStore(routing)
            row = roots.get("ucloud-managed/demo", DIGEST_1)
            self.assertIsNotNone(row)
            self.assertEqual(row["new_root"], ROOT_A)
            self.assertEqual(roots.released_digest("ucloud-managed/demo", "latest"), DIGEST_1)
            # Confirm image_roots_journal sequence was advanced past 42
            with routing.advisory_transaction("verify-seq") as conn:
                new_seq = conn.execute(
                    "INSERT INTO image_roots_journal (at, repository, manifest_digest, from_state, to_state, new_root, detail) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING seq",
                    (202.0, "ucloud-managed/demo", DIGEST_1, "cutover", "cutover", ROOT_A, "after"),
                ).fetchone()[0]
            self.assertGreater(new_seq, 42)

            recipes = ImageRecipeStore(routing)
            found = recipes.lookup(["env-a/task-1"])
            self.assertIn("env-a/task-1", found)
            self.assertEqual(found["env-a/task-1"]["image_id"], "img-1")
            self.assertEqual(recipes.task_ids("env-a")[0], ["task-1"])

            refs = RegistryUsageStore(routing)
            snap = refs.snapshot(now=datetime(2026, 12, 13, 0, 30, tzinfo=timezone.utc))
            self.assertEqual(snap.generation, 17)
            self.assertEqual(len(snap.records), 1)
            self.assertEqual(len(snap.leases), 1)


if __name__ == "__main__":
    unittest.main()
