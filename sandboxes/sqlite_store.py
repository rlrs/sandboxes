"""Shared private-file SQLite helper for simple gateway metadata stores."""
from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3


def ensure_private_sqlite_file(path: Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    os.close(os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600))
    return path


class SqliteFileStore:
    """Base for simple gateway SQLite stores using a private 0600 file."""

    def __init__(self, path: Path | str, schema_sql: str, *, wal: bool = False) -> None:
        self.path = ensure_private_sqlite_file(Path(path))
        self._wal = wal
        db = sqlite3.connect(self.path, timeout=30)
        try:
            if wal:
                db.execute("PRAGMA journal_mode = WAL")
            db.executescript(schema_sql)
        finally:
            db.close()

    @contextmanager
    def _db(self, *, write: bool = True):
        if self._wal:
            db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
            try:
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                try:
                    yield db
                except BaseException:
                    db.execute("ROLLBACK")
                    raise
                db.execute("COMMIT")
            finally:
                db.close()
        else:
            db = sqlite3.connect(self.path, timeout=30)
            try:
                with db:
                    yield db
            finally:
                db.close()
