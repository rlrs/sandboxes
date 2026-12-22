"""Chunk store M2: the environment root the gateway dispatches for an image.

Stored in the shared PostgreSQL control schema. A row is keyed by the pinned
(annotated) manifest digest and moves converted -> switched -> released, or
back to reverted; every change is journaled so a wave can be reverted from the
journal (docs/images.md).

OCI release (plan §5.4) deletes a released image's manifest, and with it every
tag. ``image_tags`` remembers those tags first, so a tag still resolves to the
pinned digest; the digest itself resolves from its ``released`` row.
"""
from pathlib import Path
import time

from ..environment_artifact import require_digest
from ..routing import open_routing_store

TRANSITIONS = {"converted": {"switched", "reverted"}, "switched": {"released", "reverted"},
               "reverted": {"switched"}, "released": set()}
DISPATCHED = ("switched", "released")
# Retention keeps these new roots; a reverted one too, so the switch can follow
# again without reconversion.
LIVE = ("converted", "switched", "released", "reverted")
COLUMNS = ("repository", "manifest_digest", "config_digest", "old_root", "new_root", "wave", "state",
           "build_input", "updated")


def _resolve_routing(source):
    return open_routing_store(Path(source)) if isinstance(source, (str, Path)) else source


def retention_view(routing_source):
    """(roots retention keeps for their rows alone, toolkit roots and
    compositions included, images whose annotation no longer counts)."""
    if isinstance(routing_source, (str, Path)) and not Path(routing_source).exists():
        return set(), set()
    routing = _resolve_routing(routing_source)
    from .toolkits import ToolkitStore
    toolkit_roots = ToolkitStore(routing).live_roots()
    store = ImageRootsStore(routing)
    return store.live_roots() | toolkit_roots, {(row["repository"], row["manifest_digest"])
                                                for state in DISPATCHED for row in store.rows(state=state)}


def released_lookup(routing_source):
    """(repository, tag, digest) -> whether a missing manifest's tag or digest
    names a released image; always False when no routing authority exists."""
    store = (None if isinstance(routing_source, (str, Path)) and not Path(routing_source).exists()
             else ImageRootsStore(routing_source))
    return lambda repository, tag, digest="": bool(store and (
        store.released_digest(repository, tag) or digest and store.released_digest(repository, digest)))


class ImageRootsStore:
    def __init__(self, source):
        self._routing = _resolve_routing(source)
        self.path = Path(self._routing.path)

    def get(self, repository, manifest_digest):
        with self._routing.read_connection() as db:
            row = db.execute(f"SELECT {', '.join(COLUMNS)} FROM image_roots WHERE repository = %s AND "
                             "manifest_digest = %s", (repository, manifest_digest)).fetchone()
        return None if row is None else dict(row)

    def dispatch_root(self, repository, manifest_digest):
        """The root to dispatch, or None while the annotation still decides."""
        row = self.get(repository, manifest_digest)
        return row["new_root"] if row is not None and row["state"] in DISPATCHED else None

    def released_digest(self, repository, reference):
        """The pinned digest of a ``released`` image named by ``reference`` (its
        digest or a remembered tag), or "". Callers ask only once the registry
        has no manifest for ``reference``: a tag pushed again there wins."""
        with self._routing.read_connection() as db:
            if not reference.startswith("sha256:"):
                row = db.execute("SELECT manifest_digest FROM image_tags WHERE repository = %s AND tag = %s",
                                 (repository, reference)).fetchone()
                if row is None:
                    return ""
                reference = row[0]
            row = db.execute("SELECT state FROM image_roots WHERE repository = %s AND manifest_digest = %s",
                             (repository, reference)).fetchone()
        return reference if row is not None and row[0] == "released" else ""

    def record_tags(self, repository, manifest_digest, tags):
        rows = [(repository, tag, manifest_digest, time.time()) for tag in tags]
        if not rows:
            return
        with self._routing.advisory_transaction("image-roots") as db:
            with db.cursor() as cur:
                cur.executemany(
                    "INSERT INTO image_tags (repository, tag, manifest_digest, recorded) VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (repository, tag) DO UPDATE "
                    "SET manifest_digest = EXCLUDED.manifest_digest, recorded = EXCLUDED.recorded",
                    rows,
                )

    def oci_released(self):
        with self._routing.read_connection() as db:
            return {(repository, digest): layer_bytes for repository, digest, layer_bytes in db.execute(
                "SELECT repository, manifest_digest, layer_bytes FROM image_oci_releases").fetchall()}

    def mark_oci_released(self, repository, manifest_digest, *, layer_bytes, detail=""):
        """The image's OCI manifest is gone from the registry (journaled)."""
        with self._routing.advisory_transaction("image-roots") as db:
            row = db.execute("SELECT state, new_root FROM image_roots WHERE repository = %s AND manifest_digest = %s",
                             (repository, manifest_digest)).fetchone()
            if row is None or row[0] != "released":
                raise ValueError(f"{repository}@{manifest_digest} is not released")
            db.execute(
                "INSERT INTO image_oci_releases (repository, manifest_digest, layer_bytes, released) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (repository, manifest_digest) DO UPDATE "
                "SET layer_bytes = EXCLUDED.layer_bytes, released = EXCLUDED.released",
                (repository, manifest_digest, int(layer_bytes), time.time()),
            )
            self._journal(db, repository, manifest_digest, "released", "released", row[1], "oci released " + detail)

    def live_roots(self):
        with self._routing.read_connection() as db:
            return {row[0] for row in db.execute(
                "SELECT new_root FROM image_roots WHERE state = ANY(%s)", (list(LIVE),)).fetchall()}

    def rows(self, *, wave=None, state=None):
        query, args = f"SELECT {', '.join(COLUMNS)} FROM image_roots WHERE TRUE", []
        for column, value in (("wave", wave), ("state", state)):
            if value is not None:
                query, args = query + f" AND {column} = %s", args + [value]
        with self._routing.read_connection() as db:
            return [dict(row) for row in db.execute(query + " ORDER BY repository", args).fetchall()]

    def record_converted(self, repository, manifest_digest, *, config_digest, old_root, new_root, wave,
                         build_input, detail=""):
        """A verified conversion. A converted or reverted row may be replaced
        (a reconversion); a dispatched one may not."""
        for digest in (manifest_digest, config_digest, old_root, new_root):
            require_digest(digest)
        with self._routing.advisory_transaction("image-roots") as db:
            current = db.execute("SELECT state FROM image_roots WHERE repository = %s AND manifest_digest = %s",
                                 (repository, manifest_digest)).fetchone()
            if current is not None and current[0] in DISPATCHED:
                raise ValueError(f"{repository}@{manifest_digest} is {current[0]}; revert it first")
            db.execute(
                "INSERT INTO image_roots "
                "(repository, manifest_digest, config_digest, old_root, new_root, wave, state, build_input, updated) "
                "VALUES (%s, %s, %s, %s, %s, %s, 'converted', %s, %s) "
                "ON CONFLICT (repository, manifest_digest) DO UPDATE SET "
                "config_digest = EXCLUDED.config_digest, old_root = EXCLUDED.old_root, "
                "new_root = EXCLUDED.new_root, wave = EXCLUDED.wave, state = 'converted', "
                "build_input = EXCLUDED.build_input, updated = EXCLUDED.updated",
                (repository, manifest_digest, config_digest, old_root, new_root, str(wave),
                 int(bool(build_input)), time.time()),
            )
            self._journal(db, repository, manifest_digest, current and current[0], "converted", new_root, detail)

    def release_built_root(self, repository, manifest_digest, state, *, detail):
        """Finish a verified import or recipe publication, preserving the journal."""
        steps = {"converted": ("switched", "released"), "switched": ("released",)}
        for next_state in steps.get(state, ()):
            self.transition(repository, manifest_digest, next_state, detail=detail)

    def transition(self, repository, manifest_digest, to_state, *, detail=""):
        with self._routing.advisory_transaction("image-roots") as db:
            row = db.execute("SELECT state, new_root FROM image_roots WHERE repository = %s AND manifest_digest = %s",
                             (repository, manifest_digest)).fetchone()
            if row is None:
                raise KeyError(f"{repository}@{manifest_digest} has no image_roots row")
            if to_state not in TRANSITIONS[row[0]]:
                raise ValueError(f"{repository}@{manifest_digest}: {row[0]} cannot become {to_state}")
            db.execute("UPDATE image_roots SET state = %s, updated = %s WHERE repository = %s AND manifest_digest = %s",
                       (to_state, time.time(), repository, manifest_digest))
            self._journal(db, repository, manifest_digest, row[0], to_state, row[1], detail)

    def journal(self, repository=None):
        query = "SELECT seq, at, repository, manifest_digest, from_state, to_state, new_root, detail FROM " \
                "image_roots_journal" + (" WHERE repository = %s" if repository else "") + " ORDER BY seq"
        with self._routing.read_connection() as db:
            return [tuple(row) for row in db.execute(query, (repository,) if repository else ()).fetchall()]

    @staticmethod
    def _journal(db, repository, manifest_digest, from_state, to_state, new_root, detail):
        db.execute("INSERT INTO image_roots_journal (at, repository, manifest_digest, from_state, to_state, "
                   "new_root, detail) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                   (time.time(), repository, manifest_digest, from_state, to_state, new_root, detail))
