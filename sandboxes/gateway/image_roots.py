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

    @staticmethod
    def _row(db, key):
        row = db.execute(f"SELECT {', '.join(COLUMNS)} FROM image_roots WHERE repository = %s AND "
                         "manifest_digest = %s", key).fetchone()
        return dict(row) if row is not None else None

    def get(self, repository, manifest_digest):
        with self._routing.read_connection() as db:
            return self._row(db, (repository, manifest_digest))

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

    @staticmethod
    def _tags(db, key, tags):
        with db.cursor() as cur:
            cur.executemany(
                "INSERT INTO image_tags (repository, tag, manifest_digest, recorded) VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (repository, tag) DO UPDATE "
                "SET manifest_digest = EXCLUDED.manifest_digest, recorded = EXCLUDED.recorded "
                "WHERE image_tags.manifest_digest <> EXCLUDED.manifest_digest",
                [(key[0], tag, key[1], time.time()) for tag in tags],
            )

    def record_tags(self, repository, manifest_digest, tags):
        if tags:
            with self._routing.advisory_transaction("image-roots") as db:
                self._tags(db, (repository, manifest_digest), tags)

    def oci_released(self):
        with self._routing.read_connection() as db:
            return {(repository, digest): layer_bytes for repository, digest, layer_bytes in db.execute(
                "SELECT repository, manifest_digest, layer_bytes FROM image_oci_releases").fetchall()}

    def _release(self, db, key, root, size, detail):
        updated = db.execute(
            "INSERT INTO image_oci_releases (repository, manifest_digest, layer_bytes, released) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT (repository, manifest_digest) DO UPDATE "
            "SET layer_bytes = EXCLUDED.layer_bytes, released = EXCLUDED.released "
            "WHERE image_oci_releases.layer_bytes <> EXCLUDED.layer_bytes",
            (*key, int(size), time.time()),
        )
        if updated.rowcount:
            self._journal(db, *key, "released", "released", root, "oci released " + detail)

    def mark_oci_released(self, repository, manifest_digest, *, layer_bytes, detail=""):
        """The image's OCI manifest is gone from the registry (journaled)."""
        key = repository, manifest_digest
        with self._routing.advisory_transaction("image-roots") as db:
            row = self._row(db, key)
            if row is None or row["state"] != "released":
                raise ValueError(f"{repository}@{manifest_digest} is not released")
            self._release(db, key, row["new_root"], layer_bytes, detail)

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

    def publish(self, repository, manifest_digest, *, root, config_digest, wave, direct_tag=None):
        """Publish a verified build once. Finish interrupted legacy switches without
        overwriting a migration or undoing an operator's revert. A direct import
        has no registry manifest, so its alias and release must commit with its root.
        """
        key = repository, manifest_digest
        for digest in (manifest_digest, config_digest, root):
            require_digest(digest)
        with self._routing.advisory_transaction("image-roots") as db:
            row = self._row(db, key)
            if row is None:
                self._converted(db, key, None, config_digest, root, root, wave, False, wave)
                state = "converted"
            else:
                state, root = row["state"], row["new_root"]
            if state == "reverted":
                return False
            if state == "converted":
                self._advance(db, key, state, "switched", root, wave)
                state = "switched"
            if state == "switched":
                self._advance(db, key, state, "released", root, wave)
            if direct_tag is not None:
                self._tags(db, key, [direct_tag])
                self._release(db, key, root, 0, "direct-rafs")
            return True

    def record_converted(self, repository, manifest_digest, *, config_digest, old_root, new_root, wave,
                         build_input, detail=""):
        """A migration can reconvert a converted or reverted row until dispatch."""
        key = repository, manifest_digest
        for digest in (manifest_digest, config_digest, old_root, new_root):
            require_digest(digest)
        with self._routing.advisory_transaction("image-roots") as db:
            row = self._row(db, key)
            self._converted(db, key, row and row["state"], config_digest, old_root, new_root, wave, build_input, detail)

    def _converted(self, db, key, state, config, old, new, wave, build_input, detail):
        if state in DISPATCHED:
            raise ValueError(f"{key[0]}@{key[1]} is {state}; revert it first")
        db.execute(
            "INSERT INTO image_roots "
            "(repository, manifest_digest, config_digest, old_root, new_root, wave, state, build_input, updated) "
            "VALUES (%s, %s, %s, %s, %s, %s, 'converted', %s, %s) "
            "ON CONFLICT (repository, manifest_digest) DO UPDATE SET "
            "config_digest = EXCLUDED.config_digest, old_root = EXCLUDED.old_root, "
            "new_root = EXCLUDED.new_root, wave = EXCLUDED.wave, state = 'converted', "
            "build_input = EXCLUDED.build_input, updated = EXCLUDED.updated",
            (*key, config, old, new, str(wave), int(bool(build_input)), time.time()),
        )
        self._journal(db, *key, state, "converted", new, detail)

    def transition(self, repository, manifest_digest, to_state, *, detail=""):
        key = repository, manifest_digest
        with self._routing.advisory_transaction("image-roots") as db:
            row = self._row(db, key)
            if row is None:
                raise KeyError(f"{repository}@{manifest_digest} has no image_roots row")
            self._advance(db, key, row["state"], to_state, row["new_root"], detail)

    def _advance(self, db, key, state, target, root, detail):
        if target not in TRANSITIONS[state]:
            raise ValueError(f"{key[0]}@{key[1]}: {state} cannot become {target}")
        db.execute("UPDATE image_roots SET state = %s, updated = %s WHERE repository = %s AND manifest_digest = %s",
                   (target, time.time(), *key))
        self._journal(db, *key, state, target, root, detail)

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
