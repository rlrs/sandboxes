"""Image recipes: names a trainer asks for, built on demand or ahead (C2.7).

Training names images (``prime/primeintellect/tmax:task_…``) and never sends
recipes. ``image-recipes.sqlite3``, beside ``image-roots.sqlite3``, maps each
registered name to a recipe: an uploaded build context, its Dockerfile path and
build arguments. Identical recipes share one gateway-managed image id,
``recipe-<sha40>``, so a recipe is built once whatever names it carries.

``ensure`` reports each name as ``ready`` (with the reference a sandbox uses),
``building``, ``queued`` (no builder slot yet), ``failed`` or ``unknown``, and
submits builds for the missing ones through the gateway's ordinary build path,
where prepared foundations and regenerated bases apply. It is idempotent and
cheap, so a trainer calls it for the next step's tasks and polls it; a create
naming a recipe that is not built calls it too and answers retryable 503.

Build records live on builders and vanish with them, so the store keeps its own:
one row per image id, claimed atomically before a submission, so the gateway's
processes never submit one image twice.

Retention: ``pinned`` images stay registry-leased (a corpus built ahead);
``cached`` ones age out as any managed image does and are rebuilt on demand.

A builder build ends in the chunk store; ensure then
releases the image's OCI copy, as the M2 waves did for the corpus, but per
image: it can always be rebuilt from its recipe, so no regeneration receipt.

The store is also the gateway's index of training image names
(docs/images.md). A name is either a recipe (built as above) or
``prepared``: an image already in the chunk store, ready from registration.
Each name carries its environment, the dataset tasks that use it and where it
came from, so the index answers what a trainer may sample: ``task_ids``.
"""
from dataclasses import dataclass
import hashlib
import json
import logging
from pathlib import Path
import re
import threading
import time
from typing import Any

from ..chunk_index import DEADLINE_EXCEEDED, TRANSPORT_FAILURE
from ..routing import open_routing_store

_LOG = logging.getLogger(__name__)

RETENTIONS = ("pinned", "cached")
MAX_RECIPES_PER_REQUEST = 1000
MAX_ENSURE_NAMES = 1000
MAX_NAME_BYTES = 512
# Submissions per ensure call: each costs a context sync and a builder round
# trip; the rest report queued and go out on the next call.
MAX_SUBMITS_PER_ENSURE = 32
# A failed build is retried after this long, at most FAILURE_ATTEMPTS times in
# all: network failures pass, recipe rot does not.
FAILURE_BACKOFF_SECONDS = 600
FAILURE_ATTEMPTS = 3
# A failure of the build machinery, not of the recipe (sandbox builds' errors
# from the chunk store, S3 or the registry): retried soon, 30 s doubling up to
# FAILURE_BACKOFF_SECONDS, at most INFRASTRUCTURE_ATTEMPTS times in all. An
# object-store outage window (minutes) then neither keeps a first-use build's
# rollouts waiting 10 minutes nor uses up the recipe's attempts.
INFRASTRUCTURE_ERROR = "sandbox build infrastructure:"
# Builder builds report the chunk store client's own transport failures as they
# read (a timeout reaching the chunk index or S3): infrastructure too.
INFRASTRUCTURE_PREFIXES = (INFRASTRUCTURE_ERROR, TRANSPORT_FAILURE, DEADLINE_EXCEEDED)
_INFRASTRUCTURE_SQL = "(" + " OR ".join(["starts_with(COALESCE(i.error, ''), %s)"] * len(INFRASTRUCTURE_PREFIXES)) + ")"
INFRASTRUCTURE_BACKOFF_SECONDS = 30
INFRASTRUCTURE_ATTEMPTS = 6
# The index's reads settle builds that finished since their last ensure, at most
# this often per process.
SETTLE_INTERVAL_SECONDS = 10.0
# A submitted build no builder knows about (its builder went away) is
# resubmitted after this long.
LOST_BUILD_SECONDS = 180
# OCI releases per ensure call; the rest wait for a later call.
MAX_RELEASES = 64
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/:@+-]*")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
# A prepared image: a managed repository at a manifest digest, without the
# registry host (hosts move; the gateway adds its own).
_PREPARED = re.compile(r"[a-z0-9][a-z0-9._/-]*@sha256:[0-9a-f]{64}")
_ENVIRONMENT = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
MAX_TASKS_PER_NAME = 100_000
MAX_TASK_ID_BYTES = 512
MAX_SOURCE_BYTES = 4096
# What a name's image is doing, as the index reports it.
NAME_STATES = ("ready", "building", "not_built", "retrying", "failed")


class RecipeError(ValueError):
    """A recipe registration or ensure request this gateway refuses."""


def recipe_identity(recipe):
    """(sha256 hex, image id) of a recipe's build inputs; names are not inputs."""
    if recipe.get("prepared_reference"):
        digest = hashlib.sha256(json.dumps({"prepared_reference": recipe["prepared_reference"]}).encode()).hexdigest()
        return digest, f"prepared-{digest[:40]}"
    document = {key: recipe[key] for key in ("context_archive_digest", "dockerfile", "build_args")}
    digest = hashlib.sha256(json.dumps(document, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return digest, f"recipe-{digest[:40]}"


def retry_policy(error, attempts):
    """(attempt limit, backoff seconds) after a build failed with ``error`` on
    its ``attempts``-th attempt."""
    if (error or "").startswith(INFRASTRUCTURE_PREFIXES):
        backoff = INFRASTRUCTURE_BACKOFF_SECONDS * 2 ** max(0, attempts - 1)
        return INFRASTRUCTURE_ATTEMPTS, min(FAILURE_BACKOFF_SECONDS, backoff)
    return FAILURE_ATTEMPTS, FAILURE_BACKOFF_SECONDS


def name_state(kind, state, attempts, error=None):
    """The index's state of a name from its image's row (NAME_STATES)."""
    if kind == "prepared":  # Ready from registration; failed once the chunk store lost it.
        return "failed" if state == "failed" else "ready"
    if state == "ready":
        return "ready"
    if state in ("submitting", "building"):
        return "building"
    if state == "failed":
        return "failed" if attempts >= retry_policy(error, attempts)[0] else "retrying"
    return "not_built"


def _index_fields(raw, name):
    """environment, tasks and source: what the index knows about a name."""
    environment = raw.get("environment")
    if environment is not None and (not isinstance(environment, str) or not _ENVIRONMENT.fullmatch(environment)):
        raise RecipeError(f"{name}: environment must be a short lowercase name")
    tasks = raw.get("tasks", [])
    if (not isinstance(tasks, list) or len(tasks) > MAX_TASKS_PER_NAME
            or not all(isinstance(t, str) and t and len(t.encode()) <= MAX_TASK_ID_BYTES for t in tasks)):
        raise RecipeError(f"{name}: tasks must be a list of task ids")
    if tasks and environment is None:
        raise RecipeError(f"{name}: tasks need an environment")
    source = raw.get("source", {})
    if not isinstance(source, dict) or len(json.dumps(source)) > MAX_SOURCE_BYTES:
        raise RecipeError(f"{name}: source must be a small object")
    return {"environment": environment, "tasks": sorted(set(tasks)), "source": source}


def validate_recipe(raw):
    """A registration row: {name, context_archive_digest, context_archive_size,
    dockerfile?, build_args?, retention?}."""
    if not isinstance(raw, dict):
        raise RecipeError("each recipe must be an object")
    unknown = set(raw) - {"name", "context_archive_digest", "context_archive_size", "dockerfile", "build_args",
                          "retention", "prepared_reference", "environment", "tasks", "source"}
    if unknown:
        raise RecipeError(f"unknown recipe fields: {sorted(unknown)}")
    name = raw.get("name")
    if not isinstance(name, str) or len(name.encode()) > MAX_NAME_BYTES or not _NAME.fullmatch(name):
        raise RecipeError(f"recipe name {name!r} is invalid")
    index = _index_fields(raw, name)
    if "prepared_reference" in raw:
        reference = raw["prepared_reference"]
        if set(raw) & {"context_archive_digest", "context_archive_size", "dockerfile", "build_args"}:
            raise RecipeError(f"{name}: a prepared image has no build inputs")
        if not isinstance(reference, str) or not _PREPARED.fullmatch(reference):
            raise RecipeError(f"{name}: prepared_reference must be <repository>@sha256:<64 hex>, without a host")
        retention = raw.get("retention", "cached")
        if retention not in RETENTIONS:
            raise RecipeError(f"{name}: retention must be one of {RETENTIONS}")
        return {"name": name, "prepared_reference": reference, "retention": retention, **index}
    digest = raw.get("context_archive_digest")
    if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
        raise RecipeError(f"{name}: context_archive_digest must be sha256:<64 hex>")
    size = raw.get("context_archive_size")
    if type(size) is not int or size <= 0:
        raise RecipeError(f"{name}: context_archive_size must be a positive integer")
    dockerfile = raw.get("dockerfile", "Dockerfile")
    if not isinstance(dockerfile, str) or not dockerfile or dockerfile.startswith("/") or ".." in dockerfile.split("/"):
        raise RecipeError(f"{name}: dockerfile must be a relative path inside the context")
    build_args = raw.get("build_args", {})
    if not isinstance(build_args, dict) or not all(isinstance(k, str) and isinstance(v, str)
                                                   for k, v in build_args.items()):
        raise RecipeError(f"{name}: build_args must map strings to strings")
    retention = raw.get("retention", "cached")
    if retention not in RETENTIONS:
        raise RecipeError(f"{name}: retention must be one of {RETENTIONS}")
    return {"name": name, "context_archive_digest": digest, "context_archive_size": size,
            "dockerfile": dockerfile, "build_args": dict(sorted(build_args.items())), "retention": retention, **index}


def _copy_context_if_missing(src, dst, digest, size, *, touch_dst: bool = False):
    try:
        existing = dst.size_and_touch(digest) if touch_dst else dst.size(digest)
        if existing == size:
            return
    except (FileNotFoundError, ValueError):
        pass
    with src.open(digest) as reader:
        dst.put_with_status(digest, reader, content_length=size)


def keep_context(uploads, kept, digest, size):
    """Copy an uploaded build context into the recipes' own store, which never
    expires (uploads age out after a day; a recipe may wait much longer)."""
    _copy_context_if_missing(uploads, kept, digest, size)


def restore_context(kept, uploads, digest, size):
    """Put a recipe's context back where builds read it, when it aged out."""
    _copy_context_if_missing(kept, uploads, digest, size, touch_dst=True)


def build_payload(recipe):
    """The /v1/images/build payload that builds ``recipe`` (gateway-managed tag)."""
    return {"id": recipe["image_id"], "context_path": ".", "dockerfile": recipe["dockerfile"],
            "context_archive_digest": recipe["context_archive_digest"],
            "context_archive_size": recipe["context_archive_size"], "context_archive_format": "tar.gz",
            "build_args": dict(recipe["build_args"]), "labels": {"ucloud-sandboxes.recipe": recipe["recipe_sha256"]},
            "push": True, "wait": False}  # Submit and return: ensure polls; never hold a request for a build.


class ImageRecipeStore:
    def __init__(self, source):
        self._routing = open_routing_store(Path(source)) if isinstance(source, (str, Path)) else source
        self.path = Path(self._routing.path)

    def register(self, recipes, *, now=None):
        """Upsert validated recipes; returns [{name, image_id, changed}]. A name
        whose recipe changes points at the new image id; the old image stays.
        A name's environment, source and tasks are replaced by the new ones;
        a task moves to the name that registered it last."""
        now = time.time() if now is None else now
        out = []
        with self._routing.advisory_transaction("image-recipes") as db:
            for recipe in recipes:
                sha, image_id = recipe_identity(recipe)
                if recipe.get("prepared_reference"):
                    kind, stored, state = "prepared", {"reference": recipe["prepared_reference"]}, "ready"
                else:
                    kind, state = "build", "absent"
                    stored = {key: recipe[key] for key in ("context_archive_digest", "context_archive_size",
                                                             "dockerfile", "build_args")}
                db.execute(
                    "INSERT INTO recipe_images (image_id, recipe_sha256, recipe, state, changed, kind) "
                    "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (image_id) DO NOTHING",
                    (image_id, sha, json.dumps(stored, sort_keys=True), state, now, kind),
                )
                if recipe.get("base"):
                    db.execute("UPDATE recipe_images SET base = %s WHERE image_id = %s",
                               (json.dumps(recipe["base"], sort_keys=True), image_id))
                environment, source = recipe.get("environment"), json.dumps(recipe.get("source") or {}, sort_keys=True)
                row = db.execute("SELECT image_id, retention, environment, source, registered FROM recipes "
                                 "WHERE name = %s", (recipe["name"],)).fetchone()
                changed = row is None or (row[0], row[1]) != (image_id, recipe["retention"])
                if changed or (row[2], row[3]) != (environment, source):
                    db.execute(
                        "INSERT INTO recipes (name, image_id, retention, registered, environment, source) "
                        "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (name) DO UPDATE SET "
                        "image_id = EXCLUDED.image_id, retention = EXCLUDED.retention, "
                        "registered = EXCLUDED.registered, environment = EXCLUDED.environment, "
                        "source = EXCLUDED.source",
                        (recipe["name"], image_id, recipe["retention"], now if changed else row[4],
                         environment, source),
                    )
                tasks = recipe.get("tasks") or []
                if tasks or row is not None:
                    db.execute("DELETE FROM name_tasks WHERE name = %s", (recipe["name"],))
                    if tasks:
                        with db.cursor() as cur:
                            cur.executemany(
                                "INSERT INTO name_tasks (environment, task_id, name) VALUES (%s, %s, %s) "
                                "ON CONFLICT (environment, task_id) DO UPDATE SET name = EXCLUDED.name",
                                [(environment, task, recipe["name"]) for task in tasks],
                            )
                out.append({"name": recipe["name"], "image_id": image_id, "changed": changed})
        return out

    def lookup(self, names):
        """{name: recipe} for the registered names among ``names``."""
        names = list(dict.fromkeys(names))
        if not names:
            return {}
        found = {}
        with self._routing.read_connection() as db:
            for start in range(0, len(names), 500):
                chunk = names[start:start + 500]
                rows = db.execute(
                    "SELECT r.name, r.image_id, r.retention, i.recipe_sha256, i.recipe, i.state, i.build_id, "
                    "i.error, i.attempts, i.changed, i.oci, i.kind, r.environment, r.source, i.base "
                    "FROM recipes r JOIN recipe_images i USING (image_id) "
                    "WHERE r.name = ANY(%s)",
                    (chunk,),
                ).fetchall()
                for (name, image_id, retention, sha, recipe, state, build_id, error, attempts, changed, oci, kind,
                     environment, source, base) in rows:
                    found[name] = {**json.loads(recipe), "name": name, "image_id": image_id, "retention": retention,
                                   "recipe_sha256": sha, "state": state, "build_id": build_id, "error": error,
                                   "attempts": attempts, "changed": changed, "oci": oci, "kind": kind,
                                   "environment": environment, "source": json.loads(source or "{}"),
                                   "base": json.loads(base) if base else None}
        return found

    def has(self, name):
        with self._routing.read_connection() as db:
            return db.execute("SELECT 1 FROM recipes WHERE name = %s", (name,)).fetchone() is not None

    def claim(self, image_id, *, now=None):
        """Take the right to submit ``image_id``'s build; False when another
        process holds it, it is still backing off, or it failed for good."""
        now = time.time() if now is None else now
        with self._routing.advisory_transaction("image-recipes") as db:
            row = db.execute("SELECT state, attempts, changed, error FROM recipe_images WHERE image_id = %s",
                             (image_id,)).fetchone()
            if row is None:
                return False
            state, attempts, changed, error = row
            if state == "submitting" and now - changed < LOST_BUILD_SECONDS:
                return False
            if state == "building" and now - changed < LOST_BUILD_SECONDS:
                return False
            if state == "failed":
                limit, backoff = retry_policy(error, attempts)
                if attempts >= limit or now - changed < backoff:
                    return False
            db.execute("UPDATE recipe_images SET state = 'submitting', changed = %s WHERE image_id = %s",
                       (now, image_id))
            return True

    def record(self, image_id, state, *, build_id=None, error=None, attempt=False, now=None):
        now = time.time() if now is None else now
        with self._routing.advisory_transaction("image-recipes") as db:
            db.execute("UPDATE recipe_images SET state = %s, build_id = COALESCE(%s, build_id), error = %s, "
                       "attempts = attempts + %s, changed = %s WHERE image_id = %s",
                       (state, build_id, error, int(attempt), now, image_id))

    def touch(self, image_id, *, now=None):
        """A build seen alive on its builder: not lost."""
        with self._routing.advisory_transaction("image-recipes") as db:
            db.execute("UPDATE recipe_images SET changed = %s WHERE image_id = %s AND state = 'building'",
                       (time.time() if now is None else now, image_id))

    def mark_oci(self, image_id, oci):
        with self._routing.advisory_transaction("image-recipes") as db:
            db.execute("UPDATE recipe_images SET oci = %s WHERE image_id = %s", (oci, image_id))

    def building_names(self, limit=500):
        """One name per image whose row says its build is running."""
        with self._routing.read_connection() as db:
            return [row[0] for row in db.execute(
                "SELECT MIN(r.name) FROM recipes r JOIN recipe_images i USING (image_id) "
                "WHERE i.state = 'building' AND i.build_id IS NOT NULL GROUP BY i.image_id LIMIT %s",
                (limit,),
            ).fetchall()]

    def counts(self):
        with self._routing.read_connection() as db:
            return {"names": db.execute("SELECT COUNT(*) FROM recipes").fetchone()[0],
                    "images": {row[0]: row[1] for row in db.execute(
                        "SELECT state, COUNT(*) FROM recipe_images GROUP BY state").fetchall()}}

    # --- The index's views (docs/images.md) ---

    def summary(self):
        """{environment: {names, tasks, prepared, recipes, states: {state: names}}};
        names registered without an environment count under "(none)"."""
        out = {}
        with self._routing.read_connection() as db:
            for environment, kind, state, attempts, infrastructure, names in db.execute(
                    "SELECT r.environment, i.kind, i.state, i.attempts, "
                    f"{_INFRASTRUCTURE_SQL}, COUNT(*) FROM recipes r JOIN recipe_images i USING (image_id) "
                    "GROUP BY 1, 2, 3, 4, 5",
                    INFRASTRUCTURE_PREFIXES).fetchall():
                row = out.setdefault(environment or "(none)", {"names": 0, "tasks": 0, "prepared": 0, "recipes": 0,
                                                               "states": dict.fromkeys(NAME_STATES, 0)})
                row["names"] += names
                row["prepared" if kind == "prepared" else "recipes"] += names
                error = INFRASTRUCTURE_ERROR if infrastructure else None
                row["states"][name_state(kind, state, attempts, error)] += names
            for environment, tasks in db.execute("SELECT environment, COUNT(*) FROM name_tasks GROUP BY 1").fetchall():
                if environment in out:
                    out[environment]["tasks"] = tasks
        return dict(sorted(out.items()))

    def names(self, *, environment=None, state=None, after="", limit=500):
        """Names in order after ``after``, filtered by environment and NAME_STATES
        state: [{name, environment, kind, state}] and the next cursor (None at the end)."""
        if state is not None and state not in NAME_STATES:
            raise RecipeError(f"state must be one of {NAME_STATES}")
        limit = max(1, min(int(limit), 5000))
        query = ("SELECT r.name, r.environment, i.kind, i.state, i.attempts, i.error FROM recipes r "
                 "JOIN recipe_images i USING (image_id) WHERE r.name > %s")
        args = [after or ""]
        if environment is not None:
            query += " AND r.environment = %s"
            args.append(environment)
        query += " ORDER BY r.name"
        rows, cursor = [], None
        with self._routing.read_connection() as db:
            for name, env, kind, image_state, attempts, error in db.execute(query, args).fetchall():
                current = name_state(kind, image_state, attempts, error)
                if state is not None and current != state:
                    continue
                if len(rows) == limit:
                    cursor = rows[-1]["name"]
                    break
                rows.append({"name": name, "environment": env, "kind": kind, "state": current})
        return rows, cursor

    def detail(self, name):
        """Everything the index knows about one name, or None."""
        recipe = self.lookup([name]).get(name)
        if recipe is None:
            return None
        with self._routing.read_connection() as db:
            tasks = [row[0] for row in db.execute(
                "SELECT task_id FROM name_tasks WHERE name = %s ORDER BY task_id LIMIT 101", (name,)).fetchall()]
            total = db.execute("SELECT COUNT(*) FROM name_tasks WHERE name = %s", (name,)).fetchone()[0]
            aliases = [row[0] for row in db.execute(
                "SELECT name FROM recipes WHERE image_id = %s AND name != %s ORDER BY name LIMIT 20",
                (recipe["image_id"], name)).fetchall()]
        made = ({"prepared_reference": recipe["reference"]} if recipe["kind"] == "prepared" else
                {"base": recipe["base"], **{key: recipe[key] for key in ("context_archive_digest",
                                                                         "context_archive_size", "dockerfile",
                                                                         "build_args")}})
        return {"name": name, "environment": recipe["environment"], "source": recipe["source"],
                "kind": recipe["kind"], "state": name_state(recipe["kind"], recipe["state"], recipe["attempts"], recipe["error"]),
                "image_id": recipe["image_id"], **made, "build_id": recipe["build_id"], "error": recipe["error"],
                "attempts": recipe["attempts"], "retention": recipe["retention"], "tasks": total,
                "task_ids": tasks[:100], "other_names": aliases}

    def task_ids(self, environment):
        """The environment's task ids a trainer may sample: every task whose
        name is prepared or buildable, i.e. not failed for good. Returns
        (task ids, {excluded state: tasks})."""
        keep, excluded = [], {}
        with self._routing.read_connection() as db:
            for task, kind, state, attempts, error in db.execute(
                    "SELECT t.task_id, i.kind, i.state, i.attempts, i.error FROM name_tasks t JOIN recipes r USING (name) "
                    "JOIN recipe_images i USING (image_id) WHERE t.environment = %s ORDER BY t.task_id",
                    (environment,)).fetchall():
                current = name_state(kind, state, attempts, error)
                if current == "failed":
                    excluded[current] = excluded.get(current, 0) + 1
                else:
                    keep.append(task)
        return keep, excluded


@dataclass
class Submission:
    """What dispatching one build produced."""
    state: str  # building | queued | failed
    build_id: str | None = None
    error: str | None = None


_settle_guard = threading.Lock()
_last_settle = float("-inf")


class RecipeEnsurer:
    """Status and on-demand builds for registered names.

    ``resolve(image_id)``: the sandbox reference of a built image, or None.
    ``build_status(build_id)``: (status, build) from the builders, status None
    when no builder knows it. ``adopt(build)``: record a succeeded build's image
    with the gateway, so it resolves after its builder is gone.
    ``submit(payload)``: a Submission. ``protect(image_id)``: lease a pinned image.
    """

    def __init__(self, store, *, resolve, build_status, adopt, submit, protect=None, release=None, now=time.time,
                 max_submits=MAX_SUBMITS_PER_ENSURE, resolve_prepared=None):
        self.store, self.resolve, self.build_status, self.adopt = store, resolve, build_status, adopt
        self.submit, self.protect, self.release, self.now, self.max_submits = submit, protect, release, now, max_submits
        # ``resolve_prepared(repository@digest)``: the sandbox reference of a
        # prepared image while the chunk store holds it, else None.
        self.resolve_prepared = resolve_prepared

    def ensure(self, names):
        names = list(dict.fromkeys(names))
        if len(names) > MAX_ENSURE_NAMES:
            raise RecipeError(f"ensure takes at most {MAX_ENSURE_NAMES} names")
        recipes = self.store.lookup(names)
        by_image, out, submits = {}, {}, [self.max_submits]
        for name in names:
            recipe = recipes.get(name)
            if recipe is None:
                out[name] = {"state": "unknown"}
                continue
            if recipe["image_id"] not in by_image:
                by_image[recipe["image_id"]] = self._one(recipe, submits)
            out[name] = {"image_id": recipe["image_id"], **by_image[recipe["image_id"]]}
        self._release(recipes, by_image)
        return out

    def settle(self):
        """Bring rows still marked building up to date: a build that finished
        since its last ensure becomes ready (or failed) now, not when a create
        or ensure next asks, so what the index reports is current. Submits
        nothing; at most every SETTLE_INTERVAL_SECONDS per process. Returns
        the rows that changed."""
        global _last_settle
        with _settle_guard:
            if 0 <= self.now() - _last_settle < SETTLE_INTERVAL_SECONDS:
                return 0
            _last_settle = self.now()
        settled = 0
        for recipe in self.store.lookup(self.store.building_names()).values():
            if recipe["state"] == "building" and recipe["build_id"]:
                settled += self._one(recipe, [0]).get("state") != "building"
        return settled

    def _release(self, recipes, by_image):
        """Ready images built into the chunk store lose their OCI copy (a recipe
        rebuilds it): ``release({image_id: reference})`` answers each released,
        kept (no chunk-store root) or pending (held; retried on a later call)."""
        if self.release is None:
            return
        candidates = {}
        for recipe in recipes.values():
            status = by_image.get(recipe["image_id"], {})
            if recipe["kind"] == "prepared":
                continue
            if status.get("state") == "ready" and recipe["oci"] == "present" and len(candidates) < MAX_RELEASES:
                candidates[recipe["image_id"]] = status["reference"]
        if not candidates:
            return
        for image_id, outcome in self.release(candidates).items():
            if outcome in ("released", "kept"):
                self.store.mark_oci(image_id, outcome)

    def _ready(self, recipe):
        reference = self.resolve(recipe["image_id"])
        if reference is None:
            return None
        if recipe["state"] != "ready":  # Once, as it becomes ready: a durable reference for a pinned image.
            if recipe["retention"] == "pinned" and self.protect is not None:
                try:
                    self.protect(recipe["image_id"])
                except Exception:  # noqa: BLE001 - usable now; pinned on a later call, never blocking others.
                    _LOG.warning("image recipe %s: pinning failed; retried on the next ensure", recipe["image_id"],
                                 exc_info=True)
                    return {"state": "ready", "reference": reference}
            self.store.record(recipe["image_id"], "ready", error=None, now=self.now())
        return {"state": "ready", "reference": reference}

    def _one(self, recipe, submits):
        image_id, state = recipe["image_id"], recipe["state"]
        if recipe["kind"] == "prepared":  # Never built here: ready while the chunk store holds it.
            reference = self.resolve_prepared(recipe["reference"]) if self.resolve_prepared is not None else None
            if reference is None:
                error = f"prepared image {recipe['reference']} is not in the chunk store"
                if recipe["state"] != "failed":
                    self.store.record(image_id, "failed", error=error, now=self.now())
                return {"state": "failed", "error": error}
            if recipe["state"] != "ready":
                self.store.record(image_id, "ready", error=None, now=self.now())
            return {"state": "ready", "reference": reference}
        if state == "ready":  # Only a built image resolves; a cached one may since have aged out.
            ready = self._ready(recipe)
            if ready is not None:
                return ready
            self.store.record(image_id, "absent", error="the built image is gone; rebuilding", now=self.now())
            recipe = {**recipe, "state": "absent"}
            state = "absent"
        if state == "building" and recipe["build_id"]:
            status, build = self.build_status(recipe["build_id"])
            if status == "succeeded":
                self.adopt(build)
                ready = self._ready(recipe)
                if ready is not None:
                    return ready
                self.store.record(image_id, "failed", error="built image is not available to sandboxes",
                                  now=self.now())
                return {"state": "failed", "error": "built image is not available to sandboxes"}
            if status == "failed":
                error = str(build.get("error") or "build failed")[:2000]
                self.store.record(image_id, "failed", error=error, now=self.now())
                return {"state": "failed", "error": error, "attempts": recipe["attempts"]}
            if status is not None:
                self.store.touch(image_id, now=self.now())
                return {"state": "building", "build_id": recipe["build_id"]}
        if submits[0] <= 0 or not self.store.claim(image_id, now=self.now()):
            current = self.store.lookup([recipe["name"]])[recipe["name"]]
            if current["state"] == "failed":
                return {"state": "failed", "error": current["error"], "attempts": current["attempts"]}
            if current["state"] in ("building", "submitting"):
                return {"state": "building", "build_id": current["build_id"]}
            return {"state": "queued"}
        submits[0] -= 1
        try:
            submission = self.submit(build_payload(recipe))
        except Exception as exc:  # noqa: BLE001 - report, release the claim, retry on a later call.
            submission = Submission("queued", error=f"{type(exc).__name__}: {exc}"[:2000])
        if submission.state == "building":
            self.store.record(image_id, "building", build_id=submission.build_id, error=None, attempt=True,
                              now=self.now())
            self.store.mark_oci(image_id, "present")
            return {"state": "building", "build_id": submission.build_id}
        if submission.state == "failed":
            self.store.record(image_id, "failed", error=submission.error, attempt=True, now=self.now())
            return {"state": "failed", "error": submission.error, "attempts": recipe["attempts"] + 1}
        self.store.record(image_id, "absent", error=submission.error, now=self.now())
        return {"state": "queued", **({"reason": submission.error} if submission.error else {})}


def register_image_recipes(state: Any, raw: Any) -> dict[str, Any]:
    """POST /v1/image-recipes implementation operating on ``GatewayState``."""
    from http import HTTPStatus
    from ..build_context_store import uploaded_build_context_reference
    from .state import GatewayError

    if state.image_recipes is None:
        raise GatewayError(
            HTTPStatus.BAD_REQUEST,
            "image recipes are not available on this deployment",
            error_code="image_recipes_unavailable",
        )
    try:
        rows = raw.get("recipes") if isinstance(raw, dict) and set(raw) <= {"recipes", "partial"} else None
        partial = raw.get("partial") is True if isinstance(raw, dict) else False
        if not isinstance(rows, list) or not 0 < len(rows) <= MAX_RECIPES_PER_REQUEST:
            raise RecipeError(
                f'payload must be {{"recipes": [...]}} with 1-{MAX_RECIPES_PER_REQUEST} recipes'
            )
        recipes = [validate_recipe(row) for row in rows]
        missing: list[str] = []
        unprepared: list[str] = []
        for recipe in recipes:
            if recipe.get("prepared_reference"):
                if state.prepared_image_reference(recipe["prepared_reference"]) is None:
                    unprepared.append(recipe["name"])
                continue
            digest, size = recipe["context_archive_digest"], recipe["context_archive_size"]
            try:
                uploaded_build_context_reference(
                    {
                        "context_archive_digest": digest,
                        "context_archive_size": size,
                        "context_archive_format": "tar.gz",
                        "context_path": ".",
                    },
                    state.build_context_store,
                )
                keep_context(state.build_context_store, state.image_recipe_contexts, digest, size)
            except (FileNotFoundError, ValueError):
                missing.append(recipe["name"])
                continue
        refused = (
            [{"name": name, "error_code": "build_context_missing"} for name in missing]
            + [
                {
                    "name": name,
                    "error_code": "image_not_prepared",
                    "error": "the prepared image is not in the chunk store",
                }
                for name in unprepared
            ]
        )
        if partial:
            skip = {row["name"] for row in refused}
            registered = state.image_recipes.register([r for r in recipes if r["name"] not in skip])
            return {
                "registered": len(registered),
                "changed": sum(row["changed"] for row in registered),
                "recipes": registered,
                "refused": refused,
            }
        if missing:
            raise GatewayError(
                HTTPStatus.BAD_REQUEST,
                "build contexts are not uploaded",
                error_code="build_context_missing",
                payload={"names": missing[:100]},
            )
        if unprepared:
            raise GatewayError(
                HTTPStatus.BAD_REQUEST,
                "prepared images are not in the chunk store",
                error_code="image_not_prepared",
                payload={"names": unprepared[:100]},
            )
        registered = state.image_recipes.register(recipes)
    except (json.JSONDecodeError, ValueError) as exc:
        raise GatewayError(
            HTTPStatus.BAD_REQUEST, str(exc), error_code="invalid_image_recipe",
        ) from exc
    return {
        "registered": len(registered),
        "changed": sum(row["changed"] for row in registered),
        "recipes": registered,
    }


def ensure_images(state: Any, raw: Any) -> dict[str, Any]:
    """POST /v1/images/ensure implementation operating on ``GatewayState``."""
    from http import HTTPStatus
    from .state import GatewayError

    if state.image_recipes is None:
        raise GatewayError(
            HTTPStatus.BAD_REQUEST,
            "image recipes are not available on this deployment",
            error_code="image_recipes_unavailable",
        )
    try:
        names = raw.get("names") if isinstance(raw, dict) and set(raw) == {"names"} else None
        if not isinstance(names, list) or not names or not all(isinstance(n, str) and n for n in names):
            raise RecipeError('payload must be {"names": [non-empty strings]}')
        images = state.recipe_ensurer().ensure(names)
    except (json.JSONDecodeError, ValueError) as exc:
        raise GatewayError(
            HTTPStatus.BAD_REQUEST, str(exc), error_code="invalid_ensure_request",
        ) from exc
    counts: dict[str, int] = {}
    for status in images.values():
        counts[status["state"]] = counts.get(status["state"], 0) + 1
    return {"images": images, "counts": counts}


def read_image_index(state: Any, path: str, query: dict[str, str]) -> dict[str, Any]:
    """GET /v1/image-index* implementation operating on ``GatewayState``."""
    from http import HTTPStatus
    import logging
    from .state import GatewayError

    if state.image_recipes is None:
        raise GatewayError(
            HTTPStatus.BAD_REQUEST,
            "image recipes are not available on this deployment",
            error_code="image_recipes_unavailable",
        )
    try:
        state.recipe_ensurer().settle()
    except Exception:  # noqa: BLE001
        logging.getLogger(__name__).warning("image index: settling finished builds failed", exc_info=True)
    try:
        if path == "/v1/image-index":
            summary = state.image_recipes.summary()
            totals: dict[str, int] = {}
            for row in summary.values():
                for key in ("names", "tasks", "prepared", "recipes"):
                    totals[key] = totals.get(key, 0) + row[key]
            return {"environments": summary, "totals": totals}
        if path == "/v1/image-index/names":
            names, cursor = state.image_recipes.names(
                environment=query.get("environment"),
                state=query.get("state"),
                after=query.get("after", ""),
                limit=int(query.get("limit", 500)),
            )
            return {"names": names, "next": cursor}
        if path == "/v1/image-index/name":
            detail = state.image_recipes.detail(query.get("name", ""))
            if detail is None:
                raise GatewayError(
                    HTTPStatus.NOT_FOUND, "name is not registered", error_code="image_name_unknown",
                )
            return detail
        if path == "/v1/image-index/task-ids":
            environment = query.get("environment")
            if not environment:
                raise RecipeError("environment is required")
            task_ids, excluded = state.image_recipes.task_ids(environment)
            return {"environment": environment, "task_ids": task_ids, "excluded": excluded}
        raise GatewayError(HTTPStatus.NOT_FOUND, "not found")
    except ValueError as exc:
        raise GatewayError(
            HTTPStatus.BAD_REQUEST, str(exc), error_code="invalid_image_index_request",
        ) from exc
