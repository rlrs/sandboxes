"""Toolkit layers (C2.5, docs/images.md).

A toolkit is a signed RAFS environment whose one whole-image component holds
only ``/opt/ucloud/toolkits/<name>/`` (built as a ``FROM scratch`` OCI image
and converted with ``convert-environment --attach-tag``). ``toolkits.sqlite3``,
beside ``image-roots.sqlite3``, maps ``name:tag`` to the toolkit's root and
remembers every composition. A create that asks for toolkits gets the image's
root with the toolkits' components appended to ``EnvironmentManifest.toolkits``
(the slot the signed-artifact rules reserve for them), signed by the gateway
and dispatched as the sandbox's ``environment_root``. Nodes lease, mount and
share it like any other root.
"""
import hashlib
from pathlib import Path
import threading
import time

from ..environment_artifact import (RafsEnvironmentComponent, load_environment,
                                     publish_environment, rafs_base_components, require_digest)
from ..environment_manifest import EnvironmentManifest
from ..routing import open_routing_store
from ..sandbox import TOOLKIT_REF_RE

MAX_COMPONENTS = 33  # The base and at most 32 more: the mount option bound.


class ToolkitError(ValueError):
    """A toolkit request this deployment cannot satisfy (unknown, malformed)."""


class ToolkitStore:
    def __init__(self, source):
        self._routing = open_routing_store(Path(source)) if isinstance(source, (str, Path)) else source
        self.path = Path(self._routing.path)

    def register(self, name, tag, root):
        """Point ``name:tag`` at ``root``; every root a name ever had stays pinnable."""
        if not TOOLKIT_REF_RE.fullmatch(f"{name}:{tag}"):
            raise ToolkitError("toolkit name or tag is invalid")
        require_digest(root)
        now = time.time()
        with self._routing.advisory_transaction("toolkits") as db:
            db.execute(
                "INSERT INTO toolkits (name, tag, root, recorded) VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (name, tag) DO UPDATE SET root = EXCLUDED.root, recorded = EXCLUDED.recorded",
                (name, tag, root, now),
            )
            db.execute(
                "INSERT INTO toolkit_roots (name, root, recorded) VALUES (%s, %s, %s) "
                "ON CONFLICT (name, root) DO NOTHING",
                (name, root, now),
            )

    def resolve(self, name, tag):
        with self._routing.read_connection() as db:
            row = db.execute("SELECT root FROM toolkits WHERE name = %s AND tag = %s", (name, tag)).fetchone()
        return None if row is None else row[0]

    def known(self, name, root):
        with self._routing.read_connection() as db:
            return db.execute("SELECT 1 FROM toolkit_roots WHERE name = %s AND root = %s",
                              (name, root)).fetchone() is not None

    def listing(self):
        with self._routing.read_connection() as db:
            return [{"name": name, "tag": tag, "root": root, "recorded": recorded} for name, tag, root, recorded in
                    db.execute("SELECT name, tag, root, recorded FROM toolkits ORDER BY name, tag").fetchall()]

    def composition(self, image_root, toolkits):
        with self._routing.read_connection() as db:
            row = db.execute("SELECT root FROM toolkit_compositions WHERE image_root = %s AND toolkits = %s",
                             (image_root, toolkits)).fetchone()
        return None if row is None else row[0]

    def record_composition(self, image_root, toolkits, root):
        with self._routing.advisory_transaction("toolkits") as db:
            db.execute(
                "INSERT INTO toolkit_compositions (image_root, toolkits, root, recorded) VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (image_root, toolkits) DO UPDATE SET root = EXCLUDED.root, recorded = EXCLUDED.recorded",
                (image_root, toolkits, root, time.time()),
            )

    def live_roots(self):
        """Roots retention keeps for their rows alone: every registered toolkit
        root and every composition (a route may pin one at any time)."""
        with self._routing.read_connection() as db:
            return ({row[0] for row in db.execute("SELECT root FROM toolkit_roots").fetchall()}
                    | {row[0] for row in db.execute("SELECT root FROM toolkit_compositions").fetchall()})


class ToolkitComposer:
    """Pins toolkit references and composes them onto image roots."""

    def __init__(self, registry, store, signing_key):
        self.registry, self.store, self.signing_key = registry, store, signing_key
        self._guard = threading.Lock()
        self._composing = {}

    def pin(self, refs):
        """``name:tag`` becomes ``name@<root>``; a pinned ref must be a root that name had."""
        pinned = []
        for ref in refs:
            match = TOOLKIT_REF_RE.fullmatch(ref)
            if match is None:
                raise ToolkitError(f"toolkit reference {ref!r} is invalid")
            name, tag, root = match[1], match[2], match[3]
            if root is None:
                root = self.store.resolve(name, tag)
                if root is None:
                    raise ToolkitError(f"toolkit {name}:{tag} is not registered")
            elif not self.store.known(name, root):
                raise ToolkitError(f"toolkit {name}@{root} is not a registered root of {name}")
            pinned.append(f"{name}@{root}")
        return tuple(pinned)

    def validate_toolkit(self, name, root):
        """A toolkit root is one signed whole-image RAFS component; returns its digest."""
        toolkit = load_environment(self.registry, root)
        if toolkit.environment.workspace is not None or toolkit.environment.toolkits:
            raise ToolkitError(f"toolkit {name} must be one whole-image component")
        component = self.registry.load(toolkit.environment.base)
        if type(component) is not RafsEnvironmentComponent or component.format["layout"] != "image":
            raise ToolkitError(f"toolkit {name} must be one whole-image component")
        return toolkit.environment.base

    def compose(self, image_root, pinned):
        """The signed root of ``image_root`` with ``pinned`` toolkits on top."""
        require_digest(image_root)
        key = ",".join(pinned)
        existing = self.store.composition(image_root, key)
        if existing is not None:
            return existing
        with self._guard:  # One composition per key at a time; others wait for it.
            event = self._composing.get((image_root, key))
            owner = event is None
            if owner:
                event = self._composing[(image_root, key)] = threading.Event()
        if not owner:
            event.wait(120)
            existing = self.store.composition(image_root, key)
            if existing is None:
                raise ToolkitError("toolkit composition did not finish")
            return existing
        try:
            root = self._compose(image_root, pinned, key)
            self.store.record_composition(image_root, key, root)
            return root
        finally:
            with self._guard:
                self._composing.pop((image_root, key), None)
            event.set()

    def _compose(self, image_root, pinned, key):
        image = load_environment(self.registry, image_root)
        components = [self.registry.load(digest) for digest in image.components]
        toolkit_components = [self.validate_toolkit(*ref.split("@", 1)) for ref in pinned]
        added = [digest for digest in toolkit_components if digest not in image.components]
        if len(image.components) + len(added) > MAX_COMPONENTS:
            raise ToolkitError("the image and its toolkits exceed the component bound")
        # The image's own RAFS base components already rebuilt its layers when its
        # root was published; they say which, also for a released image.
        base_components, _ = rafs_base_components(components)
        diff_ids = [layer for component in base_components for layer in component.source_layers]
        manifest = EnvironmentManifest(image.environment.base, workspace=image.environment.workspace,
                                       toolkits=(*image.environment.toolkits, *added))
        tag = "toolkit-composition-" + hashlib.sha256(f"{image_root}|{key}".encode()).hexdigest()[:40]
        return publish_environment(self.registry, source_image=image.source_image, environment=manifest,
                                   image_config=image.image_config, signing_key=self.signing_key, tag=tag,
                                   source_diff_ids=diff_ids)
