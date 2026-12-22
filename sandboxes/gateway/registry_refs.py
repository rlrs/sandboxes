"""Durable Registry owners that keep route, snapshot and pull images alive."""

from __future__ import annotations

import hashlib
import json
from typing import Any
from urllib.parse import urlparse

from ..host_locks import HOST_LOCKS
from ..image_models import ImageBuildSpec
from ..managed_registry import (
    RegistryUsageStateError, RegistryUsageStore, digest_protection_tag,
    image_ref_with_manifest_digest, manifest_digest_from_image_ref,
    registry_host_from_image_ref, registry_repository_tag_from_image_ref,
)
from ..routing import RoutingUnavailable, SandboxRoute, is_portable_parked_route
from ..sandbox import sandbox_spec_fingerprint
from ..storage_native_migration import StorageNativeMigration


REGISTRY_IMAGE_LEASE_TTL_SECONDS = 60 * 60


class RegistryImageReferenceUnavailable(RuntimeError):
    pass


class RegistryReferences:
    """Acquire and release this deployment's Registry owners.

    Holds configuration and the usage store only, so every request thread
    shares one instance. Each ensure_* raises RegistryImageReferenceUnavailable
    when protection cannot be persisted; callers must not publish the route.
    """

    def __init__(
        self, *, registry_url: str | None, registry_worker_url: str | None,
        usage_store: RegistryUsageStore | None, deployment_id: str, dependency_resolver: Any,
    ) -> None:
        self.registry_url = registry_url
        self.registry_worker_url = registry_worker_url
        self.usage_store = usage_store
        self.deployment_id = deployment_id
        self.dependency_resolver = dependency_resolver

    def usage_health_error(self) -> str:
        store = self.usage_store
        if store is None:
            return ""
        try:
            store.check_readable()
        except (OSError, RoutingUnavailable, RegistryUsageStateError, ValueError):
            return "state file is unavailable"
        return ""

    def managed_coordinates(self, image_ref: str) -> tuple[str, str] | None:
        return managed_registry_image_coordinates(
            image_ref, self.registry_url or "", self.registry_worker_url or "")

    def requires_digest_identity(self, image: str) -> bool:
        """A managed tag can move under a heartbeat, so only a digest is a hit."""
        return bool(self.registry_url and self.managed_coordinates(image))

    def record_image_used(self, image_ref: str) -> None:
        if self.usage_store is None:
            return
        if self.managed_coordinates(image_ref) is None:
            return
        try:
            self.usage_store.touch_image(image_ref)
        except (OSError, ValueError):
            return

    def ensure_image_lease(self, image_ref: str, owner: str, *, touch: bool) -> None:
        self._protect(image_ref, owner, touch=touch, ttl=REGISTRY_IMAGE_LEASE_TTL_SECONDS)

    def ensure_image_reference(self, image_ref: str, owner: str) -> None:
        """A pinned recipe may move to a rebuilt digest under its original tag."""
        self._protect(image_ref, owner, touch=True, movable=True)

    def ensure_route_reference(self, route: SandboxRoute, *, touch: bool) -> None:
        image = str(route.spec.get("image") or "")
        if image:
            self._protect(image, _route_owner(route, self.deployment_id), touch=touch)
        if route.snapshot_repository and route.snapshot_tag and route.snapshot_manifest_digest:
            self.ensure_snapshot_reference(route)

    def _protect(self, image: str, owner: str, *, touch: bool, ttl=None, movable=False) -> None:
        store = self.usage_store
        coords = self.managed_coordinates(image)
        if store is None or coords is None:
            return
        repo, tag = coords
        digest = manifest_digest_from_image_ref(image)
        # One owner lock covers the physical tag checks and the entire lease set.
        try:
            with HOST_LOCKS.hold("registry-leases", owner):
                refs = [(repo, tag, owner, digest)]
                usage = [image, f"{repo}:{digest_protection_tag(digest)}"] if touch else []
                if self.dependency_resolver is not None:
                    dep_owner = owner + ":environment"
                    for repository, alias, identity in self.dependency_resolver(image):
                        if store.get_lease(repository, alias, dep_owner) is None:
                            self.dependency_resolver.ensure_reference(repository, alias, identity)
                        refs.append((repository, alias, dep_owner, identity))
                        if touch:
                            protection = digest_protection_tag(identity)
                            if alias != protection:
                                host = registry_host_from_image_ref(image)
                                usage.append(f"{host}/{repository}:{alias}@{identity}")
                            usage.append(f"{repository}:{protection}")
                store.protect(refs, touch=usage, ttl_seconds=ttl, move_primary=movable)
        except (OSError, TypeError, ValueError) as exc:
            raise RegistryImageReferenceUnavailable("registry image-use state could not be persisted") from exc

    def protect_build_target(self, spec: ImageBuildSpec, *, push: bool) -> None:
        if not push or self.usage_store is None or not self.requires_digest_identity(spec.tag):
            return
        try:
            touched = self.usage_store.touch_image(spec.tag)
            if touched is None:
                raise ValueError("registry image-build target could not be recorded")
        except (OSError, TypeError, ValueError) as exc:
            raise RegistryImageReferenceUnavailable(
                "registry image-build target could not be protected"
            ) from exc

    def release_route_reference(
        self, route: SandboxRoute, *, keep_route: SandboxRoute | None = None,
    ) -> None:
        store = self.usage_store
        if store is not None:
            release_registry_route_references(
                store, route, deployment_id=self.deployment_id, keep_route=keep_route)

    def ensure_snapshot_reference(self, route: SandboxRoute) -> None:
        if self.usage_store is None:
            return
        owner = _snapshot_owner(route, self.deployment_id)
        try:
            references = _snapshot_references(route)
            with HOST_LOCKS.hold("registry-leases", owner):
                self.usage_store.protect((repo, tag, owner, digest) for repo, tag, digest in references)
        except (OSError, TypeError, ValueError) as exc:
            raise RegistryImageReferenceUnavailable("snapshot registry reference could not be persisted") from exc

    def release_snapshot_reference(self, route: SandboxRoute, *, keep_route: SandboxRoute | None = None) -> None:
        if self.usage_store is not None:
            release_registry_route_references(self.usage_store, route, deployment_id=self.deployment_id,
                                              keep_route=keep_route, snapshot_only=True)


def portable_snapshot_for_route(route: SandboxRoute) -> StorageNativeMigration:
    if not is_portable_parked_route(route):
        raise ValueError("sandbox route is not a fully published park")
    snapshot = StorageNativeMigration.from_dict(route.storage_snapshot)
    manifest = snapshot.manifest
    publication = snapshot.reference
    if (
        manifest.sandbox_id != route.sandbox_id
        or manifest.sandbox_generation != route.generation
        or manifest.create_operation_id != route.create_operation_id
        or sandbox_spec_fingerprint(manifest.spec) != route.spec_hash
        or publication.manifest_digest != route.snapshot_manifest_digest
        or publication.repository != route.snapshot_repository
        or publication.tag != route.snapshot_tag
    ):
        raise ValueError("published snapshot does not match its sandbox route")
    return snapshot


def managed_registry_image_coordinates(
    image_ref: str,
    registry_url: str,
    registry_worker_url: str = "",
) -> tuple[str, str] | None:
    """Return coordinates only when the tag targets this managed registry."""

    image_host = registry_host_from_image_ref(image_ref).lower()
    if not image_host:
        return None
    allowed_hosts: set[str] = set()
    for configured_url in (registry_url, registry_worker_url):
        configured_host = urlparse(configured_url).netloc.lower()
        if configured_host:
            allowed_hosts.add(configured_host)
    if image_host not in allowed_hosts:
        return None
    return registry_repository_tag_from_image_ref(image_ref)


def managed_registry_build_tag(image_id: str, registry_worker_url: str) -> str:
    """Allocate a stable internal tag without exposing registry naming to clients."""

    host = urlparse(registry_worker_url).netloc
    if not host:
        raise ValueError("gateway-managed image builds require a worker registry URL")
    component = "".join(
        character.lower() if character.isalnum() else "-"
        for character in image_id.strip()
    ).strip("-")
    component = component[:40].rstrip("-") or "image"
    suffix = hashlib.sha256(image_id.encode("utf-8")).hexdigest()[:12]
    return f"{host}/ucloud-managed/{component}-{suffix}:latest"


def managed_registry_worker_reference(
    image_ref: str,
    registry_url: str,
    registry_worker_url: str,
) -> str:
    """Rewrite a managed image reference for worker transport."""

    if not registry_worker_url:
        return image_ref
    coordinates = managed_registry_image_coordinates(
        image_ref,
        registry_url,
        registry_worker_url,
    )
    worker_host = urlparse(registry_worker_url).netloc
    if coordinates is None or not worker_host:
        return image_ref
    repository, tag = coordinates
    rewritten = f"{worker_host}/{repository}:{tag}"
    digest = manifest_digest_from_image_ref(image_ref)
    return image_ref_with_manifest_digest(rewritten, digest) if digest else rewritten


def _route_owner(route: SandboxRoute, deployment_id: str) -> str:
    """These identities are persistent and must match leases from older gateways."""
    return registry_operation_lease_owner("sandbox-route", {
        "kind": "sandbox-route", "version": 1, "deployment_id": deployment_id,
        "sandbox_id": route.sandbox_id, "node_id": route.node_id, "job_id": route.job_id,
        "route_generation": str(route.generation) if route.generation is not None else "",
        "route_created_at": route.created_at, "image": str(route.spec.get("image") or ""),
    })


def _snapshot_owner(route: SandboxRoute, deployment_id: str) -> str:
    return registry_operation_lease_owner("sandbox-snapshot", {
        "version": 1, "deployment_id": deployment_id, "sandbox_id": route.sandbox_id,
        "generation": route.generation, "create_operation_id": route.create_operation_id,
        "node_id": route.node_id, "job_id": route.job_id,
    })


def _snapshot_references(route: SandboxRoute):
    primary = route.snapshot_repository, route.snapshot_tag, route.snapshot_manifest_digest
    if not all(primary):
        raise ValueError("snapshot registry identity is incomplete")
    if not route.storage_snapshot:
        return (primary,)
    snapshot = StorageNativeMigration.from_dict(route.storage_snapshot)
    ref = snapshot.reference
    if (ref.repository, ref.tag, ref.manifest_digest) != primary:
        raise ValueError("checkpoint lease identity does not match its descriptor")
    return tuple((ref.repository, ref.tag, ref.manifest_digest) for ref in snapshot.references)


def release_registry_route_references(
    store: RegistryUsageStore, route: SandboxRoute, *, deployment_id: str,
    keep_route: SandboxRoute | None = None, snapshot_only: bool = False,
) -> None:
    """Keep exact keys shared with a successor, including same-node rollback."""
    def keys(source):
        result = set()
        image = str(source.spec.get("image") or "")
        if not snapshot_only and registry_host_from_image_ref(image):
            if coords := registry_repository_tag_from_image_ref(image):
                result.add((*coords, _route_owner(source, deployment_id)))
        if source.snapshot_repository and source.snapshot_tag:
            owner = _snapshot_owner(source, deployment_id)
            try:
                result.update((repo, tag, owner) for repo, tag, _ in _snapshot_references(source))
            except (TypeError, ValueError):
                # Old or incomplete descriptors prove only the primary key.
                result.add((source.snapshot_repository, source.snapshot_tag, owner))
        return result

    removed = keys(route)
    if keep_route is not None:
        removed -= keys(keep_route)
    for repo, tag, owner in sorted(removed):
        try:
            with HOST_LOCKS.hold("registry-leases", owner):
                store.release_lease(repo, tag, owner)
                if owner.startswith("sandbox-route:"):
                    store.release_owner(owner + ":environment")
        except (AttributeError, OSError, TypeError, ValueError):
            # Leave uncertain protection for reconciliation.
            continue


def registry_operation_lease_owner(kind: str, identity: object) -> str:
    encoded = json.dumps(
        {"kind": kind, "identity": identity},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    digest = hashlib.sha256(encoded).hexdigest()
    return f"{kind}:v1:{digest}"
