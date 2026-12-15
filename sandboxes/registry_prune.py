"""Registry retention, LRU eviction, and stale image-record pruning workflow.

Extracted from ``sandboxes.cli`` with explicit I/O factories (``client_factory``,
``disk_usage_fn``) so callers and tests can inject registry transport and disk
probes without patching CLI module globals.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from typing import Any, Callable
from urllib.parse import urlparse

from .config import DeploymentConfig
from .image_models import ImageRecord
from .managed_registry import (
    RegistryClient,
    RegistryRequestError,
    RegistryTag,
    RegistryUsageGenerationChanged,
    RegistryUsageStore,
    apply_registry_usage,
    execute_registry_prune,
    list_registry_tags,
    registry_host_from_image_ref,
    registry_prune_plan,
    registry_repository_tag_from_image_ref,
    select_prune_candidates,
)
from .models import utc_now
from .registry_disk import (
    RegistryDiskUsage,
    record_image_evictions,
    record_registry_prune,
    registry_disk_usage,
)
from .registry_retention import (
    ENVIRONMENT_REASON,
    REFERENCE_PRUNE_BATCH,
    SNAPSHOT_REASON,
    ImageEnvironmentIndex,
    ManagedImage,
    ReferenceRetentionDecision,
    RegistryTagClock,
    environment_live_identities,
    execute_reference_prune,
    hold_unrecorded_conversions,
    image_is_referenced,
    list_repository_tags,
    managed_images,
    manifest_blob_sizes,
    manifest_layer_bytes,
    routing_image_identities,
    select_lru_evictions,
    select_unreferenced,
    snapshot_live_identities,
    still_unreferenced_environment,
)
from .routing import open_routing_store


BUILD_CACHE_KEEP_LIMIT = 3


def build_cache_repositories(config: DeploymentConfig) -> set[str]:
    repos = {"ucloud-build-cache"}
    cache_ref = (config.builder.buildx_cache_ref or "").strip()
    if cache_ref:
        parsed = registry_repository_tag_from_image_ref(cache_ref)
        if parsed is not None and parsed[0]:
            repos.add(parsed[0])
    return repos


def _repository_tagged_digests(repo_dir: Path) -> set[str]:
    """Manifest digests referenced by any tag's ``current/link`` under ``repo_dir``."""

    tags_dir = repo_dir / "_manifests" / "tags"
    digests: set[str] = set()
    try:
        entries = list(os.scandir(tags_dir))
    except FileNotFoundError:
        return digests
    for entry in entries:
        try:
            digest = (Path(entry.path) / "current" / "link").read_text(encoding="ascii").strip()
        except OSError:
            continue
        if digest.startswith("sha256:"):
            digests.add(digest)
    return digests


def _repository_revisions_with_mtime(repo_dir: Path) -> dict[str, datetime]:
    """Manifest digests linked under ``_manifests/revisions/sha256`` and their link mtimes."""

    rev_dir = repo_dir / "_manifests" / "revisions" / "sha256"
    revisions: dict[str, datetime] = {}
    try:
        entries = list(os.scandir(rev_dir))
    except FileNotFoundError:
        return revisions
    for entry in entries:
        if len(entry.name) != 64 or any(ch not in "0123456789abcdef" for ch in entry.name):
            continue
        try:
            mtime = os.stat(os.path.join(entry.path, "link")).st_mtime
        except OSError:
            continue
        revisions["sha256:" + entry.name] = datetime.fromtimestamp(mtime, tz=timezone.utc)
    return revisions


def reference_retained_repositories(config: DeploymentConfig) -> dict[str, str]:
    repositories: dict[str, str] = {}
    if config.snapshot_store.kind == "registry":
        repositories[SNAPSHOT_REASON] = config.sandbox.storage_native_repository
    if config.immutable_environments is not None:
        repositories[ENVIRONMENT_REASON] = config.immutable_environments.repository
    return repositories


def image_ref_uses_private_registry(image_ref: str, registry_url: str) -> bool:
    host = registry_host_from_image_ref(image_ref)
    if not host:
        return False
    registry_host = urlparse(registry_url).netloc
    allowed = {
        "ucloud-sandbox-registry:5000",
        "localhost:5000",
        "127.0.0.1:5000",
    }
    if registry_host:
        allowed.add(registry_host)
    return host in allowed


def image_record_is_pushed_private_build(
    record: ImageRecord,
    registry_url: str,
) -> bool:
    return bool(
        record.pushed
        and record.source.startswith("build:")
        and image_ref_uses_private_registry(record.tag, registry_url)
    )


def dedupe_image_records(records: list[ImageRecord]) -> list[ImageRecord]:
    deduped: dict[str, ImageRecord] = {}
    for record in records:
        deduped[record.id] = record
    return [deduped[key] for key in sorted(deduped)]


def remove_image_records_for_registry_tags(
    routing_source: Path | Any,
    registry_tags: set[tuple[str, str]],
) -> list[ImageRecord]:
    if not registry_tags:
        return []
    from .gateway.image_resolution import GatewayImageStore

    store = GatewayImageStore(routing_source)
    records = store.load()
    tags_to_remove = [
        record.tag
        for record in records.values()
        if registry_repository_tag_from_image_ref(record.tag) in registry_tags
    ]
    return store.delete_by_tags(tags_to_remove)


def remove_stale_private_build_image_records(
    routing_source: Path | Any,
    client: RegistryClient,
) -> list[ImageRecord]:
    from .gateway.image_resolution import GatewayImageStore
    from .gateway.image_roots import released_lookup

    store = GatewayImageStore(routing_source)
    records = store.load()
    tags_to_remove: list[str] = []
    released = released_lookup(routing_source)
    for record in records.values():
        if not image_record_is_pushed_private_build(record, client.base_url):
            continue
        parsed = registry_repository_tag_from_image_ref(record.tag)
        if parsed is None:
            continue
        try:
            exists = client.tag_exists(*parsed)
        except (OSError, ValueError, RegistryRequestError):
            continue
        # Chunk store M2: OCI release deleted a released image's tags, not the image.
        if not exists and not released(parsed[0], parsed[1], record.manifest_digest):
            tags_to_remove.append(record.tag)
    return store.delete_by_tags(tags_to_remove)


def _tag_clock(config: DeploymentConfig, usage_store: RegistryUsageStore):
    usage_snapshot = usage_store.snapshot()
    data_dir = (
        config.registry_data_dir()
        if config.registry_store.kind == "filesystem" and config.registry_data_dir().is_dir()
        else None
    )
    return usage_snapshot, data_dir, RegistryTagClock(data_dir, usage_snapshot.records)


def run_lru_eviction(
    config: DeploymentConfig,
    client: RegistryClient,
    usage_store: RegistryUsageStore,
    *,
    images: list[RegistryTag],
    usage: RegistryDiskUsage,
    execute: bool,
) -> tuple[dict[str, Any], list[RegistryTag], list[ImageRecord]]:
    """Evict managed images, oldest use first, down to the target usage."""

    grace = config.registry_reference_grace_seconds
    usage_snapshot, _data_dir, tag_time = _tag_clock(config, usage_store)
    routing_store = open_routing_store(config.routing_file())

    def blobs(repository: str, digest: str) -> dict[str, int]:
        return manifest_blob_sizes(client, repository, digest)

    from .gateway.image_roots import retention_view

    _mapped_roots, dispatched = retention_view(routing_store)
    now = utc_now()
    plan = select_lru_evictions(
        managed_images(
            [
                record
                for record in images
                if (record.repository, record.digest) not in dispatched
            ],
            tag_time=tag_time,
            blobs=blobs,
        ),
        used_bytes=usage.used_bytes,
        target_used_bytes=usage.target_used_bytes,
        grace_seconds=grace,
        live=routing_image_identities(routing_store),
        leased_digests=usage_snapshot.active_lease_digests(),
        now=now,
    )
    summary = plan.to_dict()
    summary["evict_sample_all"] = [
        {"repository": image.repository, "tags": [tag.tag for tag in image.tags]}
        for image in plan.evict
    ]
    if not execute or not plan.evict:
        return summary, [], []
    fresh = routing_image_identities(routing_store)
    evicted = execute_reference_prune(
        client,
        plan.records,
        usage_store=usage_store,
        still_unreferenced=lambda record: not image_is_referenced(
            ManagedImage(record.repository, record.digest, (record,), None), fresh
        ),
        unused_since=now - timedelta(seconds=grace),
    )
    removed = remove_image_records_for_registry_tags(
        routing_store,
        {(record.repository, record.tag) for record in evicted},
    )
    if evicted:
        try:
            record_image_evictions(
                config.registry_maintenance_state_file(),
                [{"image_id": item.id, "tag": item.tag} for item in removed],
            )
        except OSError as exc:
            summary["tombstone_error"] = str(exc)
    summary["evicted_images"] = len(
        {(item.repository, item.digest) for item in evicted}
    )
    summary["evicted_tags"] = len(evicted)
    print(
        "registry disk pressure evicted "
        f"{summary['evicted_images']} least-recently-used managed images",
        file=sys.stderr,
    )
    return summary, evicted, removed


def run_reference_retention(
    config: DeploymentConfig,
    client: RegistryClient,
    usage_store: RegistryUsageStore,
    *,
    repositories: dict[str, str],
    remaining_images: list[RegistryTag],
    repository_prefix: str,
    execute: bool,
) -> dict[str, Any]:
    grace = config.registry_reference_grace_seconds
    result: dict[str, Any] = {"grace_seconds": grace, "decisions": []}
    if not repositories:
        return result
    catalog = set(client.catalog())
    usage_snapshot, data_dir, tag_time = _tag_clock(config, usage_store)
    leased = usage_snapshot.active_lease_digests()
    now = utc_now()
    repositories_dir = (
        data_dir / "docker" / "registry" / "v2" / "repositories"
        if data_dir is not None
        else None
    )

    def present(reason: str) -> bool:
        repository = repositories.get(reason, "")
        return repository in catalog and repository.startswith(repository_prefix)

    def decide(reason: str, live: set[str]) -> ReferenceRetentionDecision:
        return select_unreferenced(
            list_repository_tags(client, repositories[reason]),
            reason=reason,
            repository=repositories[reason],
            live=live,
            grace_seconds=grace,
            tag_time=tag_time,
            leased_digests=leased,
            now=now,
        )

    def skip(reason: str, message: str) -> ReferenceRetentionDecision:
        return ReferenceRetentionDecision(
            reason=reason, repository=repositories[reason], skipped=message
        )

    outcomes: list[tuple[ReferenceRetentionDecision, list[RegistryTag], dict[str, Any]]] = []
    if present(SNAPSHOT_REASON):
        routing_store = open_routing_store(config.routing_file())
        try:
            decision = decide(SNAPSHOT_REASON, snapshot_live_identities(routing_store))
        except ValueError as exc:
            decision = skip(SNAPSHOT_REASON, f"snapshot liveness unknown: {exc}")
        deleted_snapshots: list[RegistryTag] = []
        if execute and decision.delete:
            fresh = snapshot_live_identities(routing_store)
            deleted_snapshots = execute_reference_prune(
                client,
                decision,
                usage_store=usage_store,
                still_unreferenced=lambda record: (
                    record.digest not in fresh and record.tag not in fresh
                ),
            )
        outcomes.append((decision, deleted_snapshots, {}))

    if present(ENVIRONMENT_REASON):
        environment_repository = repositories[ENVIRONMENT_REASON]
        excluded = set(repositories.values())
        index = ImageEnvironmentIndex(client)
        from .gateway.image_roots import retention_view

        mapped_roots, dispatched = retention_view(config.routing_file())
        orphan_candidates: list[str] = []
        env_extra: dict[str, Any] = {}
        env_repo_dir = (
            repositories_dir.joinpath(*environment_repository.split("/"))
            if repositories_dir is not None
            else None
        )
        if repository_prefix:
            decision = skip(
                ENVIRONMENT_REASON,
                "a repository prefix limits the managed image scan",
            )
        else:
            try:
                live = environment_live_identities(
                    client,
                    environment_repository,
                    index.roots(
                        record
                        for record in remaining_images
                        if record.repository not in excluded
                        and (record.repository, record.digest) not in dispatched
                    )
                    | mapped_roots,
                )
                decision = hold_unrecorded_conversions(
                    decide(ENVIRONMENT_REASON, live), tag_time, now
                )
                if decision.delete:
                    decision = replace(
                        decision,
                        delete_layer_bytes=manifest_layer_bytes(
                            client,
                            environment_repository,
                            (record.digest for record in decision.delete),
                        ),
                    )
                if env_repo_dir is not None and env_repo_dir.is_dir():
                    cutoff = now - timedelta(seconds=grace)
                    tagged = _repository_tagged_digests(env_repo_dir)
                    revisions = _repository_revisions_with_mtime(env_repo_dir)
                    orphan_candidates = sorted(
                        digest
                        for digest, mtime in revisions.items()
                        if digest not in tagged
                        and digest not in live
                        and (environment_repository, digest) not in leased
                        and mtime < cutoff
                    )
                    env_extra["orphan_revisions"] = len(orphan_candidates)
            except (RegistryRequestError, ValueError) as exc:
                decision = skip(
                    ENVIRONMENT_REASON, f"environment liveness unknown: {exc}"
                )
        deleted_environments: list[RegistryTag] = []
        deleted_orphans = 0
        if execute and (decision.delete or orphan_candidates):
            mapped_roots, dispatched = retention_view(config.routing_file())
            fresh = environment_live_identities(
                client,
                environment_repository,
                index.roots(
                    record
                    for repository in client.catalog()
                    if repository not in excluded
                    for record in list_repository_tags(client, repository)
                    if (record.repository, record.digest) not in dispatched
                )
                | mapped_roots,
            )
            if decision.delete:
                deleted_environments = execute_reference_prune(
                    client,
                    decision,
                    usage_store=usage_store,
                    still_unreferenced=still_unreferenced_environment(
                        fresh, tag_time, now - timedelta(seconds=grace)
                    ),
                )
            if orphan_candidates and env_repo_dir is not None:
                cutoff = now - timedelta(seconds=grace)
                for start in range(0, len(orphan_candidates), REFERENCE_PRUNE_BATCH):
                    batch = orphan_candidates[start : start + REFERENCE_PRUNE_BATCH]
                    with usage_store.lease_fence() as snapshot:
                        fresh_leased = snapshot.active_lease_digests()
                        fresh_tagged = _repository_tagged_digests(env_repo_dir)
                        fresh_revs = _repository_revisions_with_mtime(env_repo_dir)
                        for digest in batch:
                            mtime = fresh_revs.get(digest)
                            if (
                                mtime is None
                                or mtime >= cutoff
                                or digest in fresh
                                or digest in fresh_tagged
                                or (environment_repository, digest) in fresh_leased
                            ):
                                continue
                            try:
                                client.delete_manifest(environment_repository, digest)
                            except RegistryRequestError as exc:
                                if exc.status_code != 404:
                                    continue
                                continue
                            deleted_orphans += 1
                env_extra["deleted_orphan_revisions"] = deleted_orphans
        outcomes.append((decision, deleted_environments, env_extra))

    for decision, deleted, extra in outcomes:
        item = decision.to_dict()
        item.update(extra)
        if execute:
            item["deleted_manifests"] = (
                len({record.digest for record in deleted})
                + int(extra.get("deleted_orphan_revisions") or 0)
            )
            item["deleted_tags"] = len(deleted)
        result["decisions"].append(item)
    return result


def run_rafs_oci_release(
    config: DeploymentConfig,
    client: RegistryClient,
    usage_store: RegistryUsageStore,
    *,
    remaining_images: list[RegistryTag],
    repository_prefix: str,
    execute: bool,
) -> tuple[dict[str, Any], set[tuple[str, str]], int]:
    """Auto-release OCI manifests for managed images already backed by RAFS chunks.

    Also sweeps any untagged pre-annotation original manifests left behind for
    OCI-released images so they cannot pin multi-GB OCI layers across sweeps.
    """
    environments_cfg = config.immutable_environments
    if (
        environments_cfg is None
        or not environments_cfg.dispatch_roots
        or environments_cfg.chunk_store is None
    ):
        return {"skipped": "chunk_store_dispatch_disabled"}, set(), 0
    if repository_prefix and not repository_prefix.startswith("ucloud-managed"):
        return {"skipped": "repository_prefix_outside_managed"}, set(), 0

    from .chunk_migrate import (
        OCI_FREE_OWNERS,
        linked_revisions,
        manifest_readers,
        release_oci,
        release_originals,
    )
    from .environment_artifact import (
        EnvironmentArtifactRegistry,
        RafsEnvironmentComponent,
        load_image_environment,
    )
    from .environment_config import load_trusted_keys
    from .gateway.image_roots import ImageRootsStore

    try:
        trusted_keys = load_trusted_keys(environments_cfg.trusted_keys_file)
    except (OSError, ValueError) as exc:
        return {"skipped": f"environment trust unavailable: {exc}"}, set(), 0

    environments = EnvironmentArtifactRegistry(
        client, environments_cfg.repository, trusted_keys
    )
    roots = ImageRootsStore(config.routing_file())
    _usage_snapshot, data_dir, tag_time = _tag_clock(config, usage_store)
    now = utc_now()
    grace = config.registry_reference_grace_seconds
    cutoff = now - timedelta(seconds=grace)

    by_key: dict[tuple[str, str], list[RegistryTag]] = {}
    for record in remaining_images:
        if not record.repository.startswith("ucloud-managed/"):
            continue
        by_key.setdefault((record.repository, record.digest), []).append(record)

    eligible: list[tuple[str, str, str, str]] = []
    duplicate_unannotated: list[tuple[str, str, str, list[RegistryTag]]] = []
    released_configs: dict[tuple[str, str], str] | None = None
    skipped_recent = 0
    skipped_non_rafs = 0
    errors: dict[str, str] = {}
    for (repo, digest), aliases in sorted(by_key.items()):
        times = [tag_time(alias) for alias in aliases]
        if any(ts is None or ts >= cutoff for ts in times):
            skipped_recent += 1
            continue
        try:
            attached = load_image_environment(environments, repo, digest, required=False)
            if attached is None:
                if released_configs is None:
                    released_configs = {
                        (row["repository"], row["config_digest"]): row["manifest_digest"]
                        for row in roots.rows(state="released")
                        if not row["build_input"]
                    }
                doc, _ = client.manifest_document(repo, digest)
                cfg_digest = str((doc.get("config") or {}).get("digest") or "")
                released_manifest = released_configs.get((repo, cfg_digest))
                if released_manifest:
                    duplicate_unannotated.append((repo, digest, released_manifest, aliases))
                    continue
                skipped_non_rafs += 1
                continue
            root_digest, env = attached
            component = environments.load(env.environment.base)
            if type(component) is not RafsEnvironmentComponent:
                skipped_non_rafs += 1
                continue
        except (OSError, ValueError, RegistryRequestError) as exc:
            errors[f"{repo}@{digest}"] = f"{type(exc).__name__}: {exc}"[:200]
            continue
        eligible.append((repo, digest, root_digest, env.source_image))

    summary: dict[str, Any] = {
        "execute": bool(execute),
        "candidates": len(eligible),
        "duplicate_unannotated_candidates": len(duplicate_unannotated),
        "skipped_recent": skipped_recent,
        "skipped_non_rafs": skipped_non_rafs,
        "released_manifests": 0,
        "released_duplicate_unannotated": 0,
        "released_originals": 0,
        "errors": errors,
    }

    released_tags: set[tuple[str, str]] = set()
    deleted_count = 0
    # open_routing_store() caches one PostgreSQL pool per process; do not close it
    # here because run_lru_eviction/run_reference_retention reuse it afterwards.
    routing_store = open_routing_store(config.routing_file())
    if execute and eligible:
        keys_by_wave: dict[str, set[tuple[str, str]]] = {}
        for repo, digest, root_digest, source_image in eligible:
            row = roots.get(repo, digest)
            if row is None:
                roots.record_converted(
                    repo,
                    digest,
                    config_digest=source_image,
                    old_root=root_digest,
                    new_root=root_digest,
                    wave="auto",
                    build_input=False,
                    detail="auto-released RAFS image during registry prune",
                )
                row = roots.get(repo, digest)
            for next_state in {
                "converted": ("switched", "released"),
                "switched": ("released",),
            }.get(row["state"], ()):
                roots.transition(
                    repo,
                    digest,
                    next_state,
                    detail="auto-released RAFS image during registry prune",
                )
            keys_by_wave.setdefault(row["wave"], set()).add((repo, digest))

        released_keys: set[tuple[str, str]] = set()
        for wave, wave_keys in sorted(keys_by_wave.items()):
            rel = release_oci(
                roots,
                client,
                usage_store,
                wave,
                routing_store=routing_store,
                keys=wave_keys,
                execute=True,
            )
            summary["released_manifests"] += int(rel.get("released") or 0)
            if rel.get("errors"):
                summary["errors"].update(rel["errors"])
            done = roots.oci_released()
            released_keys |= {key for key in wave_keys if key in done}

        for key in released_keys:
            for alias in by_key.get(key, ()):
                released_tags.add((alias.repository, alias.tag))
        deleted_count += summary["released_manifests"]

    if execute and duplicate_unannotated:
        readers = manifest_readers(routing_store)
        for start in range(0, len(duplicate_unannotated), REFERENCE_PRUNE_BATCH):
            batch = duplicate_unannotated[start : start + REFERENCE_PRUNE_BATCH]
            for repo, _digest, released_manifest, aliases in batch:
                roots.record_tags(repo, released_manifest, [alias.tag for alias in aliases])
            with usage_store.lease_fence() as snapshot:
                now_fence = utc_now()
                held = {
                    (lease.repository, lease.digest)
                    for lease in snapshot.leases.values()
                    if lease.is_active(now_fence)
                    and not lease.owner.startswith(OCI_FREE_OWNERS)
                }
                for repo, digest, _released_manifest, aliases in batch:
                    if (repo, digest) in held or any(
                        (repo, name) in readers for name in (digest, *(alias.tag for alias in aliases))
                    ):
                        continue
                    try:
                        client.delete_manifest(repo, digest)
                    except (OSError, RegistryRequestError) as exc:
                        if getattr(exc, "status_code", None) != 404:
                            summary["errors"][f"{repo}@{digest}"] = f"{type(exc).__name__}: {exc}"[:200]
                        continue
                    summary["released_duplicate_unannotated"] += 1
                    deleted_count += 1
                    for alias in aliases:
                        released_tags.add((alias.repository, alias.tag))

    if data_dir is not None and not repository_prefix:
        revs = linked_revisions(data_dir / "docker" / "registry" / "v2" / "repositories")
        orig = release_originals(
            roots,
            client,
            usage_store,
            revisions=revs,
            execute=execute,
        )
        summary["originals_found"] = int(orig.get("originals") or 0)
        summary["released_originals"] = int(orig.get("released") or 0) if execute else 0
        if orig.get("errors"):
            summary["errors"].update(orig["errors"])
        if execute:
            deleted_count += summary["released_originals"]

    return summary, released_tags, deleted_count


def run_build_cache_prune(
    config: DeploymentConfig,
    client: RegistryClient,
    usage_store: RegistryUsageStore,
    *,
    remaining_images: list[RegistryTag],
    execute: bool,
) -> tuple[dict[str, Any], set[tuple[str, str]], int]:
    """Keep only the newest ``BUILD_CACHE_KEEP_LIMIT`` digests in build-cache repositories."""

    cache_repos = build_cache_repositories(config)
    keep_limit = min(max(0, config.registry_keep_per_repository), BUILD_CACHE_KEEP_LIMIT)
    usage_snapshot, _data_dir, tag_time = _tag_clock(config, usage_store)
    leased = usage_snapshot.active_lease_digests()
    now = utc_now()
    grace = config.registry_reference_grace_seconds
    cutoff = now - timedelta(seconds=grace)

    by_repo: dict[str, dict[str, list[RegistryTag]]] = {}
    for record in remaining_images:
        if record.repository in cache_repos:
            by_repo.setdefault(record.repository, {}).setdefault(record.digest, []).append(record)

    candidates: list[RegistryTag] = []
    kept = {"limit": 0, "leased": 0, "grace": 0, "age_unknown": 0}
    for repo, by_digest in sorted(by_repo.items()):
        timed: list[tuple[datetime | None, str, list[RegistryTag]]] = []
        for digest, aliases in by_digest.items():
            times = [tag_time(alias) for alias in aliases]
            newest = max((t for t in times if t is not None), default=None)
            timed.append((newest, digest, aliases))
        timed.sort(
            key=lambda item: (item[0] is not None, item[0] or datetime.min.replace(tzinfo=timezone.utc), item[1]),
            reverse=True,
        )
        protected: set[str] = set()
        for newest, digest, _aliases in timed:
            if len(protected) >= keep_limit:
                break
            protected.add(digest)
        for newest, digest, aliases in timed:
            if digest in protected:
                kept["limit"] += 1
                continue
            if (repo, digest) in leased:
                kept["leased"] += 1
                continue
            if newest is None:
                kept["age_unknown"] += 1
                continue
            if newest >= cutoff:
                kept["grace"] += 1
                continue
            candidates.extend(aliases)

    summary: dict[str, Any] = {
        "execute": bool(execute),
        "keep_limit": keep_limit,
        "candidates": len({(item.repository, item.digest) for item in candidates}),
        "kept": kept,
        "deleted_manifests": 0,
        "deleted_tags": 0,
    }
    if not execute or not candidates:
        return summary, set(), 0
    deleted = execute_reference_prune(
        client,
        candidates,
        usage_store=usage_store,
        unused_since=cutoff,
    )
    deleted_manifests = len({(item.repository, item.digest) for item in deleted})
    summary["deleted_manifests"] = deleted_manifests
    summary["deleted_tags"] = len(deleted)
    return summary, {(item.repository, item.tag) for item in deleted}, deleted_manifests


def run_orphan_revision_prune(
    config: DeploymentConfig,
    client: RegistryClient,
    usage_store: RegistryUsageStore,
    *,
    repository_prefix: str,
    execute: bool,
) -> tuple[dict[str, Any], int]:
    """Delete untagged orphan manifest revisions in managed and build-cache repositories."""

    usage_snapshot, data_dir, _tag_time = _tag_clock(config, usage_store)
    if data_dir is None:
        return {"skipped": "non_filesystem_registry"}, 0
    from .chunk_migrate import manifest_readers
    from .registry_sweep import DistributionTree

    cache_repos = build_cache_repositories(config)
    now = utc_now()
    grace = config.registry_reference_grace_seconds
    cutoff = now - timedelta(seconds=grace)
    leased = usage_snapshot.active_lease_digests()

    tree = DistributionTree(data_dir)
    raw_candidates: list[tuple[str, Path, str]] = []
    skipped_recent = 0
    skipped_leased = 0
    for name, repo_dir in tree.repository_roots():
        if repository_prefix and not name.startswith(repository_prefix):
            continue
        if not (name.startswith("ucloud-managed/") or name in cache_repos):
            continue
        tagged = _repository_tagged_digests(repo_dir)
        for digest, mtime in sorted(_repository_revisions_with_mtime(repo_dir).items()):
            if digest in tagged:
                continue
            if mtime >= cutoff:
                skipped_recent += 1
                continue
            if (name, digest) in leased:
                skipped_leased += 1
                continue
            raw_candidates.append((name, repo_dir, digest))

    summary: dict[str, Any] = {
        "execute": bool(execute),
        "candidates": 0,
        "skipped_recent": skipped_recent,
        "skipped_leased": skipped_leased,
        "skipped_referenced": 0,
        "deleted_revisions": 0,
        "errors": {},
    }
    if not raw_candidates:
        return summary, 0

    routing_store = open_routing_store(config.routing_file())
    live_routes = routing_image_identities(routing_store)
    readers = manifest_readers(routing_store)
    unreleased_images: set[tuple[str, str]] = set()
    if any(name.startswith("ucloud-managed/") for name, _, _ in raw_candidates):
        from .gateway.image_resolution import GatewayImageStore
        from .gateway.image_roots import ImageRootsStore

        oci_released = ImageRootsStore(routing_store).oci_released()
        for record in GatewayImageStore(routing_store).load().values():
            if not record.manifest_digest:
                continue
            parsed = registry_repository_tag_from_image_ref(record.tag)
            if parsed is None:
                continue
            key = (parsed[0], record.manifest_digest)
            if key not in oci_released:
                unreleased_images.add(key)

    eligible: list[tuple[str, Path, str]] = []
    for name, repo_dir, digest in raw_candidates:
        if (
            f"{name}@{digest}" in live_routes
            or (name, digest) in readers
            or (name, digest) in unreleased_images
        ):
            summary["skipped_referenced"] += 1
            continue
        eligible.append((name, repo_dir, digest))

    summary["candidates"] = len(eligible)
    if not execute or not eligible:
        return summary, 0

    deleted = 0
    fresh_routes = routing_image_identities(routing_store)
    fresh_readers = manifest_readers(routing_store)
    for start in range(0, len(eligible), REFERENCE_PRUNE_BATCH):
        batch = eligible[start : start + REFERENCE_PRUNE_BATCH]
        with usage_store.lease_fence() as snapshot:
            fresh_leased = snapshot.active_lease_digests()
            for name, repo_dir, digest in batch:
                if (
                    (name, digest) in fresh_leased
                    or f"{name}@{digest}" in fresh_routes
                    or (name, digest) in fresh_readers
                    or digest in _repository_tagged_digests(repo_dir)
                ):
                    continue
                mtime = _repository_revisions_with_mtime(repo_dir).get(digest)
                if mtime is None or mtime >= cutoff:
                    continue
                try:
                    client.delete_manifest(name, digest)
                except RegistryRequestError as exc:
                    if exc.status_code != 404:
                        summary["errors"][f"{name}@{digest}"] = f"{type(exc).__name__}: {exc}"[:200]
                    continue
                deleted += 1
    summary["deleted_revisions"] = deleted
    return summary, deleted


def summarize_registry_prune_plan(plan: dict[str, Any]) -> dict[str, Any]:
    """Compact summary of a registry-prune plan suitable for systemd/syslog output."""
    summary: dict[str, Any] = {}
    list_count_fields = {
        "tags": "tag_count",
        "keep": "keep_count",
        "delete": "delete_count",
        "deleted": "deleted_count",
        "removed_image_records": "removed_image_record_count",
    }
    for key, value in plan.items():
        if key in list_count_fields and isinstance(value, list):
            summary[list_count_fields[key]] = len(value)
        else:
            summary[key] = value
    return summary


def run_registry_prune(
    config: DeploymentConfig,
    *,
    execute: bool,
    repository_prefix: str = "",
    evict_lru: bool = False,
    client_factory: Callable[[str], RegistryClient] = RegistryClient,
    disk_usage_fn: Callable[[DeploymentConfig], RegistryDiskUsage | None] = registry_disk_usage,
) -> dict[str, Any]:
    """Age retention for image repositories, reference retention for the rest."""

    client = client_factory(config.registry_url)
    routing_store = open_routing_store(config.routing_file())
    usage_store = RegistryUsageStore(routing_store)
    usage_snapshot = usage_store.snapshot()
    usage_records = usage_snapshot.records
    reference_repositories = reference_retained_repositories(config)
    excluded_repositories = list(reference_repositories.values())

    plan = registry_prune_plan(
        client,
        keep_per_repository=config.registry_keep_per_repository,
        repository_prefix=repository_prefix,
        max_age_days=config.registry_retention_days,
        usage_records=usage_records,
        active_leases=usage_snapshot.leases,
        usage_generation=usage_snapshot.generation,
        exclude_repositories=excluded_repositories,
    )
    plan["execute"] = bool(execute)
    plan["usage_file"] = str(config.registry_usage_file())
    plan["image_file"] = str(config.image_file())
    image_records = [RegistryTag(**item) for item in plan["tags"]]
    removed_images = {(item["repository"], item["tag"]) for item in plan["delete"]}
    deleted: list[RegistryTag] = []
    if execute:
        records = image_records
        for attempt in range(3):
            usage_snapshot = usage_store.snapshot()
            usage_records = usage_snapshot.records
            records = list_registry_tags(
                client,
                repository_prefix=repository_prefix,
                exclude_repositories=excluded_repositories,
            )
            records = apply_registry_usage(records, usage_records)
            candidates = select_prune_candidates(
                records,
                keep_per_repository=config.registry_keep_per_repository,
                max_age_days=config.registry_retention_days,
                use_last_used_at=True,
                active_leases=usage_snapshot.leases,
            )
            try:
                deleted = execute_registry_prune(
                    client,
                    candidates,
                    usage_store=usage_store,
                    expected_usage_generation=usage_snapshot.generation,
                    all_records=records,
                )
                break
            except RegistryUsageGenerationChanged:
                if attempt == 2:
                    raise
                continue
        image_records = records
        removed_images = {(item.repository, item.tag) for item in deleted}
        plan["deleted"] = [item.to_dict() for item in deleted]
        plan["usage_generation"] = usage_snapshot.generation
        plan["active_lease_count"] = len(usage_snapshot.leases)
        removed = remove_image_records_for_registry_tags(
            routing_store,
            {(record.repository, record.tag) for record in deleted},
        )
        removed.extend(
            remove_stale_private_build_image_records(routing_store, client)
        )
        plan["removed_image_records"] = [
            item.to_dict() for item in dedupe_image_records(removed)
        ]

    build_cache_summary, build_cache_deleted_tags, build_cache_deleted_manifests = run_build_cache_prune(
        config,
        client,
        usage_store,
        remaining_images=[
            record
            for record in image_records
            if (record.repository, record.tag) not in removed_images
        ],
        execute=execute,
    )
    plan["build_cache_prune"] = build_cache_summary
    if execute and build_cache_deleted_tags:
        removed_images |= build_cache_deleted_tags

    rafs_release, rafs_released_tags, rafs_deleted_manifests = run_rafs_oci_release(
        config,
        client,
        usage_store,
        remaining_images=[
            record
            for record in image_records
            if (record.repository, record.tag) not in removed_images
        ],
        repository_prefix=repository_prefix,
        execute=execute,
    )
    plan["rafs_oci_release"] = rafs_release
    if execute and rafs_released_tags:
        removed_images |= rafs_released_tags

    orphan_summary, orphan_deleted_revisions = run_orphan_revision_prune(
        config,
        client,
        usage_store,
        repository_prefix=repository_prefix,
        execute=execute,
    )
    plan["orphan_revisions"] = orphan_summary

    evicted: list[RegistryTag] = []
    usage = disk_usage_fn(config) if evict_lru else None
    if usage is not None and usage.cleanup_needed and not repository_prefix:
        eviction, evicted, evicted_records = run_lru_eviction(
            config,
            client,
            usage_store,
            images=[
                record
                for record in image_records
                if (record.repository, record.tag) not in removed_images
            ],
            usage=usage,
            execute=execute,
        )
        plan["lru_eviction"] = eviction
        if execute:
            removed_images |= {(item.repository, item.tag) for item in evicted}
            plan.setdefault("removed_image_records", []).extend(
                item.to_dict() for item in evicted_records
            )
        else:
            removed_images |= {
                (item["repository"], tag)
                for item in eviction["evict_sample_all"]
                for tag in item["tags"]
            }
        eviction.pop("evict_sample_all", None)

    reference = run_reference_retention(
        config,
        client,
        usage_store,
        repositories=reference_repositories,
        remaining_images=[
            record
            for record in image_records
            if (record.repository, record.tag) not in removed_images
        ],
        repository_prefix=repository_prefix,
        execute=execute,
    )
    plan["reference_retention"] = reference

    if execute:
        deleted_manifests = len(
            {(item.repository, item.digest) for item in (*deleted, *evicted)}
        )
        deleted_manifests += build_cache_deleted_manifests
        deleted_manifests += rafs_deleted_manifests
        deleted_manifests += orphan_deleted_revisions
        deleted_manifests += sum(
            item["deleted_manifests"] for item in reference["decisions"]
        )
        plan["deleted_manifest_count"] = deleted_manifests
        try:
            state = record_registry_prune(
                config.registry_maintenance_state_file(), deleted=deleted_manifests
            )
            state.pop("evicted_images", None)
            plan["maintenance_state"] = state
        except OSError as exc:
            plan["maintenance_state_error"] = str(exc)

    usage = disk_usage_fn(config)
    plan["registry_disk"] = usage.to_dict() if usage is not None else None
    return plan
