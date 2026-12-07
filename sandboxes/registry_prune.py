"""Registry retention, LRU eviction, and stale image-record pruning workflow.

Extracted from ``sandboxes.cli`` with explicit I/O factories (``client_factory``,
``disk_usage_fn``) so callers and tests can inject registry transport and disk
probes without patching CLI module globals.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from pathlib import Path
import sys
from typing import Any, Callable
from urllib.parse import urlparse

from .config import DeploymentConfig
from .images import ImageRecord, ImageStore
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
    SNAPSHOT_REASON,
    EnvironmentBlobIndex,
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
    image_file: Path,
    registry_tags: set[tuple[str, str]],
) -> list[ImageRecord]:
    if not registry_tags:
        return []
    store = ImageStore(image_file)
    records = store.load()
    tags_to_remove = [
        record.tag
        for record in records.values()
        if registry_repository_tag_from_image_ref(record.tag) in registry_tags
    ]
    return store.delete_by_tags(tags_to_remove)


def remove_stale_private_build_image_records(
    image_file: Path,
    client: RegistryClient,
) -> list[ImageRecord]:
    from .gateway.image_roots import released_lookup

    store = ImageStore(image_file)
    records = store.load()
    tags_to_remove: list[str] = []
    released = released_lookup(image_file)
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
    usage_snapshot = usage_store.snapshot()
    data_dir = (
        config.registry_data_dir()
        if config.registry_store.kind == "filesystem"
        and config.registry_data_dir().is_dir()
        else None
    )
    routing_store = open_routing_store(config.routing_file())
    environments = (
        (
            ImageEnvironmentIndex(client),
            EnvironmentBlobIndex(client, config.immutable_environments.repository),
        )
        if config.immutable_environments is not None
        else None
    )

    def blobs(repository: str, digest: str) -> dict[str, int]:
        result = manifest_blob_sizes(client, repository, digest)
        if environments is not None:
            roots, environment_blobs = environments
            try:
                result.update(environment_blobs.blobs(roots.root(repository, digest)))
            except (RegistryRequestError, ValueError):
                pass
        return result

    from .gateway.image_roots import retention_view

    _mapped_roots, dispatched = retention_view(config.image_file())
    now = utc_now()
    plan = select_lru_evictions(
        managed_images(
            [
                record
                for record in images
                if (record.repository, record.digest) not in dispatched
            ],
            tag_time=RegistryTagClock(data_dir, usage_snapshot.records),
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
        config.image_file(),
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
    usage_snapshot = usage_store.snapshot()
    leased = usage_snapshot.active_lease_digests()
    data_dir = (
        config.registry_data_dir()
        if config.registry_store.kind == "filesystem"
        and config.registry_data_dir().is_dir()
        else None
    )
    tag_time = RegistryTagClock(data_dir, usage_snapshot.records)
    now = utc_now()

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

    outcomes: list[tuple[ReferenceRetentionDecision, list[RegistryTag]]] = []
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
        outcomes.append((decision, deleted_snapshots))

    if present(ENVIRONMENT_REASON):
        environment_repository = repositories[ENVIRONMENT_REASON]
        excluded = set(repositories.values())
        index = ImageEnvironmentIndex(client)
        from .gateway.image_roots import retention_view

        mapped_roots, dispatched = retention_view(config.image_file())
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
            except (RegistryRequestError, ValueError) as exc:
                decision = skip(
                    ENVIRONMENT_REASON, f"environment liveness unknown: {exc}"
                )
        deleted_environments: list[RegistryTag] = []
        if execute and decision.delete:
            mapped_roots, dispatched = retention_view(config.image_file())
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
            deleted_environments = execute_reference_prune(
                client,
                decision,
                usage_store=usage_store,
                still_unreferenced=still_unreferenced_environment(
                    fresh, tag_time, now - timedelta(seconds=grace)
                ),
            )
        outcomes.append((decision, deleted_environments))

    for decision, deleted in outcomes:
        item = decision.to_dict()
        if execute:
            item["deleted_manifests"] = len({record.digest for record in deleted})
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
        build_inputs,
        linked_revisions,
        release_oci,
        release_originals,
    )
    from .environment_artifact import (
        EnvironmentArtifactRegistry,
        RafsEnvironmentComponent,
        load_image_environment,
    )
    from .environment_config import load_trusted_keys
    from .gateway.image_roots import ImageRootsStore, roots_path
    from .prepared_images import catalog_path

    try:
        trusted_keys = load_trusted_keys(environments_cfg.trusted_keys_file)
    except (OSError, ValueError) as exc:
        return {"skipped": f"environment trust unavailable: {exc}"}, set(), 0

    environments = EnvironmentArtifactRegistry(
        client, environments_cfg.repository, trusted_keys
    )
    roots = ImageRootsStore(roots_path(config.image_file()))
    usage_snapshot = usage_store.snapshot()
    data_dir = (
        config.registry_data_dir()
        if config.registry_store.kind == "filesystem"
        and config.registry_data_dir().is_dir()
        else None
    )
    tag_time = RegistryTagClock(data_dir, usage_snapshot.records)
    now = utc_now()
    grace = config.registry_reference_grace_seconds
    cutoff = now - timedelta(seconds=grace)

    by_key: dict[tuple[str, str], list[RegistryTag]] = {}
    for record in remaining_images:
        if not record.repository.startswith("ucloud-managed/"):
            continue
        by_key.setdefault((record.repository, record.digest), []).append(record)

    catalog = catalog_path(config.image_file())
    inputs, _ = build_inputs(catalog)
    eligible: list[tuple[str, str, str, str]] = []
    skipped_recent = 0
    skipped_non_rafs = 0
    skipped_build_input = 0
    errors: dict[str, str] = {}
    for (repo, digest), aliases in sorted(by_key.items()):
        if (repo, digest) in inputs:
            skipped_build_input += 1
            continue
        times = [tag_time(alias) for alias in aliases]
        if any(ts is None or ts >= cutoff for ts in times):
            skipped_recent += 1
            continue
        try:
            attached = load_image_environment(environments, repo, digest, required=False)
            if attached is None:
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
        "skipped_recent": skipped_recent,
        "skipped_non_rafs": skipped_non_rafs,
        "skipped_build_input": skipped_build_input,
        "released_manifests": 0,
        "released_originals": 0,
        "errors": errors,
    }

    released_tags: set[tuple[str, str]] = set()
    deleted_count = 0
    routing_store = open_routing_store(config.routing_file())
    try:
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
                    catalog_file=catalog,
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
    finally:
        getattr(routing_store, "close", lambda: None)()

    return summary, released_tags, deleted_count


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
    usage_store = RegistryUsageStore(config.registry_usage_file())
    usage_snapshot = usage_store.snapshot()
    usage_records = usage_snapshot.records
    reference_repositories = reference_retained_repositories(config)
    cache_policy = None
    excluded_repositories = list(reference_repositories.values())
    if config.builder.buildx_cache_ref:
        from .build_cache import RegistryBuildCache

        cache_policy = RegistryBuildCache(
            config.builder.buildx_cache_ref,
            registry_url=config.registry_url,
            max_bytes=config.builder.buildx_cache_max_bytes,
            max_entries=config.builder.buildx_cache_max_entries,
            max_age_seconds=config.builder.buildx_cache_max_age_seconds,
        )
        excluded_repositories.append(cache_policy.repository)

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
            config.image_file(),
            {(record.repository, record.tag) for record in deleted},
        )
        removed.extend(
            remove_stale_private_build_image_records(config.image_file(), client)
        )
        plan["removed_image_records"] = [
            item.to_dict() for item in dedupe_image_records(removed)
        ]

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

    cache_deleted = 0
    if cache_policy is not None and (
        not repository_prefix
        or cache_policy.repository.startswith(repository_prefix)
    ):
        try:
            plan["build_cache"] = cache_policy.prune(execute=execute)
            cache_deleted = plan["build_cache"].get("deleted_manifests", 0)
        except (OSError, ValueError, RuntimeError) as exc:
            plan["build_cache"] = {
                "error": type(exc).__name__,
                "deleted_manifests": 0,
            }

    if execute:
        deleted_manifests = len(
            {(item.repository, item.digest) for item in (*deleted, *evicted)}
        )
        deleted_manifests += rafs_deleted_manifests
        deleted_manifests += sum(
            item["deleted_manifests"] for item in reference["decisions"]
        )
        deleted_manifests += cache_deleted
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
