"""Online registry pruning. All policies operate on whole (repository, digest) manifests."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from itertools import batched, chain
from pathlib import Path
import sys
from typing import Any, Callable, Iterable
from urllib.parse import urlparse

from .chunk_migrate import OCI_FREE_OWNERS, manifest_readers, release_oci, release_originals
from .config import DeploymentConfig
from .environment_artifact import EnvironmentArtifactRegistry, RafsEnvironmentComponent, load_image_environment
from .environment_config import load_trusted_keys
from .gateway.image_resolution import GatewayImageStore
from .gateway.image_roots import ImageRootsStore, released_lookup, retention_view
from .managed_registry import (
    REFERENCE_PRUNE_BATCH, ManifestKey, RegistryClient, RegistryTag,
    RegistryUsageGenerationChanged, RegistryUsageStore, apply_registry_usage, delete_manifests,
    execute_registry_prune, group_tags, list_registry_tags, registry_host_from_image_ref,
    registry_repository_tag_from_image_ref, select_prune_candidates,
)
from .models import utc_now
from .registry_disk import (
    RegistryDiskUsage, record_image_evictions, record_registry_prune, registry_disk_usage,
)
from .registry_retention import (
    ENVIRONMENT_REASON, MANAGED_IMAGE_REPOSITORY_PREFIX, SNAPSHOT_REASON,
    ImageEnvironmentIndex, ReferenceRetentionDecision, RegistryTagClock, environment_live_identities,
    execute_reference_prune, hold_unrecorded_conversions, list_repository_tags, managed_images,
    manifest_blob_sizes, manifest_layer_bytes, routing_image_identities, select_lru_evictions,
    select_unreferenced, snapshot_live_identities, still_unreferenced_environment,
)
from .registry_sweep import DistributionTree
from .routing import open_routing_store


BUILD_CACHE_KEEP_LIMIT = 3


def _tagged_digests(repo: Path) -> set[str]:
    # Do not use glob here: a directory read error must not look like zero tags.
    try:
        tags = list((repo / "_manifests" / "tags").iterdir())
    except FileNotFoundError:
        return set()
    digests = set()
    for tag in tags:
        try:
            digests.add((tag / "current" / "link").read_text(encoding="ascii").strip())
        except FileNotFoundError:
            continue
    return digests


class _RegistryPrune:
    """One run's image inventory, with aliases removed together as each policy succeeds.

    The inventory is for planning. Re-read mutable owners before execution and
    check leases under the writer lock through each bounded batch of deletes.
    """

    def __init__(self, config: DeploymentConfig, client: RegistryClient, execute: bool, prefix: str):
        self.config = config
        self.client = client
        self.execute = execute
        self.prefix = prefix
        self.routing = open_routing_store(config.routing_file())
        self.usage = RegistryUsageStore(self.routing)
        self.images = GatewayImageStore(self.routing)
        self.roots = ImageRootsStore(self.routing)
        self.references = {}
        if config.snapshot_store.kind == "registry":
            self.references[SNAPSHOT_REASON] = config.sandbox.storage_native_repository
        if config.immutable_environments is not None:
            self.references[ENVIRONMENT_REASON] = config.immutable_environments.repository
        self.cache_repos = {"ucloud-build-cache"}
        cache = registry_repository_tag_from_image_ref(config.builder.buildx_cache_ref or "")
        if cache:
            self.cache_repos.add(cache[0])
        self.tree = None
        if config.registry_store.kind == "filesystem" and config.registry_data_dir().is_dir():
            self.tree = DistributionTree(config.registry_data_dir())
        self.grace = config.registry_reference_grace_seconds
        self.now = utc_now()
        self.cutoff = self.now - timedelta(seconds=self.grace)
        self.remaining: dict[ManifestKey, list[RegistryTag]] = {}
        self.deleted_count = 0

    def _refresh_usage(self):
        snapshot = self.usage.snapshot()
        self.leased = snapshot.active_lease_digests()
        self.tag_time = RegistryTagClock(self.tree.root if self.tree else None, snapshot.records)
        return snapshot

    def _remove(self, keys: Iterable[ManifestKey]) -> int:
        count = 0
        for key in keys:
            self.remaining.pop(key, None)
            count += 1
        if self.execute:
            self.deleted_count += count
        return count

    def _remove_image_records(self, deleted: list[RegistryTag], *, check_stale=False):
        """Remove gateway entries for deleted tags and stale private builds.

        A released image can still resolve from image_roots after its tags disappear.
        """
        tags = {(r.repository, r.tag) for r in deleted}
        if not tags and not check_stale:
            return []
        hosts = {"ucloud-sandbox-registry:5000", "localhost:5000", "127.0.0.1:5000"}
        if check_stale and (host := urlparse(self.client.base_url).netloc):
            hosts.add(host)
        released = released_lookup(self.routing)
        remove = []
        for record in self.images.load().values():
            parsed = registry_repository_tag_from_image_ref(record.tag)
            if parsed in tags:
                remove.append(record.tag)
            elif (check_stale and parsed and record.pushed and record.source.startswith("build:")
                  and registry_host_from_image_ref(record.tag) in hosts):
                try:
                    exists = self.client.tag_exists(*parsed)
                except (OSError, ValueError):
                    continue
                if not exists and not released(*parsed, record.manifest_digest):
                    remove.append(record.tag)
        return self.images.delete_by_tags(remove)

    def age(self) -> dict[str, Any]:
        config = self.config
        deleted = []
        for attempt in range(3):
            snapshot = self._refresh_usage()
            records = list_registry_tags(
                self.client, repository_prefix=self.prefix, exclude_repositories=self.references.values(),
            )
            records = apply_registry_usage(records, snapshot.records)
            self.remaining = group_tags(records)
            candidates = select_prune_candidates(
                records, keep_per_repository=config.registry_keep_per_repository,
                max_age_days=config.registry_retention_days, use_last_used_at=True,
                active_leases=snapshot.leases, now=self.now,
            )
            if not self.execute:
                self._remove(group_tags(candidates))
                break
            try:
                # Count each committed deletion even if a concurrent touch
                # forces us to replan the remaining work.
                for key, aliases in group_tags(candidates).items():
                    committed = execute_registry_prune(
                        self.client, aliases, usage_store=self.usage,
                        expected_usage_generation=snapshot.generation, all_records=self.remaining[key],
                    )
                    if committed:
                        self._remove([key])
                        deleted.extend(committed)
                break
            except RegistryUsageGenerationChanged:
                if attempt == 2:
                    raise

        plan = {
            "execute": self.execute, "repository_prefix": self.prefix, "age_basis": "last_used_at",
            "keep_per_repository": config.registry_keep_per_repository,
            "max_age_days": config.registry_retention_days,
            "usage_generation": snapshot.generation, "active_lease_count": len(snapshot.leases),
            "usage_file": str(config.registry_usage_file()), "image_file": str(config.image_file()),
            "tags": [r.to_dict() for r in records], "delete": [r.to_dict() for r in candidates],
        }
        if self.execute:
            # A fresh scan after a retry may have found a replacement for a deleted tag.
            live = {(t.repository, t.tag) for t in chain.from_iterable(self.remaining.values())} if attempt else set()
            removed = self._remove_image_records(
                [tag for tag in deleted if (tag.repository, tag.tag) not in live], check_stale=True,
            )
            plan.update(deleted=[r.to_dict() for r in deleted], removed_image_records=[r.to_dict() for r in removed])
        return plan

    def build_cache(self):
        limit = min(max(0, self.config.registry_keep_per_repository), BUILD_CACHE_KEEP_LIMIT)
        kept = {"limit": 0, "leased": 0, "grace": 0, "age_unknown": 0}
        candidates = []
        for repo in self.cache_repos:
            times = {}
            for key, aliases in self.remaining.items():
                if key[0] == repo:
                    known = (t for tag in aliases if (t := self.tag_time(tag)) is not None)
                    times[key] = max(known, default=None)
            oldest = datetime.min.replace(tzinfo=timezone.utc)
            for rank, key in enumerate(sorted(times, key=lambda k: times[k] or oldest, reverse=True)):
                if rank < limit:
                    kept["limit"] += 1
                elif key in self.leased:
                    kept["leased"] += 1
                elif times[key] is None:
                    kept["age_unknown"] += 1
                elif times[key] >= self.cutoff:
                    kept["grace"] += 1
                else:
                    candidates.extend(self.remaining[key])
        deleted = execute_reference_prune(
            self.client, candidates, usage_store=self.usage, unused_since=self.cutoff,
        ) if self.execute else []
        count = self._remove(group_tags(deleted))
        return {
            "execute": self.execute, "keep_limit": limit, "candidates": len(group_tags(candidates)),
            "kept": kept, "deleted_manifests": count, "deleted_tags": len(deleted),
        }

    def evict(self, usage: RegistryDiskUsage, plan: dict[str, Any]):
        self._refresh_usage()
        _, dispatched = retention_view(self.routing)
        images = managed_images(
            (tag for key, aliases in self.remaining.items() if key not in dispatched for tag in aliases),
            tag_time=self.tag_time, blobs=lambda repo, digest: manifest_blob_sizes(self.client, repo, digest),
        )
        eviction = select_lru_evictions(
            images, used_bytes=usage.used_bytes, target_used_bytes=usage.target_used_bytes,
            grace_seconds=self.grace, live=routing_image_identities(self.routing),
            leased_digests=self.leased, now=self.now,
        )
        summary = plan["lru_eviction"] = eviction.to_dict()
        if not self.execute or not eviction.evict:
            self._remove(group_tags(eviction.records))
            return
        live = routing_image_identities(self.routing)
        evicted = execute_reference_prune(
            self.client, eviction.records, usage_store=self.usage, unused_since=self.cutoff,
            still_unreferenced=lambda r: f"{r.repository}@{r.digest}" not in live and f"{r.repository}:{r.tag}" not in live,
        )
        count = self._remove(group_tags(evicted))
        removed = self._remove_image_records(evicted)
        plan["removed_image_records"].extend(item.to_dict() for item in removed)
        if evicted:
            try:
                record_image_evictions(
                    self.config.registry_maintenance_state_file(),
                    [{"image_id": item.id, "tag": item.tag} for item in removed],
                )
            except OSError as exc:
                summary["tombstone_error"] = str(exc)
        summary.update(evicted_images=count, evicted_tags=len(evicted))
        print(f"registry disk pressure evicted {count} least-recently-used managed images", file=sys.stderr)

    def _revisions(self, repo: str):
        path = self.tree.repositories / repo / "_manifests" / "revisions"
        return self.tree.links(path)

    def _untagged(self, repo: str, stats: dict[str, Any]) -> list[ManifestKey]:
        tagged = _tagged_digests(self.tree.repositories / repo)
        candidates = []
        for digest, mtime in sorted(self._revisions(repo).items()):
            if digest in tagged:
                continue
            if mtime >= self.cutoff.timestamp():
                stats["skipped_recent"] += 1
            elif (repo, digest) in self.leased:
                stats["skipped_leased"] += 1
            else:
                candidates.append((repo, digest))
        return candidates

    def _delete_revisions(self, keys, errors):
        """Recheck tags once per repository per batch and stat only candidate links."""
        deleted = []
        for batch in batched(keys, REFERENCE_PRUNE_BATCH):
            tagged = {}

            def still_orphan(key, _snapshot):
                repo, digest = key
                path = self.tree.repositories / repo
                if repo not in tagged:
                    tagged[repo] = _tagged_digests(path)
                link = path / "_manifests/revisions/sha256" / digest.removeprefix("sha256:") / "link"
                try:
                    return digest not in tagged[repo] and link.stat().st_mtime < self.cutoff.timestamp()
                except FileNotFoundError:
                    return False

            deleted.extend(delete_manifests(
                self.client, self.usage, batch, revalidate=still_orphan, errors=errors,
            ))
        return self._remove(deleted)

    def _protected_revisions(self) -> set[str]:
        # Orphans have no tags. All routes and prepared images with a
        # pinned digest protect it, including readers of legacy manifests.
        live = routing_image_identities(self.routing)
        released = self.roots.oci_released()
        for record in self.images.load().values():
            parsed = registry_repository_tag_from_image_ref(record.tag)
            if parsed and record.manifest_digest:
                key = parsed[0], record.manifest_digest
                if key not in released:
                    live.add("@".join(key))
        return live

    def orphan_revisions(self):
        if not self.tree:
            return {"skipped": "non_filesystem_registry"}
        stats = {
            "execute": self.execute, "candidates": 0, "skipped_recent": 0, "skipped_leased": 0,
            "skipped_referenced": 0, "deleted_revisions": 0, "errors": {},
        }
        candidates = [
            key for repo, _ in self.tree.repository_roots()
            if repo.startswith(self.prefix) and (repo.startswith(MANAGED_IMAGE_REPOSITORY_PREFIX) or repo in self.cache_repos)
            for key in self._untagged(repo, stats)
        ]
        if candidates:
            protected = self._protected_revisions()
            eligible = [key for key in candidates if "@".join(key) not in protected]
            stats.update(candidates=len(eligible), skipped_referenced=len(candidates) - len(eligible))
            if self.execute and eligible:
                fresh = self._protected_revisions()
                stats["deleted_revisions"] = self._delete_revisions(
                    (key for key in eligible if "@".join(key) not in fresh), stats["errors"],
                )
        return stats

    def _environment_live(self, repository: str, index: ImageEnvironmentIndex, *, fresh=False):
        mapped, dispatched = retention_view(self.routing)
        if fresh:
            records = (
                record for repo in self.client.catalog() if repo not in self.references.values()
                for record in list_repository_tags(self.client, repo)
            )
        else:
            records = chain.from_iterable(self.remaining.values())
        roots = index.roots(record for record in records if record.key not in dispatched)
        return environment_live_identities(self.client, repository, roots | mapped)

    def _reference_decision(self, reason: str, repo: str):
        environment = reason == ENVIRONMENT_REASON
        if environment and self.prefix:
            skipped = ReferenceRetentionDecision(
                reason, repo, skipped="a repository prefix limits the managed image scan",
            ).to_dict()
            if self.execute:
                skipped.update(deleted_manifests=0, deleted_tags=0)
            return skipped
        index = ImageEnvironmentIndex(self.client)

        def live(*, fresh=False):
            if environment:
                return self._environment_live(repo, index, fresh=fresh)
            return snapshot_live_identities(self.routing)

        orphans = []
        extra = {}
        try:
            protected = live()
            decision = select_unreferenced(
                list_repository_tags(self.client, repo), reason=reason, repository=repo,
                live=protected, grace_seconds=self.grace, tag_time=self.tag_time,
                leased_digests=self.leased, now=self.now,
            )
            if environment:
                decision = hold_unrecorded_conversions(decision, self.tag_time, self.now)
                if decision.delete:
                    size = manifest_layer_bytes(self.client, repo, (r.digest for r in decision.delete))
                    decision = replace(decision, delete_layer_bytes=size)
                if self.tree and (self.tree.repositories / repo).is_dir():
                    stats = {"skipped_recent": 0, "skipped_leased": 0}
                    orphans = [key for key in self._untagged(repo, stats) if key[1] not in protected]
                    extra["orphan_revisions"] = len(orphans)
        except ValueError as exc:
            kind = "environment" if environment else "snapshot"
            decision = ReferenceRetentionDecision(reason, repo, skipped=f"{kind} liveness unknown: {exc}")

        deleted = []
        count = 0
        if self.execute and (decision.delete or orphans):
            fresh = live(fresh=True)
            check = (
                still_unreferenced_environment(fresh, self.tag_time, self.cutoff)
                if environment else lambda r: r.digest not in fresh and r.tag not in fresh
            )
            deleted = execute_reference_prune(
                self.client, decision, usage_store=self.usage, still_unreferenced=check,
            )
            count = self._remove(group_tags(deleted))
            if orphans:
                revisions = self._delete_revisions((key for key in orphans if key[1] not in fresh), {})
                count += revisions
                extra["deleted_orphan_revisions"] = revisions
        if self.execute:
            extra.update(deleted_manifests=count, deleted_tags=len(deleted))
        return decision.to_dict() | extra

    def reference_retention(self):
        decisions = []
        if self.references:
            catalog = set(self.client.catalog())
            self._refresh_usage()
            for reason, repo in self.references.items():
                if repo in catalog and repo.startswith(self.prefix):
                    decisions.append(self._reference_decision(reason, repo))
        return {"grace_seconds": self.grace, "decisions": decisions}

    def _release_duplicates(self, duplicates, errors):
        readers = manifest_readers(self.routing)
        released = []
        for batch in batched(duplicates, REFERENCE_PRUNE_BATCH):
            for repo, digest in batch:
                tags = [r.tag for r in self.remaining[repo, digest]]
                self.roots.record_tags(repo, duplicates[repo, digest], tags)
            released.extend(delete_manifests(
                self.client, self.usage, batch, errors=errors, exempt_owners=OCI_FREE_OWNERS, missing="released",
                revalidate=lambda key, _: key not in readers and all(
                    (key[0], alias.tag) not in readers for alias in self.remaining[key]
                ),
            ))
        return self._remove(released)

    def rafs_release(self):
        """Keep the signed RAFS root and aliases while retiring redundant OCI data."""
        cfg = self.config.immutable_environments
        if not cfg or not cfg.dispatch_roots or cfg.chunk_store is None:
            return {"skipped": "chunk_store_dispatch_disabled"}
        if self.prefix and not self.prefix.startswith("ucloud-managed"):
            return {"skipped": "repository_prefix_outside_managed"}
        try:
            trusted = load_trusted_keys(cfg.trusted_keys_file)
        except (OSError, ValueError) as exc:
            return {"skipped": f"environment trust unavailable: {exc}"}

        environments = EnvironmentArtifactRegistry(self.client, cfg.repository, trusted)
        self._refresh_usage()
        summary = {
            "execute": self.execute, "skipped_recent": 0, "skipped_non_rafs": 0, "released_manifests": 0,
            "released_duplicate_unannotated": 0, "released_originals": 0, "errors": {},
        }
        eligible = {}
        duplicates = {}
        released_configs = None
        for key, aliases in sorted(self.remaining.items()):
            repo, digest = key
            if not repo.startswith(MANAGED_IMAGE_REPOSITORY_PREFIX):
                continue
            if any(t is None or t >= self.cutoff for t in map(self.tag_time, aliases)):
                summary["skipped_recent"] += 1
                continue
            try:
                attached = load_image_environment(environments, *key, required=False)
                if attached:
                    root, env = attached
                    if type(environments.load(env.environment.base)) is RafsEnvironmentComponent:
                        eligible[key] = (root, env.source_image)
                        continue
                else:
                    if released_configs is None:
                        released_configs = {
                            (row["repository"], row["config_digest"]): row["manifest_digest"]
                            for row in self.roots.rows(state="released") if not row["build_input"]
                        }
                    doc, _ = self.client.manifest_document(*key)
                    released = released_configs.get((repo, (doc.get("config") or {}).get("digest")))
                    if released:
                        duplicates[key] = released
                        continue
                summary["skipped_non_rafs"] += 1
            except (OSError, ValueError) as exc:
                summary["errors"][f"{repo}@{digest}"] = f"{type(exc).__name__}: {exc}"[:200]
        summary.update(candidates=len(eligible), duplicate_unannotated_candidates=len(duplicates))

        if self.execute and eligible:
            detail = "auto-released RAFS image during registry prune"
            for key, (root, source) in eligible.items():
                row = self.roots.get(*key)
                if row is None:
                    self.roots.record_converted(
                        *key, config_digest=source, old_root=root, new_root=root, wave="auto",
                        build_input=False, detail=detail,
                    )
                    row = self.roots.get(*key)
                self.roots.release_built_root(*key, row["state"], detail=detail)
            result = release_oci(
                self.roots, self.client, self.usage, None, routing_store=self.routing,
                keys=eligible, execute=True,
            )
            summary["released_manifests"] = result["released"]
            summary["errors"].update(result["errors"])
            self.deleted_count += result["released"]
            for key in eligible.keys() & self.roots.oci_released().keys():
                self.remaining.pop(key, None)
        if self.execute and duplicates:
            summary["released_duplicate_unannotated"] = self._release_duplicates(duplicates, summary["errors"])
        if self.tree and not self.prefix:
            originals = release_originals(
                self.roots, self.client, self.usage, revisions=self._revisions, execute=self.execute,
            )
            summary["originals_found"] = originals["originals"]
            summary["errors"].update(originals["errors"])
            if self.execute:
                summary["released_originals"] = originals["released"]
                self.deleted_count += originals["released"]
        return summary


def summarize_registry_prune_plan(plan: dict[str, Any]) -> dict[str, Any]:
    """Compact summary suitable for systemd/syslog output."""
    counts = {
        "tags": "tag_count", "keep": "keep_count", "delete": "delete_count",
        "deleted": "deleted_count", "removed_image_records": "removed_image_record_count",
    }
    return {
        counts.get(key, key): len(value) if key in counts else value
        for key, value in plan.items()
    }


def run_registry_prune(
    config: DeploymentConfig,
    *,
    execute: bool,
    repository_prefix: str = "",
    evict_lru: bool = False,
    client_factory: Callable[[str], RegistryClient] = RegistryClient,
    disk_usage_fn: Callable[[DeploymentConfig], RegistryDiskUsage | None] = registry_disk_usage,
) -> dict[str, Any]:
    prune = _RegistryPrune(config, client_factory(config.registry_url), execute, repository_prefix)
    plan = prune.age()
    plan["build_cache_prune"] = prune.build_cache()
    plan["rafs_oci_release"] = prune.rafs_release()
    plan["orphan_revisions"] = prune.orphan_revisions()
    if evict_lru and not repository_prefix:
        usage = disk_usage_fn(config)
        if usage and usage.cleanup_needed:
            prune.evict(usage, plan)
    plan["reference_retention"] = prune.reference_retention()
    if execute:
        plan["deleted_manifest_count"] = prune.deleted_count
        try:
            state = record_registry_prune(config.registry_maintenance_state_file(), deleted=prune.deleted_count)
            state.pop("evicted_images", None)
            plan["maintenance_state"] = state
        except OSError as exc:
            plan["maintenance_state_error"] = str(exc)
    usage = disk_usage_fn(config)
    plan["registry_disk"] = usage.to_dict() if usage is not None else None
    return plan
