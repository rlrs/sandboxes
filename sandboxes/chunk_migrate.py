"""Chunk-store OCI manifest release and base regeneration helpers."""
from __future__ import annotations

from collections import Counter
from itertools import batched
import json
from pathlib import Path

from .managed_registry import (
    REFERENCE_PRUNE_BATCH, RegistryRequestError, delete_manifests, group_tags,
    is_digest_protection_tag, manifest_digest_from_image_ref, registry_repository_tag_from_image_ref,
)
from .registry_retention import list_repository_tags

DURABLE_OWNERS = ("image-pool:", "image-foundation:", "shared-task:", "shared-source:")
# Lease owners a released image serves without its OCI manifest: catalog
# owners (image_roots answers for the image), and routes and create pulls (both
# carry the dispatched root). Any other owner (a build's FROM, an image pull,
# one unknown) keeps the manifest.
OCI_FREE_OWNERS = DURABLE_OWNERS + ("sandbox-route:", "create-image-pull:", "image-recipe-pinned:")


def manifest_readers(routing_store):
    """(repository, digest or tag) that may still resolve through the manifest:
    a route without a pinned root (it predates dispatch, and a wake or move
    reads the annotation), and every prepared sandbox."""
    state = routing_store.load()
    refs = [str(route.spec.get("image") or "") for route in state.sandboxes.values()
            if isinstance(route.spec, dict) and not route.spec.get("environment_root")]
    refs += [str(getattr(item, "image", "") or "") for item in state.prepared.values()]
    return {(coordinates[0], manifest_digest_from_image_ref(ref) or coordinates[1])
            for ref in refs if (coordinates := registry_repository_tag_from_image_ref(ref))}


def release_oci(roots, client, usage, wave, *, routing_store, keys=None, execute=False):
    """Delete the OCI manifest of each released image that is not a build input,
    after remembering its tags, so its tag and digest references resolve from
    image_roots. Deletes are fenced inside the usage store's writer transaction."""
    readers, done = manifest_readers(routing_store), roots.oci_released()
    summary = {"wave": wave, "execute": execute, "images": 0, "build_inputs": 0, "gone": 0, "read_by_routes": 0,
               "leased": {}, "released": 0, "layer_bytes": 0, "unique_layer_bytes": 0, "errors": {}}
    listed, pending, sizes = {}, {}, {}
    for row in roots.rows(wave=wave, state="released"):
        key = (row["repository"], row["manifest_digest"])
        if keys is not None and key not in keys:
            continue
        summary["images"] += 1
        if row["build_input"]:
            summary["build_inputs"] += 1
            continue
        try:
            if key[0] not in listed:
                listed[key[0]] = group_tags(list_repository_tags(client, key[0]))
            tags = sorted(t.tag for t in listed[key[0]].get(key, ()) if not is_digest_protection_tag(t.tag))
            layers = client.manifest_layers(*key)
        except RegistryRequestError as exc:
            if exc.status_code != 404:
                summary["errors"]["@".join(key)] = f"{type(exc).__name__}: {exc}"[:300]
                continue
            summary["gone"] += 1
            if execute and key not in done:
                roots.mark_oci_released(*key, layer_bytes=0, detail="already gone")
            continue
        except (OSError, ValueError) as exc:
            summary["errors"]["@".join(key)] = f"{type(exc).__name__}: {exc}"[:300]
            continue
        if any((key[0], name) in readers for name in (key[1], *tags)):
            summary["read_by_routes"] += 1
            continue
        pending[key] = (tags, layers)
    blocked = {}
    for batch in batched(pending, REFERENCE_PRUNE_BATCH):
        if execute:
            for key in batch:
                roots.record_tags(*key, pending[key][0])
        deleted = delete_manifests(
            client, usage, batch, execute=execute, exempt_owners=OCI_FREE_OWNERS,
            errors=summary["errors"], blocked=blocked, missing="released",
        )
        for key in deleted:
            layers = pending[key][1]
            if execute:
                roots.mark_oci_released(*key, layer_bytes=layers.total_size)
            summary["released"] += 1
            summary["layer_bytes"] += layers.total_size
            sizes.update((layer.digest, layer.size) for layer in layers.layers)
    summary["leased"] = dict(Counter(owner.split(":", 1)[0] for owner in blocked.values()))
    summary["unique_layer_bytes"] = sum(sizes.values())
    return summary


def release_originals(roots, client, usage, *, revisions, execute=False):
    """Match untagged build outputs against all released configs in one pass per repository."""
    done = roots.oci_released()
    configs = {}
    summary = {"execute": execute, "images": 0, "originals": 0, "other_config": 0, "leased": 0, "released": 0,
               "layer_bytes": 0, "errors": {}}
    for row in roots.rows(state="released"):
        repo = row["repository"]
        if (repo, row["manifest_digest"]) in done:
            configs.setdefault(repo, set()).add(row["config_digest"])
            summary["images"] += 1

    pending = {}
    for repo, sources in configs.items():
        tagged = None
        for digest in revisions(repo):
            try:
                if tagged is None:
                    tagged = {tag.digest for tag in list_repository_tags(client, repo)}
                if digest in tagged:
                    continue
                doc, _ = client.manifest_document(repo, digest)
            except RegistryRequestError as exc:
                if exc.status_code != 404:
                    summary["errors"][f"{repo}@{digest}"] = f"{type(exc).__name__}: {exc}"[:300]
                continue
            if (doc.get("config") or {}).get("digest") not in sources:
                summary["other_config"] += 1
            elif (repo, digest) not in done:
                pending[repo, digest] = sum(int(item.get("size", 0)) for item in doc.get("layers", []))
    blocked = {}
    deleted = delete_manifests(
        client, usage, pending, execute=execute, errors=summary["errors"], blocked=blocked, missing="released",
    )
    summary.update(originals=len(pending), leased=len(blocked), released=len(deleted),
                   layer_bytes=sum(pending[key] for key in deleted))
    return summary


def gateway_command(args):
    from .config import DeploymentConfig
    from .environment_config import environment_registry_from_deployment
    from .gateway.image_roots import ImageRootsStore
    config = DeploymentConfig.from_file(args.config)
    if environment_registry_from_deployment(config) is None:
        raise ValueError("the deployment has no immutable_environments block")
    roots = ImageRootsStore(config.routing_file())
    if args.out:
        args.out.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in roots.rows()))
    result, oci = {}, roots.oci_released()
    for row in roots.rows():
        states = result.setdefault(row["wave"], {})
        for state in (row["state"], "oci_released") if (row["repository"], row["manifest_digest"]) in oci \
                else (row["state"],):
            states[state] = states.get(state, 0) + 1
    print(json.dumps(result, sort_keys=True))
    return 0


def add_commands(subparsers):
    migrate = subparsers.add_parser("chunk-migrate", help="Chunk-store root status.")
    commands = migrate.add_subparsers(dest="chunk_migrate_command", required=True)
    status = commands.add_parser("status", help="image_roots rows per wave and state.")
    status.add_argument("--config", type=Path, required=True)
    status.add_argument("--out", type=Path, help="also write every row (JSON lines)")
    status.set_defaults(func=gateway_command)
