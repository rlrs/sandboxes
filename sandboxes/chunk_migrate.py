"""Chunk-store OCI manifest release and base regeneration helpers."""
from __future__ import annotations

from contextlib import nullcontext
import json
import os
from pathlib import Path
import sqlite3

DURABLE_OWNERS = ("image-pool:", "image-foundation:", "shared-task:", "shared-source:")
CLI = "import sys; from sandboxes.cli import main; sys.exit(main(sys.argv[1:]))"
# Lease owners a released image serves without its OCI manifest: catalog
# owners (image_roots answers for the image), and routes and create pulls (both
# carry the dispatched root). Any other owner (a build's FROM, an image pull,
# one unknown) keeps the manifest.
OCI_FREE_OWNERS = DURABLE_OWNERS + ("sandbox-route:", "create-image-pull:", "image-recipe-pinned:")


def pinned_references(values):
    """(repository, digest) for every pinned image reference found in nested values."""
    from .managed_registry import manifest_digest_from_image_ref, registry_repository_tag_from_image_ref
    found, stack = set(), list(values)
    while stack:
        value = stack.pop()
        if isinstance(value, dict):
            stack.extend(value.values())
        elif isinstance(value, (list, tuple)):
            stack.extend(value)
        elif isinstance(value, str) and "@sha256:" in value:
            if value.lstrip().startswith(("{", "[")):
                try:
                    stack.append(json.loads(value))
                except ValueError:
                    pass
                continue
            coordinates, digest = registry_repository_tag_from_image_ref(value), manifest_digest_from_image_ref(value)
            if coordinates and digest:
                found.add((coordinates[0], digest))
    return found


def build_inputs(catalog_file):
    """Images a build names (prepared sources, foundations, decisions): their
    OCI manifests stay byte-identical (plan §5). Also family by foundation."""
    inputs, families = set(), {}
    if not Path(catalog_file).exists():
        return inputs, families
    db = sqlite3.connect(f"file:{catalog_file}?mode=ro", uri=True)
    try:
        for table in ("prepared_sources", "prepared_foundations", "prepared_decisions"):
            for row in db.execute(f"SELECT * FROM {table}"):  # noqa: S608 - fixed table names
                inputs |= pinned_references(row)
        for family, payload in db.execute("SELECT family, payload FROM prepared_foundations"):
            for key in pinned_references([payload]):
                families.setdefault(key, f"foundation:{family}")
    finally:
        db.close()
    return inputs, families


def manifest_readers(routing_store):
    """(repository, digest or tag) that may still resolve through the manifest:
    a route without a pinned root (it predates dispatch, and a wake or move
    reads the annotation), and every prepared sandbox."""
    from .managed_registry import manifest_digest_from_image_ref, registry_repository_tag_from_image_ref
    state = routing_store.load()
    refs = [str(route.spec.get("image") or "") for route in state.sandboxes.values()
            if isinstance(route.spec, dict) and not route.spec.get("environment_root")]
    refs += [str(getattr(item, "image", "") or "") for item in state.prepared.values()]
    return {(coordinates[0], manifest_digest_from_image_ref(ref) or coordinates[1])
            for ref in refs if (coordinates := registry_repository_tag_from_image_ref(ref))}


def receipt_binds(row, receipt):
    """A verified regeneration receipt for this row's root and config."""
    import base64
    from .environment_artifact import content_digest
    try:
        return (receipt.get("verified") is True and receipt.get("root") == row["new_root"]
                and content_digest(base64.b64decode(receipt["config"], validate=True)) == row["config_digest"])
    except (KeyError, TypeError, ValueError):
        return False


def release_oci(roots, client, usage, wave, *, catalog_file, routing_store, keys=None, execute=False,
                include_build_inputs=False, receipts=None):
    """Delete the OCI manifest of each released image that is not a build input,
    after remembering its tags, so its tag and digest references resolve from
    image_roots. Deletes are fenced inside the usage store's writer transaction."""
    from datetime import datetime, timezone
    from .managed_registry import RegistryRequestError, is_digest_protection_tag
    from .registry_retention import REFERENCE_PRUNE_BATCH, list_repository_tags
    inputs, readers, done = build_inputs(catalog_file)[0], manifest_readers(routing_store), roots.oci_released()
    regenerable, receipts = roots.regenerable(), receipts or {}
    summary = {"wave": wave, "execute": execute, "images": 0, "build_inputs": 0, "gone": 0, "read_by_routes": 0,
               "leased": {}, "released": 0, "layer_bytes": 0, "unique_layer_bytes": 0, "errors": {},
               "no_receipt": 0}
    listed, pending, sizes, receipted = {}, [], {}, {}
    for row in roots.rows(wave=wave, state="released"):
        key = (row["repository"], row["manifest_digest"])
        if keys is not None and key not in keys:
            continue
        summary["images"] += 1
        if key in receipts and receipt_binds(row, receipts[key]):
            receipted[key] = receipts[key]
        if row["build_input"] or key in inputs:  # The catalog is reread: a decision may name it since.
            summary["build_inputs"] += 1
            if not include_build_inputs:
                continue
            if key not in receipted and key not in regenerable:
                summary["no_receipt"] += 1
                continue
        try:
            if key[0] not in listed:
                listed[key[0]] = list_repository_tags(client, key[0])
            tags = sorted(record.tag for record in listed[key[0]]
                          if record.digest == key[1] and not is_digest_protection_tag(record.tag))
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
        pending.append((key, tags, layers))
    for start in range(0, len(pending), REFERENCE_PRUNE_BATCH):
        batch, deleted = pending[start:start + REFERENCE_PRUNE_BATCH], []
        if execute:
            import base64
            for key, tags, _layers in batch:  # Remembered before any delete.
                roots.record_tags(*key, tags)
                if key in receipted:
                    roots.record_regeneration(*key, root=receipted[key]["root"], diff_id=receipted[key]["diff_id"],
                                              config=base64.b64decode(receipted[key]["config"]))
        with usage.lease_fence() if execute else nullcontext(usage.snapshot()) as snapshot:
            now, holders = datetime.now(timezone.utc), {}
            for lease in snapshot.leases.values():
                if lease.is_active(now) and not lease.owner.startswith(OCI_FREE_OWNERS):
                    holders.setdefault((lease.repository, lease.digest), lease.owner.split(":", 1)[0])
            for key, tags, layers in batch:
                if key in holders:
                    summary["leased"][holders[key]] = summary["leased"].get(holders[key], 0) + 1
                    continue
                if execute:
                    try:
                        client.delete_manifest(*key)
                    except (OSError, RegistryRequestError) as exc:
                        if getattr(exc, "status_code", None) != 404:
                            summary["errors"]["@".join(key)] = f"{type(exc).__name__}: {exc}"[:300]
                            continue
                deleted.append((key, layers))
        for key, layers in deleted:
            if execute:
                roots.mark_oci_released(*key, layer_bytes=layers.total_size)
            summary["released"] += 1
            summary["layer_bytes"] += layers.total_size
            sizes.update((layer.digest, layer.size) for layer in layers.layers)
    summary["unique_layer_bytes"] = sum(sizes.values())
    return summary


def linked_revisions(repositories_dir):
    """(repository) -> the manifest digests Distribution still links in it, untagged
    ones included: the registry API lists tags only."""
    def revisions(repository):
        path = Path(repositories_dir).joinpath(*repository.split("/"), "_manifests", "revisions", "sha256")
        try:
            return sorted("sha256:" + name for name in os.listdir(path) if (path / name / "link").exists())
        except FileNotFoundError:
            return []
    return revisions


def release_originals(roots, client, usage, *, revisions, execute=False):
    """After release-oci: delete an OCI-released image's untagged manifests that
    carry its exact config (the build's output before the environment
    annotation moved its tags)."""
    from datetime import datetime, timezone
    from .managed_registry import RegistryRequestError
    from .registry_retention import REFERENCE_PRUNE_BATCH, list_repository_tags
    configs = {(row["repository"], row["manifest_digest"]): row["config_digest"]
               for row in roots.rows(state="released")}
    summary = {"execute": execute, "images": 0, "originals": 0, "other_config": 0, "leased": 0, "released": 0,
               "layer_bytes": 0, "errors": {}}
    pending, listed = [], {}
    for (repository, digest) in sorted(roots.oci_released()):
        config = configs.get((repository, digest))
        if config is None:
            continue
        summary["images"] += 1
        for candidate in revisions(repository):
            if candidate == digest:
                continue
            try:
                document, _ = client.manifest_document(repository, candidate)
                if repository not in listed:
                    listed[repository] = list_repository_tags(client, repository)
                tags = [record.tag for record in listed[repository] if record.digest == candidate]
            except RegistryRequestError as exc:
                if exc.status_code != 404:
                    summary["errors"][f"{repository}@{candidate}"] = f"{type(exc).__name__}: {exc}"[:300]
                continue
            if tags or (document.get("config") or {}).get("digest") != config:
                summary["other_config"] += not tags
                continue
            summary["originals"] += 1
            pending.append((repository, candidate, sum(int(item.get("size", 0)) for item in document.get("layers", []))))
    for start in range(0, len(pending), REFERENCE_PRUNE_BATCH):
        batch = pending[start:start + REFERENCE_PRUNE_BATCH]
        with usage.lease_fence() if execute else nullcontext(usage.snapshot()) as snapshot:
            now = datetime.now(timezone.utc)
            held = {(lease.repository, lease.digest) for lease in snapshot.leases.values() if lease.is_active(now)}
            for repository, candidate, size in batch:
                if (repository, candidate) in held:
                    summary["leased"] += 1
                    continue
                if execute:
                    try:
                        client.delete_manifest(repository, candidate)
                    except (OSError, RegistryRequestError) as exc:
                        if getattr(exc, "status_code", None) != 404:
                            summary["errors"][f"{repository}@{candidate}"] = f"{type(exc).__name__}: {exc}"[:300]
                            continue
                summary["released"] += 1
                summary["layer_bytes"] += size
    return summary


def regenerate_image(roots, environments, index, repository, digest, *, work_root, nydus_image, access=None,
                     reserve_bytes=0):
    """Push an OCI-released image's verified regeneration as the copy builds
    take as their base (``ucloud-regenerated``); record its digest, or the error."""
    from .chunk_convert import unpack_environment
    from .gateway.base_regeneration import REGENERATED_REPOSITORY, regenerated_tag
    receipt = roots.regeneration(repository, digest)
    if receipt is None:
        raise ValueError(f"{repository}@{digest} has no verified regeneration")
    try:
        result = unpack_environment(environments, index, receipt["root"], repository=REGENERATED_REPOSITORY,
                                    tag=regenerated_tag(repository, digest), work_root=work_root,
                                    nydus_image=nydus_image, access=access, image_config=receipt["config"],
                                    diff_id=receipt["diff_id"], reserve_bytes=reserve_bytes)
    except Exception as exc:
        roots.mark_regenerated(repository, digest, error=f"{type(exc).__name__}: {exc}")
        raise
    roots.mark_regenerated(repository, digest, digest=result["manifest_digest"])
    return result


def regeneration_available(config):
    """The gateway regenerates released build bases (config) and can (nydus-image here)."""
    import shutil
    selected = config.immutable_environments
    return bool(selected.regenerate_bases and shutil.which(selected.chunk_store.nydus_image))


def regenerate_command(config, roots, environments, image):
    """Run by the gateway per missing copy (or by an operator ahead of builds)."""
    from .chunk_convert import store_reads
    from .chunk_index import ChunkIndexClient
    from .environment_config import read_token
    from .gateway.base_regeneration import SCRATCH_RESERVE_BYTES, regeneration_claim, regeneration_root
    if not regeneration_available(config):
        raise ValueError("regenerate needs immutable_environments.regenerate_bases and chunk_store.nydus_image")
    repository, _, digest = image.partition("@")
    store, work_root = config.immutable_environments.chunk_store, regeneration_root(config.control_state_file().parent)
    with regeneration_claim(work_root, repository, digest) as claimed:
        if not claimed:
            return {"image": image, "in_progress": True}
        os.nice(10)  # Behind the gateway's request threads.
        index = ChunkIndexClient(store.index_url, read_token(store.read_token_file).decode())
        return regenerate_image(roots, environments, index, repository, digest, work_root=work_root / "work",
                                nydus_image=store.nydus_image, access=store_reads(store, store.read_token_file),
                                reserve_bytes=SCRATCH_RESERVE_BYTES)


def gateway_command(args):
    from .config import DeploymentConfig
    from .environment_config import environment_registry_from_deployment
    from .gateway.image_roots import ImageRootsStore, roots_path
    config = DeploymentConfig.from_file(args.config)
    environments = environment_registry_from_deployment(config)
    if environments is None:
        raise ValueError("the deployment has no immutable_environments block")
    roots, command = ImageRootsStore(roots_path(config.image_file())), args.chunk_migrate_command
    if command == "regenerate":
        result = regenerate_command(config, roots, environments, args.image)
    else:
        if args.out:
            args.out.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in roots.rows()))
        result, oci = {}, roots.oci_released()
        for row in roots.rows():
            states = result.setdefault(row["wave"], {})
            for state in (row["state"], "oci_released") if (row["repository"], row["manifest_digest"]) in oci \
                    else (row["state"],):
                states[state] = states.get(state, 0) + 1
    print(json.dumps(result, sort_keys=True))
    return 0 if not (result.get("refused") or result.get("errors")) else 1


def add_commands(subparsers):
    migrate = subparsers.add_parser("chunk-migrate", help="Chunk-store base regeneration and root status.")
    commands = migrate.add_subparsers(dest="chunk_migrate_command", required=True)
    regen = commands.add_parser("regenerate", help="Push an OCI-released image's verified regeneration for builds (gateway).")
    regen.add_argument("--config", type=Path, required=True)
    regen.add_argument("--image", required=True, help="repository@sha256:digest")
    regen.set_defaults(func=gateway_command)
    status = commands.add_parser("status", help="image_roots rows per wave and state.")
    status.add_argument("--config", type=Path, required=True)
    status.add_argument("--out", type=Path, help="also write every row (JSON lines)")
    status.set_defaults(func=gateway_command)
