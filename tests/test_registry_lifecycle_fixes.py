"""Tests for pre-annotation cleanup, automatic RAFS OCI release, prune summary,
and idle-safe registry GC."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from sandboxes.chunk_convert import attach_converted_environment
from sandboxes.config import DeploymentConfig
from sandboxes.environment_artifact import (
    OCI_IMAGE,
    EnvironmentArtifactRegistry,
    attach_environment_to_image,
    canonical_bytes,
    content_digest,
    publish_environment,
    sign_rafs_component,
)
from sandboxes.environment_manifest import EnvironmentManifest
from sandboxes.gateway.image_roots import ImageRootsStore
from sandboxes.managed_registry import RegistryRequestError, RegistryTag, RegistryUsageStore
from sandboxes.routing import open_routing_store
from tests.support import postgres_routing_file
from sandboxes.registry_disk import RegistryDiskUsage, record_registry_prune
from sandboxes.registry_prune import (
    run_registry_prune,
    summarize_registry_prune_plan,
)
from sandboxes.systemd import cluster_is_idle_for_registry_gc, main as systemd_main

TEST_TIER = "contract"


class _FakeRegistryClient:
    """In-memory OCI registry double storing manifests by (repo, digest) and tags."""

    def __init__(self, base_url: str = "http://127.0.0.1:5000") -> None:
        self.base_url = base_url
        self.blobs: dict[str, bytes] = {}
        self.manifests: dict[tuple[str, str], bytes] = {}
        self.tags_map: dict[str, dict[str, str]] = {}
        self.uploads: dict[str, bytearray] = {}

    def start_blob_upload(self, repository: str) -> str:
        loc = f"/v2/{repository}/blobs/uploads/{len(self.uploads)}"
        self.uploads[loc] = bytearray()
        return loc

    def upload_blob_chunk(self, location: str, payload: bytes) -> str:
        self.uploads[location].extend(payload)
        return location

    def finish_blob_upload(self, location: str, digest: str) -> None:
        data = bytes(self.uploads.pop(location))
        self.blobs[digest] = data

    def abort_blob_upload(self, location: str) -> None:
        self.uploads.pop(location, None)

    def catalog(self) -> list[str]:
        return sorted(self.tags_map)

    def tags(self, repository: str) -> list[str]:
        return sorted(self.tags_map.get(repository, ()))

    def tag_exists(self, repository: str, tag: str) -> bool:
        return tag in self.tags_map.get(repository, {})

    def manifest_digest(self, repository: str, reference: str) -> str:
        if reference.startswith("sha256:"):
            if (repository, reference) not in self.manifests:
                raise RegistryRequestError(f"missing {repository}@{reference}", status_code=404)
            return reference
        digest = self.tags_map.get(repository, {}).get(reference)
        if not digest:
            raise RegistryRequestError(f"missing {repository}:{reference}", status_code=404)
        return digest

    def manifest_document(self, repository: str, reference: str):
        digest = self.manifest_digest(repository, reference)
        payload = self.manifests[(repository, digest)]
        return json.loads(payload.decode("utf-8")), {"Docker-Content-Digest": digest}

    def manifest_created_at(self, repository: str, reference: str) -> str:
        doc, _ = self.manifest_document(repository, reference)
        cfg = doc.get("config") or {}
        raw = self.blobs.get(cfg.get("digest", ""))
        if not raw:
            return ""
        return str(json.loads(raw.decode("utf-8")).get("created") or "")

    def tag_record(self, repository: str, tag: str) -> RegistryTag:
        digest = self.manifest_digest(repository, tag)
        return RegistryTag(
            repository=repository,
            tag=tag,
            digest=digest,
            created_at=self.manifest_created_at(repository, tag),
        )

    def manifest_layers(self, repository: str, reference: str):
        from types import SimpleNamespace

        doc, _ = self.manifest_document(repository, reference)
        layers = [
            SimpleNamespace(digest=item["digest"], size=int(item.get("size", 0)))
            for item in (doc.get("layers") or [])
            if isinstance(item, dict) and item.get("digest")
        ]
        return SimpleNamespace(layers=layers, total_size=sum(item.size for item in layers))

    def blob_exists(self, repository: str, digest: str) -> bool:
        return digest in self.blobs

    def put_blob(self, repository: str, payload: bytes, digest: str | None = None) -> str:
        actual = content_digest(payload)
        self.blobs[actual] = bytes(payload)
        return actual

    def blob_bytes(self, repository: str, digest: str, *, max_bytes: int = 16 * 1024 * 1024) -> bytes:
        if digest not in self.blobs:
            raise RegistryRequestError(f"missing blob {digest}", status_code=404)
        return self.blobs[digest]

    def put_manifest(self, repository: str, reference: str, payload: bytes, *, media_type: str = OCI_IMAGE) -> str:
        digest = content_digest(payload)
        self.manifests[(repository, digest)] = bytes(payload)
        if not reference.startswith("sha256:"):
            self.tags_map.setdefault(repository, {})[reference] = digest
        return digest

    def delete_manifest(self, repository: str, digest: str) -> None:
        if (repository, digest) not in self.manifests:
            raise RegistryRequestError(f"missing {repository}@{digest}", status_code=404)
        del self.manifests[(repository, digest)]
        repo_tags = self.tags_map.get(repository, {})
        for tag in [name for name, target in repo_tags.items() if target == digest]:
            del repo_tags[tag]


def _setup_rafs_image(
    client: _FakeRegistryClient,
    env_registry: EnvironmentArtifactRegistry,
    key: Ed25519PrivateKey,
    *,
    repository: str,
    tag: str,
    created_at: str,
    delete_replaced: bool = False,
) -> tuple[str, str, str]:
    diff_id = "sha256:" + "a" * 64
    config_bytes = json.dumps({"created": created_at, "rootfs": {"diff_ids": [diff_id]}}).encode("utf-8")
    config_digest = client.put_blob(repository, config_bytes)
    layer_bytes = b"fake-oci-layer-bytes"
    layer_digest = client.put_blob(repository, layer_bytes)
    original_manifest = canonical_bytes(
        {
            "schemaVersion": 2,
            "mediaType": OCI_IMAGE,
            "config": {"mediaType": "application/vnd.oci.image.config.v1+json", "digest": config_digest, "size": len(config_bytes)},
            "layers": [{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": layer_digest, "size": len(layer_bytes)}],
        }
    )
    original_digest = client.put_manifest(repository, tag, original_manifest)
    component = sign_rafs_component(
        source_image=config_digest,
        source_layers=(diff_id,),
        bootstrap={"digest": content_digest(b"bootstrap"), "size": 9},
        chunk_map={"digest": content_digest(b"chunkmap"), "size": 8},
        device_size=4096,
        layout="image",
        signing_key=key,
    )
    comp_digest = env_registry.publish_rafs(component, tag=f"comp-{tag}")
    root_digest = publish_environment(
        env_registry,
        source_image=config_digest,
        environment=EnvironmentManifest(comp_digest),
        image_config={},
        signing_key=key,
        tag=f"root-{tag}",
        source_diff_ids=(diff_id,),
    )
    annotated_digest = attach_environment_to_image(
        env_registry,
        image_repository=repository,
        image_reference=tag,
        environment_digest=root_digest,
        delete_replaced=delete_replaced,
    )
    return original_digest, annotated_digest, root_digest


class PreAnnotationAndAutoReleaseTests(unittest.TestCase):
    def _keys(self, root: Path) -> tuple[Ed25519PrivateKey, Path, dict[str, bytes]]:
        key = Ed25519PrivateKey.generate()
        pub = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        identity = content_digest(pub)
        trust_file = root / "producers.json"
        import base64

        trust_file.write_text(json.dumps({identity: base64.b64encode(pub).decode("ascii")}), encoding="utf-8")
        trust_file.chmod(0o600)
        return key, trust_file, {identity: pub}

    def test_attach_environment_delete_replaced_removes_pre_annotation_manifest(self) -> None:
        with TemporaryDirectory() as raw:
            key, _, trusted = self._keys(Path(raw))
            client = _FakeRegistryClient()
            env_registry = EnvironmentArtifactRegistry(client, "environments", trusted)

            old_kept, new_kept, _ = _setup_rafs_image(
                client, env_registry, key,
                repository="ucloud-managed/kept", tag="latest",
                created_at="2026-01-01T00:00:00Z", delete_replaced=False,
            )
            self.assertIn(("ucloud-managed/kept", old_kept), client.manifests)
            self.assertIn(("ucloud-managed/kept", new_kept), client.manifests)

            old_del, new_del, _ = _setup_rafs_image(
                client, env_registry, key,
                repository="ucloud-managed/cleaned", tag="latest",
                created_at="2026-01-01T00:00:00Z", delete_replaced=True,
            )
            self.assertNotIn(("ucloud-managed/cleaned", old_del), client.manifests)
            self.assertIn(("ucloud-managed/cleaned", new_del), client.manifests)
            self.assertEqual(client.manifest_digest("ucloud-managed/cleaned", "latest"), new_del)

    def test_attach_converted_environment_delete_replaced_only_deletes_when_overwriting_same_tag(self) -> None:
        client = _FakeRegistryClient()
        cfg_bytes = json.dumps({"rootfs": {"diff_ids": ["sha256:" + "b" * 64]}}).encode("utf-8")
        cfg_digest = client.put_blob("ucloud-managed/img", cfg_bytes)
        orig = canonical_bytes(
            {
                "schemaVersion": 2,
                "mediaType": OCI_IMAGE,
                "config": {"digest": cfg_digest, "size": len(cfg_bytes)},
                "layers": [],
            }
        )
        orig_digest = client.put_manifest("ucloud-managed/img", "latest", orig)
        fake_root = "sha256:" + "c" * 64

        # Attaching to a different tag preserves the source manifest.
        copy_digest = attach_converted_environment(
            client,
            "ucloud-managed/img",
            "latest",
            attach_tag="alt",
            root_digest=fake_root,
            source_image=cfg_digest,
            delete_replaced=True,
        )
        self.assertIn(("ucloud-managed/img", orig_digest), client.manifests)
        self.assertIn(("ucloud-managed/img", copy_digest), client.manifests)

        # Overwriting the same tag with delete_replaced=True deletes the pre-annotation manifest.
        same_digest = attach_converted_environment(
            client,
            "ucloud-managed/img",
            "latest",
            attach_tag="latest",
            root_digest=fake_root,
            source_image=cfg_digest,
            delete_replaced=True,
        )
        self.assertNotIn(("ucloud-managed/img", orig_digest), client.manifests)
        self.assertEqual(client.manifest_digest("ucloud-managed/img", "latest"), same_digest)

    def test_registry_prune_auto_releases_old_rafs_images_and_keeps_recent(self) -> None:
        with TemporaryDirectory() as raw:
            root = Path(raw)
            key, trust_file, trusted = self._keys(root)
            client = _FakeRegistryClient()
            env_registry = EnvironmentArtifactRegistry(client, "environments", trusted)

            old_time = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
            recent_time = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            _, old_digest, old_root = _setup_rafs_image(
                client, env_registry, key,
                repository="ucloud-managed/import-old", tag="latest",
                created_at=old_time, delete_replaced=True,
            )
            _, recent_digest, _ = _setup_rafs_image(
                client, env_registry, key,
                repository="ucloud-managed/import-new", tag="latest",
                created_at=recent_time, delete_replaced=True,
            )

            cfg_dict = DeploymentConfig.default("proj").to_dict()
            cfg_dict["data_root"] = str(root / "state")
            cfg_dict["registry_store"]["mount_point"] = str(root)
            cfg_dict["registry_store"]["data_root"] = str(root / "registry")
            cfg_dict["registry_reference_grace_seconds"] = 3600
            cfg_dict["immutable_environments"] = {
                "repository": "environments",
                "trusted_keys_file": str(trust_file),
                "signing_key_file": str(root / "producer.pem"),
                "allow_paths": ["*"],
                "worker_enabled": True,
                "builder_enabled": True,
                "builder_format": "rafs",
                "dispatch_roots": True,
                "chunk_store": {
                    "endpoint": "https://s3.example.test",
                    "bucket": "chunks",
                    "region": "hel1",
                    "prefix": "chunks",
                    "access_key_id_env": "TEST_S3_KEY",
                    "secret_access_key_env": "TEST_S3_SECRET",
                    "force_path_style": False,
                    "index_url": "http://127.0.0.1:5090",
                    "index_listen": "127.0.0.1:5090",
                    "index_database": str(root / "index.sqlite"),
                    "read_token_file": str(root / "read.token"),
                    "write_token_file": str(root / "write.token"),
                    "url_ttl_seconds": 3600,
                    "mount_granularity": "image",
                    "nydus_image": "/usr/local/bin/nydus-image",
                    "nydus_image_sha256": "a" * 64,
                    "concurrent_misses": 16,
                },
            }
            config = DeploymentConfig.from_dict(cfg_dict)
            Path(config.data_root).mkdir(parents=True, exist_ok=True)
            config.registry_data_dir().mkdir(parents=True, exist_ok=True)
            routing_file = postgres_routing_file(self, config.routing_file())
            RegistryUsageStore(routing_file).snapshot()
            # Also add a snapshot repo so run_reference_retention exercises routing reads.
            client.tags_map.setdefault("ucloud-sandbox-snapshots", {})
            plan = run_registry_prune(
                config,
                execute=True,
                client_factory=lambda _url: client,
                disk_usage_fn=lambda _cfg: None,
            )
            # Process-cached PostgresRoutingStore must still be open after prune.
            self.assertEqual(open_routing_store(routing_file).sandbox_routes_readonly(), [])
            rafs = plan["rafs_oci_release"]
            self.assertEqual(rafs["released_manifests"], 1)
            self.assertEqual(rafs["skipped_recent"], 1)
            self.assertGreaterEqual(plan["deleted_manifest_count"], 1)
            # Old RAFS image OCI manifest is deleted, but its image_roots + tag remain intact.
            self.assertNotIn(("ucloud-managed/import-old", old_digest), client.manifests)
            roots = ImageRootsStore(routing_file)
            self.assertEqual(roots.dispatch_root("ucloud-managed/import-old", old_digest), old_root)
            self.assertEqual(roots.released_digest("ucloud-managed/import-old", "latest"), old_digest)
            # Recent image stays untouched during the grace period.
            self.assertIn(("ucloud-managed/import-new", recent_digest), client.manifests)

            compact = summarize_registry_prune_plan(plan)
            self.assertNotIn("tags", compact)
            self.assertNotIn("keep", compact)
            self.assertIn("tag_count", compact)
            self.assertIn("rafs_oci_release", compact)


class IdleSafeRegistryGcTests(unittest.TestCase):
    @staticmethod
    def _config(root: Path) -> DeploymentConfig:
        raw = DeploymentConfig.default("project").to_dict()
        raw["data_root"] = str(root / "state")
        raw["registry_store"]["mount_point"] = str(root)
        raw["registry_store"]["data_root"] = str(root / "registry")
        cfg = DeploymentConfig.from_dict(raw)
        Path(cfg.data_root).mkdir(parents=True, exist_ok=True)
        cfg.gateway_token_file().write_text("test-token\n", encoding="utf-8")
        return cfg

    def test_cluster_idle_check_allows_parked_and_rejects_active_or_unreachable(self) -> None:
        with TemporaryDirectory() as raw:
            cfg = self._config(Path(raw))
            idle, _ = cluster_is_idle_for_registry_gc(
                cfg,
                fetch_json=lambda path, _h: {
                    "/v1/sandboxes?view=status": {"sandboxes": [{"id": "s1", "state": "parked"}]},
                    "/v1/demand": {"pending_count": 0, "pending_image_builds": 0},
                    "/v1/nodes": {"nodes": [{"active_sandboxes": 0, "active_image_builds": 0}]},
                }[path],
            )
            self.assertTrue(idle)

            busy_sb, reason_sb = cluster_is_idle_for_registry_gc(
                cfg,
                fetch_json=lambda path, _h: {
                    "/v1/sandboxes?view=status": {"sandboxes": [{"id": "s1", "state": "running"}]},
                    "/v1/demand": {"pending_count": 0, "pending_image_builds": 0},
                    "/v1/nodes": {"nodes": []},
                }[path],
            )
            self.assertFalse(busy_sb)
            self.assertIn("active sandboxes", reason_sb)

            busy_build, reason_build = cluster_is_idle_for_registry_gc(
                cfg,
                fetch_json=lambda path, _h: {
                    "/v1/sandboxes?view=status": {"sandboxes": []},
                    "/v1/demand": {"pending_count": 0, "pending_image_builds": 1},
                    "/v1/nodes": {"nodes": []},
                }[path],
            )
            self.assertFalse(busy_build)
            self.assertIn("pending demand", reason_build)

            def fail_http(_path: str, _h: dict[str, str]):
                raise OSError("connection refused")

            unreachable, reason_err = cluster_is_idle_for_registry_gc(cfg, fetch_json=fail_http)
            self.assertFalse(unreachable)
            self.assertIn("unavailable", reason_err)

    def test_when_idle_gc_skips_when_clean_defers_when_busy_and_sweeps_when_idle_with_pending(self) -> None:
        with TemporaryDirectory() as raw:
            cfg = self._config(Path(raw))
            healthy_disk = RegistryDiskUsage(
                path=str(cfg.registry_data_dir()),
                total_bytes=100,
                used_bytes=30,
                available_bytes=70,
                cleanup_percent=70.0,
                target_percent=60.0,
                refuse_percent=90.0,
            )
            sweeps: list[str] = []
            with patch("sandboxes.systemd.DeploymentConfig.from_file", return_value=cfg), \
                 patch("sandboxes.systemd.require_registry_mount"), \
                 patch("sandboxes.systemd.registry_disk_usage", return_value=healthy_disk), \
                 patch("sandboxes.systemd.cluster_is_idle_for_registry_gc", return_value=(True, "idle")), \
                 patch("sandboxes.systemd.run_registry_sweep", side_effect=lambda **_kw: sweeps.append("swept") or None), \
                 patch("builtins.print"):
                # Nothing deleted since last GC -> skips without running sweep.
                self.assertEqual(systemd_main(["registry-gc", "--config", "/cfg", "--when-idle"]), 0)
                self.assertEqual(sweeps, [])

                # Mark pending deleted manifests, but cluster is busy -> defers.
                record_registry_prune(cfg.registry_maintenance_state_file(), deleted=5)
                with patch("sandboxes.systemd.cluster_is_idle_for_registry_gc", return_value=(False, "busy")):
                    self.assertEqual(systemd_main(["registry-gc", "--config", "/cfg", "--when-idle"]), 0)
                    self.assertEqual(sweeps, [])

                # Idle + pending deleted manifests -> runs sweep.
                self.assertEqual(systemd_main(["registry-gc", "--config", "/cfg", "--when-idle"]), 0)
                self.assertEqual(sweeps, ["swept"])


class BlobKeepAliveAndNbdTimeoutTests(unittest.TestCase):
    def test_blob_range_reuses_http11_keepalive_connection(self) -> None:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading
        from sandboxes.managed_registry import RegistryClient

        payload = bytes(range(256)) * 64  # 16 KiB
        digest = content_digest(payload)
        accepted_connections: list[int] = []

        class KeepAliveHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def do_GET(self):
                rng = self.headers.get("Range", "")
                if rng.startswith("bytes="):
                    start_s, end_s = rng[len("bytes="):].split("-", 1)
                    start, end = int(start_s), int(end_s)
                    chunk = payload[start : end + 1]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
                    self.send_header("Content-Length", str(len(chunk)))
                    self.end_headers()
                    self.wfile.write(chunk)
                else:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)

        class CountingServer(ThreadingHTTPServer):
            def get_request(self):
                req, addr = super().get_request()
                accepted_connections.append(1)
                return req, addr

        server = CountingServer(("127.0.0.1", 0), KeepAliveHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            client = RegistryClient(f"http://127.0.0.1:{port}", timeout_seconds=10.0)
            for _ in range(16):
                whole = client.blob_bytes("environments", digest, max_bytes=len(payload), timeout_seconds=5.0)
                self.assertEqual(whole, payload)
            # All 16 sequential requests reuse the same pooled HTTP/1.1 connection.
            self.assertEqual(len(accepted_connections), 1)
        finally:
            server.shutdown()
            server.server_close()


class OrphanRevisionAndBuildCachePruneTests(unittest.TestCase):
    def _write_distribution_link(self, root: Path, repo: str, *, revision: str, tag: str = "", mtime: float) -> None:
        import os

        repo_dir = root / "docker" / "registry" / "v2" / "repositories" / Path(*repo.split("/"))
        rev_link = repo_dir / "_manifests" / "revisions" / "sha256" / revision.removeprefix("sha256:") / "link"
        rev_link.parent.mkdir(parents=True, exist_ok=True)
        rev_link.write_text(revision, encoding="ascii")
        os.utime(rev_link, (mtime, mtime))
        if tag:
            tag_link = repo_dir / "_manifests" / "tags" / tag / "current" / "link"
            tag_link.parent.mkdir(parents=True, exist_ok=True)
            tag_link.write_text(revision, encoding="ascii")
            os.utime(tag_link, (mtime, mtime))

    def test_build_cache_keep_limit_and_untagged_orphan_revisions(self) -> None:
        from sandboxes.gateway.image_resolution import GatewayImageStore
        from sandboxes.image_models import ImageRecord

        with TemporaryDirectory() as raw:
            root = Path(raw)
            client = _FakeRegistryClient()
            now = datetime.now(timezone.utc)
            old_ts = (now - timedelta(hours=3)).timestamp()
            recent_ts = (now - timedelta(minutes=5)).timestamp()

            # 5 build-cache tags (all > grace, < 30 days): newest 3 kept, oldest 2 pruned.
            cache_digests: list[str] = []
            for idx in range(5):
                created = (now - timedelta(hours=2 + idx)).isoformat()
                cfg = json.dumps({"created": created}).encode("utf-8")
                cfg_d = client.put_blob("ucloud-build-cache", cfg)
                manifest = canonical_bytes(
                    {
                        "schemaVersion": 2,
                        "mediaType": OCI_IMAGE,
                        "config": {"digest": cfg_d, "size": len(cfg)},
                        "layers": [],
                    }
                )
                d = client.put_manifest("ucloud-build-cache", f"bc2-{idx}", manifest)
                cache_digests.append(d)
                self._write_distribution_link(
                    root / "registry",
                    "ucloud-build-cache",
                    revision=d,
                    tag=f"bc2-{idx}",
                    mtime=(now - timedelta(hours=2 + idx)).timestamp(),
                )

            # Untagged old revision in ucloud-managed/orphan -> should be deleted.
            orphan_manifest = canonical_bytes({"schemaVersion": 2, "mediaType": OCI_IMAGE, "config": {"digest": "sha256:" + "1" * 64, "size": 2}, "layers": []})
            orphan_digest = client.put_manifest("ucloud-managed/orphan", "sha256:" + "0" * 64, orphan_manifest)
            self._write_distribution_link(root / "registry", "ucloud-managed/orphan", revision=orphan_digest, mtime=old_ts)

            # Untagged recent revision -> kept by grace.
            recent_manifest = canonical_bytes({"schemaVersion": 2, "mediaType": OCI_IMAGE, "config": {"digest": "sha256:" + "2" * 64, "size": 2}, "layers": []})
            recent_digest = client.put_manifest("ucloud-managed/recent", "sha256:" + "0" * 64, recent_manifest)
            self._write_distribution_link(root / "registry", "ucloud-managed/recent", revision=recent_digest, mtime=recent_ts)

            # Untagged old revision still referenced by unreleased gateway_images -> kept.
            pinned_manifest = canonical_bytes({"schemaVersion": 2, "mediaType": OCI_IMAGE, "config": {"digest": "sha256:" + "3" * 64, "size": 2}, "layers": []})
            pinned_digest = client.put_manifest("ucloud-managed/pinned", "sha256:" + "0" * 64, pinned_manifest)
            self._write_distribution_link(root / "registry", "ucloud-managed/pinned", revision=pinned_digest, mtime=old_ts)

            # Untagged old orphan revision in environments -> should be deleted.
            env_orphan_manifest = canonical_bytes({"schemaVersion": 2, "mediaType": OCI_IMAGE, "config": {"digest": "sha256:" + "4" * 64, "size": 2}, "layers": []})
            env_orphan_digest = client.put_manifest("environments", "sha256:" + "0" * 64, env_orphan_manifest)
            client.tags_map.setdefault("environments", {})
            self._write_distribution_link(root / "registry", "environments", revision=env_orphan_digest, mtime=old_ts)

            cfg_dict = DeploymentConfig.default("proj").to_dict()
            cfg_dict["data_root"] = str(root / "state")
            cfg_dict["registry_store"]["mount_point"] = str(root)
            cfg_dict["registry_store"]["data_root"] = str(root / "registry")
            cfg_dict["registry_reference_grace_seconds"] = 3600
            cfg_dict["registry_keep_per_repository"] = 8
            cfg_dict["immutable_environments"] = {
                "repository": "environments",
                "trusted_keys_file": str(root / "producers.json"),
                "signing_key_file": str(root / "producer.pem"),
                "allow_paths": ["*"],
                "worker_enabled": True,
                "builder_enabled": False,
            }
            config = DeploymentConfig.from_dict(cfg_dict)
            Path(config.data_root).mkdir(parents=True, exist_ok=True)
            routing_file = postgres_routing_file(self, config.routing_file())
            RegistryUsageStore(routing_file).snapshot()
            GatewayImageStore(routing_file).upsert(
                ImageRecord(
                    id="img-pinned",
                    tag="ucloud-sandbox-registry:5000/ucloud-managed/pinned:v1",
                    source="import:test",
                    state="available",
                    created_at=now,
                    updated_at=now,
                    pushed=True,
                    manifest_digest=pinned_digest,
                )
            )

            plan = run_registry_prune(
                config,
                execute=True,
                client_factory=lambda _url: client,
                disk_usage_fn=lambda _cfg: None,
            )

            # Build cache kept newest 3, deleted oldest 2.
            self.assertEqual(plan["build_cache_prune"]["deleted_manifests"], 2)
            for kept_d in cache_digests[:3]:
                self.assertIn(("ucloud-build-cache", kept_d), client.manifests)
            for pruned_d in cache_digests[3:]:
                self.assertNotIn(("ucloud-build-cache", pruned_d), client.manifests)

            # Untagged orphan in ucloud-managed/orphan deleted; recent & pinned preserved.
            self.assertEqual(plan["orphan_revisions"]["deleted_revisions"], 1)
            self.assertEqual(plan["orphan_revisions"]["skipped_recent"], 1)
            self.assertEqual(plan["orphan_revisions"]["skipped_referenced"], 1)
            self.assertNotIn(("ucloud-managed/orphan", orphan_digest), client.manifests)
            self.assertIn(("ucloud-managed/recent", recent_digest), client.manifests)
            self.assertIn(("ucloud-managed/pinned", pinned_digest), client.manifests)

            # Untagged orphan in environments deleted.
            env_decision = next(
                item for item in plan["reference_retention"]["decisions"]
                if item["repository"] == "environments"
            )
            self.assertEqual(env_decision["orphan_revisions"], 1)
            self.assertEqual(env_decision["deleted_orphan_revisions"], 1)
            self.assertNotIn(("environments", env_orphan_digest), client.manifests)
            self.assertEqual(plan["deleted_manifest_count"], 4)

    def test_backup_gateway_state_skips_sandbox_builds_and_strips_locators(self) -> None:
        import importlib.util
        import sqlite3
        import subprocess

        spec = importlib.util.spec_from_file_location(
            "backup_gateway_state",
            Path(__file__).resolve().parents[1] / "scripts" / "ops" / "backup_gateway_state.py",
        )
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        with TemporaryDirectory() as raw:
            root = Path(raw)
            state_dir = root / "state"
            (state_dir / "sandbox-builds" / "work").mkdir(parents=True)
            (state_dir / "sandbox-builds" / "work" / "filtered.tar").write_bytes(b"stale-scratch")
            (state_dir / "keep.txt").write_text("durable", encoding="utf-8")
            out_dir = root / "backup"
            out_dir.mkdir()
            copied = mod.copy_state(state_dir, out_dir)
            self.assertIn("keep.txt", copied)
            self.assertFalse((out_dir / "sandbox-builds").exists())

            # Verify REMOTE_INDEX_COPY strips derived locators table while preserving chunks/roots.
            src_db = root / "index.sqlite"
            con = sqlite3.connect(src_db)
            con.execute("CREATE TABLE roots (component BLOB PRIMARY KEY)")
            con.execute("CREATE TABLE locators (component BLOB, epoch INTEGER, payload BLOB, PRIMARY KEY (component, epoch)) WITHOUT ROWID")
            con.execute("INSERT INTO roots VALUES (X'aa')")
            con.execute("INSERT INTO locators VALUES (X'aa', 1, ?)", (b"x" * 65536,))
            con.commit()
            con.close()

            script = mod.REMOTE_INDEX_COPY.replace("INDEX", repr(str(src_db)))
            completed = subprocess.run(["sh", "-s"], input=script.encode("utf-8"), capture_output=True, check=True)
            import gzip

            restored_path = root / "restored.sqlite"
            restored_path.write_bytes(gzip.decompress(completed.stdout))
            rcon = sqlite3.connect(restored_path)
            try:
                self.assertEqual(rcon.execute("SELECT count(*) FROM roots").fetchone()[0], 1)
                self.assertEqual(rcon.execute("SELECT count(*) FROM locators").fetchone()[0], 0)
            finally:
                rcon.close()

    def test_pressure_idle_check_breaks_refusing_deadlock(self) -> None:
        with TemporaryDirectory() as raw:
            root = Path(raw)
            cfg_dict = DeploymentConfig.default("proj").to_dict()
            cfg_dict["data_root"] = str(root / "state")
            cfg = DeploymentConfig.from_dict(cfg_dict)
            cfg.gateway_token_file().parent.mkdir(parents=True, exist_ok=True)
            cfg.gateway_token_file().write_text("test-token\n", encoding="utf-8")

            def fetch(path: str, _headers: dict[str, str]):
                if path.startswith("/v1/sandboxes"):
                    return {"sandboxes": [{"id": "sb-1", "state": "running"}]}
                if path == "/v1/demand":
                    return {"pending_count": 55, "pending_image_builds": 3}
                if path == "/v1/nodes":
                    return {"nodes": [{"active_sandboxes": 9, "active_image_builds": 0}]}
                raise AssertionError(path)

            # Normal scheduled GC defers when sandboxes or pending creates exist.
            self.assertFalse(cluster_is_idle_for_registry_gc(cfg, fetch_json=fetch)[0])
            # Pressure cleanup below refuse threshold defers on pending builds.
            self.assertFalse(
                cluster_is_idle_for_registry_gc(
                    cfg, fetch_json=fetch, for_pressure=True, refusing_writes=False
                )[0]
            )
            # Pressure cleanup at refusing threshold proceeds once active_image_builds == 0,
            # breaking the pending-creates/pending-builds deadlock.
            self.assertEqual(
                cluster_is_idle_for_registry_gc(
                    cfg, fetch_json=fetch, for_pressure=True, refusing_writes=True
                ),
                (True, "idle"),
            )

            # Still defers while a builder is actively uploading a build.
            def fetch_active_builder(path: str, _headers: dict[str, str]):
                if path == "/v1/demand":
                    return {"pending_count": 0, "pending_image_builds": 0}
                if path == "/v1/nodes":
                    return {"nodes": [{"active_sandboxes": 0, "active_image_builds": 1}]}
                raise AssertionError(path)

            self.assertFalse(
                cluster_is_idle_for_registry_gc(
                    cfg, fetch_json=fetch_active_builder, for_pressure=True, refusing_writes=True
                )[0]
            )

    def test_rafs_oci_release_removes_duplicate_unannotated_tag_for_released_image(self) -> None:
        import base64

        with TemporaryDirectory() as raw:
            root = Path(raw)
            key = Ed25519PrivateKey.generate()
            pub = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
            identity = content_digest(pub)
            trust_file = root / "producers.json"
            trust_file.write_text(json.dumps({identity: base64.b64encode(pub).decode("ascii")}), encoding="utf-8")
            trust_file.chmod(0o600)

            client = _FakeRegistryClient()
            env_registry = EnvironmentArtifactRegistry(client, "environments", {identity: pub})
            old_time = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
            repo = "ucloud-managed/import-dup"
            orig_digest, annotated_digest, root_digest = _setup_rafs_image(
                client, env_registry, key,
                repository=repo, tag="latest", created_at=old_time, delete_replaced=False,
            )
            cfg_digest = json.loads(client.manifests[(repo, orig_digest)])["config"]["digest"]
            # Simulate first build already OCI-released, then a duplicate unannotated build overwrote :latest.
            client.delete_manifest(repo, annotated_digest)
            client.tags_map[repo]["latest"] = orig_digest

            cfg_dict = DeploymentConfig.default("proj").to_dict()
            cfg_dict["data_root"] = str(root / "state")
            cfg_dict["registry_store"]["mount_point"] = str(root)
            cfg_dict["registry_store"]["data_root"] = str(root / "registry")
            cfg_dict["registry_reference_grace_seconds"] = 3600
            cfg_dict["immutable_environments"] = {
                "repository": "environments",
                "trusted_keys_file": str(trust_file),
                "signing_key_file": str(root / "producer.pem"),
                "allow_paths": ["*"],
                "worker_enabled": True,
                "builder_enabled": True,
                "builder_format": "rafs",
                "dispatch_roots": True,
                "chunk_store": {
                    "endpoint": "https://s3.example.test",
                    "bucket": "chunks",
                    "region": "hel1",
                    "prefix": "chunks",
                    "access_key_id_env": "TEST_S3_KEY",
                    "secret_access_key_env": "TEST_S3_SECRET",
                    "force_path_style": False,
                    "index_url": "http://127.0.0.1:5090",
                    "index_listen": "127.0.0.1:5090",
                    "index_database": str(root / "index.sqlite"),
                    "read_token_file": str(root / "read.token"),
                    "write_token_file": str(root / "write.token"),
                    "url_ttl_seconds": 3600,
                    "mount_granularity": "image",
                    "nydus_image": "/usr/local/bin/nydus-image",
                    "nydus_image_sha256": "a" * 64,
                    "concurrent_misses": 16,
                },
            }
            config = DeploymentConfig.from_dict(cfg_dict)
            Path(config.data_root).mkdir(parents=True, exist_ok=True)
            config.registry_data_dir().mkdir(parents=True, exist_ok=True)
            routing_file = postgres_routing_file(self, config.routing_file())
            RegistryUsageStore(routing_file).snapshot()
            roots = ImageRootsStore(routing_file)
            roots.record_converted(
                repo, annotated_digest,
                config_digest=cfg_digest, old_root=root_digest, new_root=root_digest,
                wave="auto", build_input=False, detail="first build",
            )
            roots.transition(repo, annotated_digest, "switched")
            roots.transition(repo, annotated_digest, "released")
            roots.mark_oci_released(repo, annotated_digest, layer_bytes=1024)

            plan = run_registry_prune(
                config,
                execute=True,
                client_factory=lambda _url: client,
                disk_usage_fn=lambda _cfg: None,
            )
            rafs = plan["rafs_oci_release"]
            self.assertEqual(rafs["released_duplicate_unannotated"], 1)
            self.assertNotIn((repo, orig_digest), client.manifests)
            self.assertEqual(roots.released_digest(repo, "latest"), annotated_digest)
