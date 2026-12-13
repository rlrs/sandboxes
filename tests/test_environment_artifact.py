from dataclasses import replace
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from sandboxes.environment_artifact import (
    EnvironmentArtifactRegistry, content_digest, sign_rafs_component,
)
from sandboxes.managed_registry import RegistryClient, RegistryRequestError

TEST_TIER = "contract"


class MemoryRegistry:
    def __init__(self):
        self.blobs, self.manifests, self.uploads = {}, {}, {}
        self.tags = {}
        self.reads = []
        self.gate = None
        self.entered = Event()

    def blob_exists(self, repository, digest):
        return digest in self.blobs

    def start_blob_upload(self, repository):
        token = str(len(self.uploads))
        self.uploads[token] = b""
        return token

    def upload_blob_chunk(self, location, chunk):
        self.uploads[location] += chunk
        return location

    def finish_blob_upload(self, location, digest):
        self.blobs[digest] = self.uploads.pop(location)

    def abort_blob_upload(self, location):
        self.uploads.pop(location, None)

    def put_manifest(self, repository, tag, payload, *, media_type):
        self.manifests[content_digest(payload)] = payload
        self.tags[tag] = content_digest(payload)

    def manifest_document(self, repository, digest, *, timeout_seconds=None):
        digest = self.tags.get(digest, digest) if digest not in self.manifests else digest
        if digest not in self.manifests:
            raise RegistryRequestError(404, "GET", digest, "MANIFEST_UNKNOWN")
        return json.loads(self.manifests[digest]), {}

    def blob_bytes(self, repository, digest, *, max_bytes, timeout_seconds=None):
        self.reads.append(digest)
        self.entered.set()
        if self.gate is not None:
            self.gate.wait(3)
        return self.blobs[digest][:max_bytes + 1]

    def upload_blob_file(self, repository, path, digest, size):
        data = Path(path).read_bytes()
        assert len(data) == size
        if content_digest(data) != digest:
            raise RegistryRequestError(400, "PUT", "/v2/blobs/uploads", "DIGEST_INVALID")
        self.blobs[digest] = data
        return digest

    def blob_range(self, repository, digest, offset, length, *, timeout_seconds=None):
        data = self.blobs[digest][offset:offset + length]
        self.reads.append(content_digest(data))
        self.entered.set()
        if self.gate is not None:
            self.gate.wait(3)
        return data


class EnvironmentArtifactTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name).resolve()
        self.key = Ed25519PrivateKey.generate()
        public = self.key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        self.client = MemoryRegistry()
        self.registry = EnvironmentArtifactRegistry(self.client, "environments", {content_digest(public): public})
        self.component = sign_rafs_component(
            source_image="sha256:" + "1" * 64,
            source_layers=("sha256:" + "a" * 64,),
            bootstrap={"digest": "sha256:" + "b" * 64, "size": 8192},
            chunk_map={"digest": "sha256:" + "c" * 64, "size": 4096},
            device_size=4096 * 32,
            layout="image",
            signing_key=self.key,
        )
        self.digest = self.registry.publish_rafs(self.component, tag="fixture")

    def test_signed_root_roundtrip_and_untrusted_or_changed_index_rejected(self):
        self.assertEqual(self.registry.load(self.digest), self.component)
        with self.assertRaisesRegex(ValueError, "not trusted"):
            EnvironmentArtifactRegistry(self.client, "environments", {}).load(self.digest)
        changed = replace(self.component, source_image="sha256:" + "2" * 64)
        with self.assertRaisesRegex(ValueError, "signature"):
            changed.authenticate(self.registry.trusted_keys)


class EnvironmentDocumentLoadTests(unittest.TestCase):
    setUp = EnvironmentArtifactTests.setUp

    def test_supplied_document_skips_only_manifest_read_and_load_remains_compatible(self):
        document, _ = self.client.manifest_document("environments", self.digest)
        reader = EnvironmentArtifactRegistry(self.client, "environments", self.registry.trusted_keys)
        self.client.reads.clear()
        with patch.object(self.client, "manifest_document", wraps=self.client.manifest_document) as manifests:
            self.assertEqual(reader.load_document(self.digest, document), self.component)
            manifests.assert_not_called()
            self.assertEqual(self.client.reads, [document["config"]["digest"]])
            self.assertEqual(reader.load(self.digest), self.component)
            manifests.assert_called_once_with("environments", self.digest)

    def test_supplied_document_rejects_invalid_metadata_and_wrong_manifest_binding(self):
        from sandboxes.environment_artifact import canonical_bytes
        document, _ = self.client.manifest_document("environments", self.digest)
        reader = EnvironmentArtifactRegistry(self.client, "environments", self.registry.trusted_keys)
        for malformed in (None, [], "manifest"):
            with self.subTest(malformed=malformed), self.assertRaisesRegex(ValueError, "OCI metadata"):
                reader.load_document(self.digest, malformed)
        changed = document | {"annotations": {"unexpected": "manifest"}}
        with self.assertRaisesRegex(ValueError, "manifest content identity"):
            reader.load_document(self.digest, changed)
        for changes in ({"schemaVersion": 1}, {"config": {}}, {"config": []}):
            changed = document | changes
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "OCI metadata"):
                reader.load_document(content_digest(canonical_bytes(changed)), changed)

    def test_supplied_document_authenticates_config_and_dependency_closure(self):
        from sandboxes.environment_artifact import canonical_bytes
        document, _ = self.client.manifest_document("environments", self.digest)
        reader = EnvironmentArtifactRegistry(self.client, "environments", self.registry.trusted_keys)
        changed = document | {"layers": [{"mediaType": "application/octet-stream",
                                          "digest": "sha256:" + "9" * 64, "size": 1}]}
        with self.assertRaisesRegex(ValueError, "dependency closure"):
            reader.load_document(content_digest(canonical_bytes(changed)), changed)
        untrusted = EnvironmentArtifactRegistry(self.client, "environments", {})
        with self.assertRaisesRegex(ValueError, "not trusted"):
            untrusted.load_document(self.digest, document)
        config_digest = document["config"]["digest"]
        original = self.client.blobs[config_digest]
        self.client.blobs[config_digest] = b"x" * len(original)
        with self.assertRaisesRegex(ValueError, "index content identity"):
            reader.load_document(self.digest, document)
        changed_config = json.loads(original) | {"source_image": "sha256:" + "2" * 64}
        raw = canonical_bytes(changed_config)
        self.client.blobs[content_digest(raw)] = raw
        changed = document | {"config": document["config"] | {"digest": content_digest(raw), "size": len(raw)}}
        with self.assertRaisesRegex(ValueError, "signature"):
            reader.load_document(content_digest(canonical_bytes(changed)), changed)


class UploadBlobRetryTests(unittest.TestCase):
    def client(self, failures):
        from unittest.mock import Mock
        client = Mock()
        client.blob_exists.return_value = False
        client.start_blob_upload.return_value = "/v2/environments/blobs/uploads/x"
        client.upload_blob_chunk.return_value = "/v2/environments/blobs/uploads/x"
        client.finish_blob_upload.side_effect = [
            RegistryRequestError(code, "PUT", "/x", "err") if code else "sha256:ok"
            for code in failures
        ]
        client.abort_blob_upload.side_effect = RegistryRequestError(500, "DELETE", "/x", "append to zero-size path")
        return client

    def test_transient_commit_failure_is_retried_and_abort_errors_do_not_mask(self):
        from sandboxes import environment_artifact
        payload = b"chunk"
        client = self.client([503, None])
        with patch.object(environment_artifact.time, "sleep"), \
                self.assertLogs("sandboxes.environment_artifact", level="WARNING"):
            environment_artifact._upload_blob(client, "environments", payload,
                                              environment_artifact.content_digest(payload))
        self.assertEqual(client.finish_blob_upload.call_count, 2)

    def test_permanent_failure_surfaces_its_own_error(self):
        from sandboxes import environment_artifact
        payload = b"chunk"
        client = self.client([400])
        with self.assertRaises(RegistryRequestError) as caught, \
                self.assertLogs("sandboxes.environment_artifact", level="WARNING"):
            environment_artifact._upload_blob(client, "environments", payload,
                                              environment_artifact.content_digest(payload))
        self.assertEqual(caught.exception.status_code, 400)
        self.assertEqual(client.finish_blob_upload.call_count, 1)


class RegistryRangeTests(unittest.TestCase):
    def test_blob_range_requires_partial_content(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from threading import Thread
        payload = bytes(range(256)) * 16
        honour = [True]

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(inner):
                start, end = map(int, inner.headers["Range"].removeprefix("bytes=").split("-"))
                if honour[0]:
                    body = payload[start:end + 1]
                    inner.send_response(206)
                    inner.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
                else:
                    body = payload
                    inner.send_response(200)
                inner.send_header("Content-Length", str(len(body)))
                inner.end_headers()
                inner.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        client = RegistryClient(f"http://127.0.0.1:{server.server_address[1]}")
        digest = "sha256:" + "a" * 64
        self.assertEqual(client.blob_range("environments", digest, 100, 50), payload[100:150])
        honour[0] = False
        with self.assertRaisesRegex(ValueError, "requested blob range"):
            client.blob_range("environments", digest, 100, 50)

    def test_upload_blob_file_streams_the_whole_file_in_one_put(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from threading import Thread
        payload = os.urandom(3 * 1024 * 1024 + 17)
        digest = content_digest(payload)
        received = {}

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(inner):
                inner.send_response(202)
                inner.send_header("Location", "/v2/environments/blobs/uploads/u1?_state=s")
                inner.send_header("Content-Length", "0")
                inner.end_headers()

            def do_PUT(inner):
                received["path"] = inner.path
                received["body"] = inner.rfile.read(int(inner.headers["Content-Length"]))
                inner.send_response(201)
                inner.send_header("Docker-Content-Digest", digest)
                inner.send_header("Content-Length", "0")
                inner.end_headers()

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        client = RegistryClient(f"http://127.0.0.1:{server.server_address[1]}")
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "image"
            path.write_bytes(payload)
            self.assertEqual(client.upload_blob_file("environments", path, digest, len(payload)), digest)
        self.assertEqual(received["body"], payload)
        self.assertIn("digest=sha256%3A", received["path"])
