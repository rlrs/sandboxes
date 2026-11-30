"""C3.1 worker export over the local fleet (docs/roadmap.md).

Drives standalone Rust ``ucloud-noded``'s ``commit-export`` route through
``commit_steps.export_step``, with the node-control token. The node stages into
the fleet's local HTTP OCI registry; the fake runsc's ``tar rootfs-upper``
exports the overlay difference.
"""

import fcntl
from http.client import HTTPConnection
import io
import json
import tarfile
import time
import unittest
from urllib.parse import urlparse

from tests.harness import LocalFleet
from sandboxes.commit_policy import CommitExport, CommitExportRequest, CommitPolicy, filter_upper, staging_repository
from sandboxes.commit_steps import export_step

TEST_TIER = "contract"


class CommitExportScenarioTests(unittest.TestCase):
    def setUp(self):
        self.fleet = LocalFleet()
        self.fleet.start()
        self.addCleanup(self.fleet.close)
        self.fleet.create("src", parkable=True)
        self.node = self.fleet.node_for("src")
        self.generation = self.node.registration("src").sandbox_generation

    def call(self, method, path, payload, *, node=None, token=None):
        target = node or self.node
        parsed = urlparse(target.url)
        connection = HTTPConnection(parsed.hostname, parsed.port, timeout=30)
        try:
            connection.request(method, path, body=json.dumps(payload).encode(), headers={
                "Authorization": f"Bearer {token or self.fleet.tokens.node_control}",
                "Content-Type": "application/json",
            })
            response = connection.getresponse()
            return response.status, json.loads(response.read() or b"{}")
        finally:
            connection.close()

    def export(self, operation_id, *, resume=True, generation=None):
        request = CommitExportRequest(operation_id, generation or self.generation, "img-1", resume)
        deadline = time.monotonic() + 15
        while (export := export_step(self.call, "src", request, CommitPolicy())) is None:
            self.assertLess(time.monotonic(), deadline, "export never staged")
            time.sleep(0.02)
        return export

    def status(self):
        return self.node.runsc_state("src")["fake"]["status"]

    def paused(self):
        return self.status() == "paused"

    def layer(self, export):
        blob = self.fleet.registry.blobs[export.blob_digest]
        self.assertEqual((len(blob), export.repository), (export.size, staging_repository("img-1")))
        output = io.BytesIO()
        result = filter_upper(io.BytesIO(blob), output, CommitPolicy())
        output.seek(0)
        with tarfile.open(fileobj=output) as archive:
            return result, {member.name: archive.extractfile(member).read() if member.isreg() else member.type
                            for member in archive}

    def test_export_round_trip_and_replay(self):
        fleet = self.fleet
        self.assertEqual(fleet.write_file("src", "/workspace/kept.txt", b"kept").status, 200)
        self.assertEqual(fleet.write_file("src", "/tmp/memory.txt", b"tmpfs").status, 200)
        self.assertEqual(fleet.exec("src", ["rm", "/opt/greeting"]).exit_code, 0)
        export = self.export("c-1")
        self.assertEqual((export.state, export.was_paused, export.identity), ("staged", False, ()))
        result, members = self.layer(export)
        self.assertEqual(members["workspace/kept.txt"], b"kept")
        self.assertIn("opt/.wh.greeting", members)
        self.assertFalse([name for name in members if name.startswith(("tmp", ".ucloud"))])
        self.assertIn("host_written", result.drops)
        # Thawed and untouched by the export; replay returns the staged result.
        self.assertEqual((self.status(), self.paused()), ("running", False))
        self.assertEqual(self.export("c-1"), export)
        self.assertFalse(any((self.node.state_root / "commit-staging").iterdir()))
        status, body = self.call("POST", "/v1/sandboxes/src/commit-export",
                                 CommitExportRequest("c-1", self.generation, "img-2").to_dict())
        self.assertEqual((status, body["error_code"]), (409, "commit_conflict"))
        status, body = self.call("POST", "/v1/sandboxes/src/commit-export",
                                 CommitExportRequest("c-2", self.generation + 1, "img-1").to_dict())
        self.assertEqual((status, body["error_code"]), (409, "commit_generation_mismatch"))
        status, body = self.call("POST", "/v1/sandboxes/src/commit-export", {"operation_id": "c-3"})
        self.assertEqual((status, body["error_code"]), (400, "invalid_request"))

    def test_paused_state_is_restored_and_exec_thaws(self):
        held = self.export("c-hold", resume=False)
        self.assertEqual((held.was_paused, self.status(), self.paused()), (False, "paused", True))
        # A paused sandbox stays paused, whatever resume says.
        again = self.export("c-again")
        self.assertEqual((again.was_paused, self.status(), self.paused()), (True, "paused", True))
        self.assertEqual(again.blob_digest, held.blob_digest)
        self.assertEqual(self.fleet.exec("src", ["cat", "/opt/greeting"]).stdout, "hello from the image\n")
        self.assertEqual((self.status(), self.paused()), ("running", False))

    def test_agent_restart_mid_export_restores_the_recorded_state(self):
        self.assertEqual(self.fleet.write_file("src", "/workspace/a.txt", b"a").status, 200)
        # The crash point: the intent says "running", the marker holds the sandbox paused.
        self.export("c-pause", resume=False)
        request = CommitExportRequest("c-crash", self.generation, "img-1")
        intent = CommitExport("src", request, "exporting", False, (), staging_repository("img-1"))
        (self.node.state_root / "commit-exports" / "c-crash.json").write_text(json.dumps(intent.to_dict()))
        (self.node.state_root / "commit-staging" / "c-crash.tar").write_bytes(b"partial")
        (self.node.state_root / "commit-staging" / "tmp-killed-tar").mkdir()  # a killed runsc's scratch
        self.node.restart()
        self.assertFalse(any((self.node.state_root / "commit-staging").iterdir()))
        self.assertEqual(self.status(), "paused")
        export = self.export("c-crash")
        self.assertEqual(export.state, "staged")
        self.assertEqual(self.layer(export)[1]["workspace/a.txt"], b"a")

    def test_lifecycle_owners_fence_the_export(self):
        request = CommitExportRequest("c-1", self.generation, "img-1").to_dict()
        lock_path = self.node.runtime_root / "warden-locks" / f".src.sandbox-{self.generation}.warden.lock"
        with lock_path.open("a+b") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                status, body = self.call("POST", "/v1/sandboxes/src/commit-export", request)
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        self.assertEqual((status, body["error_code"], body["retryable"]), (409, "commit_source_busy", True))
        self.assertEqual(self.fleet.park("src").status, 200)
        status, body = self.call("POST", "/v1/sandboxes/src/commit-export", request)
        self.assertEqual((status, body["error_code"], body["retryable"]), (409, "commit_source_not_running", True))
        self.assertFalse(any((self.node.state_root / "commit-exports").iterdir()))

    def test_unstageable_worker_refuses_before_pausing(self):
        with LocalFleet(commit_registry=False) as plain:
            plain.create("src", parkable=True)
            node = plain.node_for("src")
            gen = node.registration("src").sandbox_generation
            status, body = self.call(
                "POST", "/v1/sandboxes/src/commit-export",
                CommitExportRequest("c-1", gen, "img-1").to_dict(),
                node=node, token=plain.tokens.node_control,
            )
            self.assertEqual((status, body["error_code"]), (503, "commit_export_unavailable"))
            self.assertEqual(node.runsc_state("src")["fake"]["status"], "running")
            caps = node.request("GET", "/v1/heartbeat").json()["heartbeat"]["capabilities"]
            self.assertNotIn("sandbox-commit-export-v1", caps)

    def test_size_refusal_precedes_staging(self):
        self.assertEqual(self.fleet.write_file("src", "/workspace/big.txt", b"x" * 2048).status, 200)
        tiny = CommitExportRequest("c-1", self.generation, "img-1", max_bytes=1).to_dict()
        status, body = self.call("POST", "/v1/sandboxes/src/commit-export", tiny)
        self.assertEqual((status, body["error_code"], body["retryable"]), (413, "commit_too_large", False))
        self.assertEqual(self.status(), "running")
        self.assertFalse(any((self.node.state_root / "commit-exports").iterdir()))

    def test_a_stale_marker_on_a_running_runtime_still_freezes_it(self):
        # A crash between the C1.1 marker write and `runsc pause` leaves this.
        marker = self.node.runtime_root / "warden-paused" / f"src.sandbox-{self.generation}"
        marker.write_bytes(b"stale")
        export = self.export("c-1")
        self.assertEqual((export.was_paused, self.status(), self.paused()), (False, "running", False))


if __name__ == "__main__":
    unittest.main()
