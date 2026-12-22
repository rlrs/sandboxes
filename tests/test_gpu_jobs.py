"""Unit and decision tests for serverless GPU jobs (Mode B) and gpu-run CLI."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from sandboxes.gpu_jobs import (
    GPU_JOBS_SCHEMA_PATH,
    GpuJobConflictError,
    GpuJobLeaseError,
    GpuJobRecord,
    GpuJobService,
    GpuJobSpec,
    PrefixArtifactUrlSigner,
)
from tests.support import postgres_gpu_job_store, requires_postgres
from sandboxes.gpu_run_cli import (
    extract_workspace_tar_gz,
    pack_workspace_tar_gz,
    parse_gpu_flag,
)
from sandboxes.models import GpuCapacity, GpuSpec, ScalePolicy
from sandboxes.pools import (
    WorkerPoolConfig,
    evaluate_named_pool_scale,
    gpu_job_queue_demand,
)

TEST_TIER = "unit"
NOW = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)


@requires_postgres
class ServerlessGpuJobsTests(unittest.TestCase):
    def _service(
        self,
        *,
        accepted: list[GpuJobRecord] | None = None,
        results: list[GpuJobRecord] | None = None,
    ) -> GpuJobService:
        return GpuJobService(
            postgres_gpu_job_store(self, deployment_id="dep-test"),
            signer=PrefixArtifactUrlSigner("https://artifacts.example.test"),
            lease_seconds=60,
            accepted_notifier=(accepted.append if accepted is not None else None),
            result_notifier=(results.append if results is not None else None),
            clock=lambda: NOW,
        )

    def test_concurrent_retries_enqueue_one_job(self):
        store = postgres_gpu_job_store(self, deployment_id="gpu-retry")
        spec = GpuJobSpec(command=("train",), caller_sandbox_id="caller", idempotency_key="run")
        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(lambda _: store.submit(spec, now=NOW), range(16)))
        self.assertEqual(sum(created for _, created in outcomes), 1)
        self.assertEqual({job.job_id for job, _ in outcomes}, {store.queued_job_snapshots()[0]["job_id"]})

    def test_submit_idempotency_conflict_and_presigned_urls(self) -> None:
        accepted: list[GpuJobRecord] = []
        svc = self._service(accepted=accepted)
        spec = GpuJobSpec(
            command=("python", "train.py"),
            gpu=GpuSpec(model="nvidia-b200-mig-1g", count=1),
            pool_name="ucloud-b200-serverless",
            has_input_archive=True,
            output_paths=("checkpoints",),
            caller_sandbox_id="sbx-cpu-1",
            caller_sandbox_generation=3,
            idempotency_key="run-001",
        )
        first = svc.submit(spec, now=NOW)
        second = svc.submit(spec, now=NOW + timedelta(seconds=1))
        self.assertEqual(first["job_id"], second["job_id"])
        self.assertEqual(len(accepted), 1)
        self.assertIn("input.tar.gz?op=put", first["input_upload_url"])

        # Same idempotency key with different command raises conflict.
        different = GpuJobSpec(
            command=("python", "other.py"),
            gpu=GpuSpec(model="nvidia-b200-mig-1g", count=1),
            pool_name="ucloud-b200-serverless",
            caller_sandbox_id="sbx-cpu-1",
            idempotency_key="run-001",
        )
        with self.assertRaises(GpuJobConflictError):
            svc.submit(different, now=NOW)

    def test_claim_matching_lease_fencing_events_and_wake_notifier(self) -> None:
        accepted: list[GpuJobRecord] = []
        results: list[GpuJobRecord] = []
        svc = self._service(accepted=accepted, results=results)
        submitted = svc.submit(
            GpuJobSpec(
                command=("python", "eval.py"),
                gpu=GpuSpec(model="nvidia-b200", count=2, min_vram_mb=150000),
                pool_name="ucloud-b200-full",
                has_input_archive=True,
                caller_sandbox_id="sbx-cpu-9",
            ),
            now=NOW,
        )
        job_id = submitted["job_id"]

        # Mismatched workers (wrong pool, wrong model, too few GPUs, too little VRAM) get None.
        self.assertIsNone(
            svc.claim("w-wrong-pool", pool_name="other", gpu_model="nvidia-b200", gpu_count=2, gpu_vram_mb=192000, now=NOW)
        )
        self.assertIsNone(
            svc.claim("w-mig", pool_name="ucloud-b200-full", gpu_model="nvidia-b200-mig-1g", gpu_count=2, gpu_vram_mb=20992, now=NOW)
        )
        self.assertIsNone(
            svc.claim("w-1gpu", pool_name="ucloud-b200-full", gpu_model="nvidia-b200", gpu_count=1, gpu_vram_mb=192000, now=NOW)
        )

        claimed = svc.claim(
            "w-b200-2x",
            pool_name="ucloud-b200-full",
            gpu_model="nvidia-b200",
            gpu_count=2,
            gpu_vram_mb=192000,
            now=NOW + timedelta(seconds=2),
        )
        self.assertIsNotNone(claimed)
        assert claimed is not None
        self.assertEqual(claimed["job_id"], job_id)
        self.assertEqual(claimed["attempt"], 1)
        self.assertIn("input.tar.gz?op=get", claimed["input_download_url"])
        self.assertIn("output.tar.gz?op=put", claimed["output_upload_url"])
        lease = claimed["lease_token"]

        # Stale worker cannot heartbeat, append events, or commit.
        with self.assertRaises(GpuJobLeaseError):
            svc.heartbeat(job_id, worker_id="w-b200-2x", lease_token="wrong", now=NOW)
        with self.assertRaises(GpuJobLeaseError):
            svc.append_event(job_id, worker_id="w-other", lease_token=lease, stream="stdout", data="x", now=NOW)

        svc.heartbeat(job_id, worker_id="w-b200-2x", lease_token=lease, now=NOW + timedelta(seconds=20))
        svc.append_event(job_id, worker_id="w-b200-2x", lease_token=lease, stream="stdout", data="step 1\n", now=NOW + timedelta(seconds=21))
        svc.append_event(job_id, worker_id="w-b200-2x", lease_token=lease, stream="stdout", data="step 2\n", now=NOW + timedelta(seconds=22))
        self.assertEqual([e["data"] for e in svc.events(job_id, after=1)], ["step 2\n"])

        done = svc.commit(
            job_id,
            worker_id="w-b200-2x",
            lease_token=lease,
            status="succeeded",
            exit_code=0,
            stdout_tail="step 2\n",
            output_uploaded=True,
            now=NOW + timedelta(seconds=30),
        )
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual(done["exit_code"], 0)
        self.assertIn("output.tar.gz?op=get", done["output_download_url"])
        self.assertEqual([r.job_id for r in results], [job_id])

    def test_lease_expiry_requeues_then_times_out_and_notifies_caller(self) -> None:
        results: list[GpuJobRecord] = []
        svc = self._service(results=results)
        submitted = svc.submit(
            GpuJobSpec(
                command=("python", "flaky.py"),
                pool_name="ucloud-b200-serverless",
                max_attempts=2,
                caller_sandbox_id="sbx-cpu-2",
            ),
            now=NOW,
        )
        job_id = submitted["job_id"]

        c1 = svc.claim("w-1", pool_name="ucloud-b200-serverless", gpu_count=1, now=NOW)
        assert c1 is not None
        self.assertEqual(c1["attempt"], 1)

        # After 61s, lease expires -> requeued (attempt 1 < max_attempts 2).
        requeued, timed_out = svc.reap_expired_leases(now=NOW + timedelta(seconds=61))
        self.assertEqual((requeued, timed_out), (1, 0))
        self.assertEqual(svc.get(job_id)["state"], "queued")
        self.assertEqual(results, [])

        # Worker 2 claims attempt 2 and also dies -> timed_out + caller wake notified.
        c2 = svc.claim("w-2", pool_name="ucloud-b200-serverless", gpu_count=1, now=NOW + timedelta(seconds=62))
        assert c2 is not None
        self.assertEqual(c2["attempt"], 2)
        requeued, timed_out = svc.reap_expired_leases(now=NOW + timedelta(seconds=125))
        self.assertEqual((requeued, timed_out), (0, 1))
        self.assertEqual(svc.get(job_id)["state"], "timed_out")
        self.assertEqual([r.job_id for r in results], [job_id])

    def test_queue_depth_drives_serverless_pool_scale_up(self) -> None:
        svc = self._service()
        pool = WorkerPoolConfig(
            name="ucloud-b200-serverless",
            mode="gpu_job_worker",
            gpu=GpuCapacity(model="nvidia-b200-mig-1g", count=1, vram_mb=20992),
            min_nodes=0,
            max_nodes=4,
            terminate_after_sandbox=False,
        )
        pools = {pool.name: pool}
        # Empty queue -> scale_up_count = 0.
        demand0 = gpu_job_queue_demand(svc.queued_job_snapshots(), pools, now=NOW)[pool.name]
        plan0 = evaluate_named_pool_scale(pool, [], demand0, base_policy=ScalePolicy(), now=NOW)
        self.assertEqual(plan0.scale_up_count, 0)

        # Two queued GPU jobs -> scales up 2 workers from 0.
        for idx in range(2):
            svc.submit(
                GpuJobSpec(
                    command=("python", f"j{idx}.py"),
                    gpu=GpuSpec(model="nvidia-b200-mig-1g", count=1),
                    pool_name=pool.name,
                ),
                now=NOW - timedelta(seconds=15 - idx),
            )
        queued, oldest = svc.pool_queue_depth(pool.name, now=NOW)
        self.assertEqual((queued, oldest), (2, 15))
        demand2 = gpu_job_queue_demand(svc.queued_job_snapshots(), pools, now=NOW)[pool.name]
        plan2 = evaluate_named_pool_scale(pool, [], demand2, base_policy=ScalePolicy(), now=NOW)
        self.assertEqual(plan2.scale_up_count, 2)

    def test_schema_sql_present_and_cli_helpers(self) -> None:
        sql = GPU_JOBS_SCHEMA_PATH.read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS gpu_jobs", sql)
        self.assertIn("CREATE TABLE IF NOT EXISTS gpu_job_events", sql)

        self.assertEqual(parse_gpu_flag("2"), {"count": 2})
        self.assertEqual(parse_gpu_flag("nvidia-b200-mig-1g"), {"model": "nvidia-b200-mig-1g", "count": 1})
        self.assertEqual(parse_gpu_flag("nvidia-b200:4"), {"model": "nvidia-b200", "count": 4})

        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "src"
            dst = Path(tmp) / "dst"
            (src / "sub").mkdir(parents=True)
            (src / ".git").mkdir()
            (src / ".git" / "secret").write_text("ignore-me", encoding="utf-8")
            (src / "sub" / "train.py").write_text("print('ok')\n", encoding="utf-8")

            archive = pack_workspace_tar_gz(src)
            extracted = extract_workspace_tar_gz(archive, dst)
            self.assertEqual(extracted, ["sub/train.py"])
            self.assertFalse((dst / ".git").exists())
            self.assertEqual((dst / "sub" / "train.py").read_text(encoding="utf-8"), "print('ok')\n")

            # Zip-slip archive rejected.
            evil_buf = io.BytesIO()
            with tarfile.open(fileobj=evil_buf, mode="w:gz") as tar:
                info = tarfile.TarInfo(name="../../evil.txt")
                payload = b"bad"
                info.size = len(payload)
                tar.addfile(info, io.BytesIO(payload))
            with self.assertRaises(ValueError):
                extract_workspace_tar_gz(evil_buf.getvalue(), dst)

    def test_s3_artifact_signer_and_snapshot_store_factory(self) -> None:
        from sandboxes.config import SnapshotStoreConfig
        from sandboxes.gpu_jobs import (
            S3ArtifactUrlSigner,
            artifact_signer_from_snapshot_store,
        )

        class _FakeS3:
            def __init__(self) -> None:
                self.calls: list[dict[str, object]] = []

            def generate_presigned_url(
                self,
                operation: str,
                *,
                Params: dict[str, str],
                ExpiresIn: int,
                HttpMethod: str,
            ) -> str:
                self.calls.append(
                    {
                        "op": operation,
                        "params": Params,
                        "expires": ExpiresIn,
                        "method": HttpMethod,
                    }
                )
                return f"https://s3.example/{Params['Bucket']}/{Params['Key']}?m={HttpMethod}"

        fake_s3 = _FakeS3()
        signer = S3ArtifactUrlSigner(
            bucket="art-bucket",
            prefix="prod/v1",
            s3_client=fake_s3,
        )
        up = signer.sign_upload("gpu-jobs/gj-1/input.tar.gz", ttl_seconds=900)
        down = signer.sign_download("gpu-jobs/gj-1/output.tar.gz", ttl_seconds=600)
        self.assertEqual(up, "https://s3.example/art-bucket/prod/v1/gpu-jobs/gj-1/input.tar.gz?m=PUT")
        self.assertEqual(down, "https://s3.example/art-bucket/prod/v1/gpu-jobs/gj-1/output.tar.gz?m=GET")
        with self.assertRaises(ValueError):
            signer.sign_upload("../escape.tar.gz")

        self.assertIsNone(artifact_signer_from_snapshot_store(SnapshotStoreConfig(kind="registry")))
        s3_cfg = SnapshotStoreConfig(
            kind="s3",
            endpoint="https://fsn1.your-objectstorage.com",
            bucket="test-bucket",
            region="fsn1",
            prefix="sandboxes",
        )
        self.assertIsNone(artifact_signer_from_snapshot_store(s3_cfg, environ={}))
        built = artifact_signer_from_snapshot_store(
            s3_cfg,
            environ={
                s3_cfg.access_key_id_env: "ak-test",
                s3_cfg.secret_access_key_env: "sk-test",
            },
        )
        self.assertIsNotNone(built)
        assert built is not None
        signed = built.sign_upload("gpu-jobs/gj-2/input.tar.gz")
        self.assertIn("gpu-jobs/gj-2/input.tar.gz", signed)
        self.assertIn("X-Amz-Signature=", signed)

    def test_gpu_run_cli_sync_fails_loudly_without_upload_url(self) -> None:
        from http import HTTPStatus
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading
        from sandboxes.gpu_run_cli import main as gpu_run_main

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                _ = self.rfile.read(length)
                body = json.dumps({"job_id": "gj-no-url", "state": "queued"}).encode("utf-8")
                self.send_response(HTTPStatus.CREATED)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            host, port = srv.server_address
            with tempfile.TemporaryDirectory() as tmp:
                (Path(tmp) / "train.py").write_text("print(1)\n", encoding="utf-8")
                rc = gpu_run_main(
                    [
                        "--gateway-url",
                        f"http://{host}:{port}",
                        "--token",
                        "tok",
                        "--sync",
                        tmp,
                        "--",
                        "python",
                        "train.py",
                    ]
                )
                self.assertEqual(rc, 2)
        finally:
            srv.shutdown()
            t.join(timeout=5)
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
