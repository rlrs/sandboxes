import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest

from sandboxes.managed_process import ManagedProcessRecord
from sandboxes.sandbox import SandboxSpec

TEST_TIER = "contract"


class ManagedProcessProtocolTests(unittest.TestCase):
    def test_managed_sandbox_contract_allows_unparkable_and_requires_empty_primary_slot(
        self,
    ) -> None:
        # Non-parkable managed sandboxes (including dedicated) are valid.
        SandboxSpec(
            id="managed-unparkable",
            image="busybox",
            cpus=2,
            memory_mb=128,
            disk_mb=128,
            parkable=False,
            managed_process=True,
        ).validate()
        SandboxSpec(
            id="managed-dedicated",
            image="busybox",
            cpus=2,
            memory_mb=4096,
            disk_mb=8192,
            resource_class="dedicated",
            parkable=False,
            managed_process=True,
        ).validate()
        with self.assertRaisesRegex(ValueError, "command"):
            SandboxSpec(
                id="managed",
                image="busybox",
                command=("sleep", "1"),
                memory_mb=128,
                disk_mb=128,
                parkable=True,
                managed_process=True,
            ).validate()

    @unittest.skipUnless(
        sys.platform.startswith("linux"),
        "requires a Linux managed-process binary",
    )
    def test_go_supervisor_accepts_start_payload_and_emits_record(self) -> None:
        go = shutil.which("go")
        if go is None:
            self.skipTest("Go toolchain is unavailable")
        helper_dir = Path(__file__).resolve().parents[1] / "runtime/managed_process"
        with TemporaryDirectory() as raw_dir:
            root = Path(raw_dir)
            binary = root / "managed-process"
            build_env = dict(os.environ)
            for inherited_go_setting in ("GOARCH", "GOFLAGS", "GOOS"):
                build_env.pop(inherited_go_setting, None)
            build_env.update(
                {
                    "CGO_ENABLED": "0",
                    "GOCACHE": str(root / "go-build-cache"),
                    "GOTOOLCHAIN": "local",
                }
            )
            build = subprocess.run(
                [go, "build", "-trimpath", "-o", str(binary), "."],
                cwd=helper_dir,
                env=build_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=120,
                check=False,
            )
            self.assertEqual(
                build.returncode,
                0,
                build.stderr.decode("utf-8", errors="replace"),
            )
            state_dir = root / "state"
            supervisor = subprocess.Popen(
                [str(binary), "supervise", "--state-dir", str(state_dir)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                socket_path = state_dir / "control.sock"
                deadline = time.monotonic() + 5
                while not socket_path.exists():
                    if supervisor.poll() is not None:
                        stderr = supervisor.stderr.read() if supervisor.stderr else b""
                        self.fail(
                            "Go supervisor exited before creating its socket: "
                            + stderr.decode("utf-8", errors="replace")
                        )
                    if time.monotonic() >= deadline:
                        self.fail("Go supervisor did not create its control socket")
                    time.sleep(0.01)

                payload = {
                    "version": 1,
                    "action": "start",
                    "job_id": "python-go-compat",
                    "argv": ["/bin/sh", "-c", "exit 0"],
                    "env": {"PATH": "/usr/bin:/bin"},
                    "cwd": "/",
                    "uid": os.getuid(),
                    "gid": os.getgid(),
                    "max_stdout_bytes": 1024,
                    "max_stderr_bytes": 1024,
                }
                control = subprocess.run(
                    [str(binary), "ctl", "--socket", str(socket_path)],
                    input=json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("ascii"),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=10,
                    check=False,
                )
                self.assertEqual(
                    control.returncode,
                    0,
                    control.stderr.decode("utf-8", errors="replace"),
                )
                response = json.loads(control.stdout)
                self.assertTrue(response.get("ok"))
                self.assertEqual(response.get("version"), 1)
                job = dict(response["job"])
                job["sandbox_id"] = "sandbox-1"
                job["sandbox_generation"] = 1
                record = ManagedProcessRecord.from_dict(job)
                self.assertEqual(record.job_id, "python-go-compat")
                self.assertEqual(record.state, "running")
                self.assertEqual(record.sequence, 2)
                self.assertFalse(record.terminal)
            finally:
                if supervisor.poll() is None:
                    supervisor.kill()
                supervisor.wait(timeout=5)

    def test_record_validates_identity_and_terminal_state(self) -> None:
        record = ManagedProcessRecord.from_dict(
            {
                "sandbox_id": "sandbox-1",
                "sandbox_generation": 3,
                "job_id": "rollout-1",
                "spec_sha256": "a" * 64,
                "state": "exited",
                "exit_code": 0,
                "sequence": 4,
            }
        )
        self.assertEqual(record.sandbox_generation, 3)
        self.assertTrue(record.terminal)
        self.assertEqual(ManagedProcessRecord.from_dict(record.to_dict()), record)
        with self.assertRaises(ValueError):
            ManagedProcessRecord.from_dict({"sandbox_id": "", "sandbox_generation": 1})


if __name__ == "__main__":
    unittest.main()
