"""Unit tests for gateway-side pull-heartbeat polling of offline HPC workers."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest
from typing import Any

from sandboxes.pull_heartbeats import (
    PullHeartbeatPoller,
    PullTarget,
    load_pull_targets_manifest,
    render_ssh_forward_command,
)

TEST_TIER = "unit"
NOW = datetime(2026, 12, 12, 14, 0, 0, tzinfo=timezone.utc)


class PullHeartbeatsTests(unittest.TestCase):
    def test_pull_target_validation_and_forward_url(self) -> None:
        target = PullTarget(
            site="jupiter",
            host="jpb0042.jupiter.internal",
            port=8090,
            node_id="jpb0042",
            job_id="slurm-9001",
            pool="jupiter-gh200",
        )
        self.assertEqual(
            target.node_url,
            "http://127.0.0.1:18091/forward/jupiter/jpb0042.jupiter.internal:8090",
        )
        with self.assertRaises(ValueError):
            PullTarget(site="bad/site", host="jpb0042", port=8090)
        with self.assertRaises(ValueError):
            PullTarget(site="jupiter", host="jpb0042", port=70000)

    def test_poller_rewrites_node_url_and_isolates_unreachable_targets(self) -> None:
        ingested: list[dict[str, Any]] = []
        healthy = PullTarget(
            site="jupiter",
            host="jpb0042",
            port=8090,
            job_id="slurm-1",
            pool="jupiter-gh200",
        )
        dead = PullTarget(
            site="jupiter",
            host="jpb0099",
            port=8090,
            job_id="slurm-2",
            pool="jupiter-gh200",
        )

        def fake_fetch(target: PullTarget) -> dict[str, Any]:
            if target.host == "jpb0099":
                raise OSError("socks5 connect refused")
            return {
                "node_id": "jpb0042",
                "node_url": "http://0.0.0.0:8090",
                "node_epoch": "ep-hpc-1",
                "capabilities": ["sandbox", "gpu-v1", "gpu-only-v1"],
                "labels": {"ucloud-sandboxes/gpu-count": "4"},
            }

        poller = PullHeartbeatPoller(
            ingest_heartbeat=ingested.append,
            fetcher=fake_fetch,
            clock=lambda: NOW,
        )
        poller.replace_targets([healthy, dead])
        results = poller.poll_once(now=NOW)
        by_key = {item.target_key: item for item in results}

        self.assertTrue(by_key[healthy.target_key].ok)
        self.assertFalse(by_key[dead.target_key].ok)
        self.assertEqual(len(ingested), 1)
        hb = ingested[0]
        self.assertEqual(hb["node_url"], healthy.node_url)
        self.assertEqual(hb["job_id"], "slurm-1")
        self.assertEqual(hb["labels"]["ucloud-sandboxes/pool"], "jupiter-gh200")
        self.assertEqual(hb["labels"]["ucloud-sandboxes/gpu-count"], "4")
        self.assertEqual(hb["received_at"], NOW.isoformat())

    def test_manifest_sync_for_manual_operator_allocations(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = Path(tmp) / "hpc_targets.json"
            manifest.write_text(
                json.dumps(
                    {
                        "targets": [
                            {
                                "site": "jupiter",
                                "host": "jpb0010",
                                "port": 8090,
                                "job_id": "slurm-42",
                                "pool": "jupiter-gh200",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            loaded = load_pull_targets_manifest(manifest)
            self.assertEqual(len(loaded), 1)
            self.assertEqual(loaded[0].host, "jpb0010")

            poller = PullHeartbeatPoller(ingest_heartbeat=lambda _hb: None, clock=lambda: NOW)
            poller.sync_from_manifest(manifest)
            self.assertEqual([t.host for t in poller.list_targets()], ["jpb0010"])

    def test_ssh_forward_command_enforces_jsc_security_flags(self) -> None:
        cmd = render_ssh_forward_command(
            "login.jupiter.example.test",
            user="researcher",
            socks_bind="127.0.0.1:1080",
            identity_file="/etc/ssh-keys/jupiter_ed25519",
        )
        self.assertIn("-N", cmd)
        self.assertIn("-D", cmd)
        self.assertIn("127.0.0.1:1080", cmd)
        self.assertIn("ForwardAgent=no", cmd)
        self.assertIn("ForwardX11=no", cmd)
        self.assertIn("ExitOnForwardFailure=yes", cmd)
        self.assertIn("IdentitiesOnly=yes", cmd)
        self.assertEqual(cmd[-1], "researcher@login.jupiter.example.test")


if __name__ == "__main__":
    unittest.main()
