"""LocalFleet end-to-end contract scenarios for dedicated sandbox resources."""

from __future__ import annotations

import json
from pathlib import Path
import unittest

from tests.harness import LocalFleet
from tests.harness.assembly import read_registration

TEST_TIER = "contract"


class DedicatedFleetTests(unittest.TestCase):
    def test_dedicated_sandbox_pins_whole_cores_and_isolates_from_shared(self) -> None:
        dedicated_cfg = {
            "enabled": True,
            "dedicated_only": True,
            "host_reserved_cores": 1,
            "host_reserved_memory_mb": 2048,
            "max_sandboxes_per_node": 0,
            "synthetic_physical_cores": 4,
            "synthetic_threads_per_core": 2,
            "total_memory_mb_override": 16384,
        }
        with LocalFleet(nodes=2, dedicated_nodes={1: dedicated_cfg}) as fleet:
            shared_node, dedicated_node = fleet.nodes[0], fleet.nodes[1]

            # Shared sandbox must land on shared node, never dedicated-only node.
            resp = fleet.request(
                "POST",
                "/v1/sandboxes",
                payload={
                    "id": "shared-1",
                    "image": fleet.image,
                    "cpus": 1,
                    "memory_mb": 512,
                    "disk_mb": 1024,
                    "network": "none",
                },
            )
            body = resp.json()
            self.assertEqual(resp.status, 201, body)
            self.assertIsNotNone(read_registration(shared_node.state_root, "shared-1"))
            self.assertIsNone(read_registration(dedicated_node.state_root, "shared-1"))
            self.assertNotIn("dedicated", body["sandbox"])

            # Dedicated sandbox lands on dedicated node with pinned whole core [2, 3].
            resp = fleet.request(
                "POST",
                "/v1/sandboxes",
                payload={
                    "id": "ded-1",
                    "image": fleet.image,
                    "cpus": 2,
                    "memory_mb": 4096,
                    "disk_mb": 2048,
                    "network": "none",
                    "resource_class": "dedicated",
                },
            )
            body = resp.json()
            self.assertEqual(resp.status, 201, body)
            self.assertEqual(
                body["sandbox"]["dedicated"],
                {"cpus": [2, 3], "cpuset": "2-3", "memory_mb": 4096},
            )
            reg = read_registration(dedicated_node.state_root, "ded-1")
            self.assertIsNotNone(reg)
            assert reg is not None
            oci_config = json.loads((Path(reg.bundle) / "config.json").read_text(encoding="utf-8"))
            resources = oci_config["linux"]["resources"]
            self.assertEqual(resources["cpu"], {"cpus": "2-3"})
            self.assertEqual(resources["memory"]["limit"], 4096 * 1024 * 1024)
            self.assertEqual(resources["memory"]["reservation"], 4096 * 1024 * 1024)
            self.assertEqual(resources["memory"]["swap"], 4096 * 1024 * 1024)
            self.assertEqual(
                oci_config["annotations"]["dev.ucloud-sandboxes.dedicated-cpus"],
                "2-3",
            )

            # Worker GET /v1/sandboxes preserves dedicated allocation metadata.
            get_resp = dedicated_node.request("GET", "/v1/sandboxes")
            get_body = get_resp.json()
            self.assertEqual(get_resp.status, 200, get_body)
            listed = {item["id"]: item for item in get_body["sandboxes"]}
            self.assertEqual(
                listed["ded-1"]["dedicated"],
                {"cpus": [2, 3], "cpuset": "2-3", "memory_mb": 4096},
            )

            # Gateway GET /v1/nodes exposes cpu_steal_percent in runtime_metrics.
            fleet.heartbeat()
            nodes_resp = fleet.request("GET", "/v1/nodes")
            self.assertEqual(nodes_resp.status, 200)
            ded_entry = next(
                item for item in nodes_resp.json()["nodes"] if item["node_id"] == dedicated_node.node_id
            )
            self.assertIn("cpu_steal_percent", ded_entry["runtime_metrics"])

            # Allocate remaining 2 physical cores ([4, 5] and [6, 7]).
            for sandbox_id, expected_cpuset in (("ded-2", "4-5"), ("ded-3", "6-7")):
                created_resp = fleet.request(
                    "POST",
                    "/v1/sandboxes",
                    payload={
                        "id": sandbox_id,
                        "image": fleet.image,
                        "cpus": 2,
                        "memory_mb": 4096,
                        "disk_mb": 2048,
                        "network": "none",
                        "resource_class": "dedicated",
                    },
                )
                created = created_resp.json()
                self.assertEqual(created_resp.status, 201, created)
                self.assertEqual(created["sandbox"]["dedicated"]["cpuset"], expected_cpuset)

            # Node has 0 free physical cores left -> 4th dedicated create returns 503.
            fleet.heartbeat()
            rejected_resp = fleet.request(
                "POST",
                "/v1/sandboxes",
                payload={
                    "id": "ded-4",
                    "image": fleet.image,
                    "cpus": 2,
                    "memory_mb": 4096,
                    "disk_mb": 2048,
                    "network": "none",
                    "resource_class": "dedicated",
                },
            )
            self.assertEqual(rejected_resp.status, 503, rejected_resp.json())

            # Deleting ded-1 frees cores [2, 3] so ded-4 now succeeds and reuses 2-3.
            del_resp = fleet.request("DELETE", "/v1/sandboxes/ded-1")
            self.assertEqual(del_resp.status, 200)
            fleet.heartbeat()
            created4_resp = fleet.request(
                "POST",
                "/v1/sandboxes",
                payload={
                    "id": "ded-4",
                    "image": fleet.image,
                    "cpus": 2,
                    "memory_mb": 4096,
                    "disk_mb": 2048,
                    "network": "none",
                    "resource_class": "dedicated",
                },
            )
            created4 = created4_resp.json()
            self.assertEqual(created4_resp.status, 201, created4)
            self.assertEqual(created4["sandbox"]["dedicated"]["cpuset"], "2-3")

    def test_whole_vm_dedicated_mode_allows_at_most_one_sandbox(self) -> None:
        whole_vm_cfg = {
            "enabled": True,
            "dedicated_only": True,
            "host_reserved_cores": 1,
            "host_reserved_memory_mb": 2048,
            "max_sandboxes_per_node": 1,
            "synthetic_physical_cores": 4,
            "synthetic_threads_per_core": 2,
            "total_memory_mb_override": 16384,
        }
        with LocalFleet(nodes=1, dedicated_nodes={0: whole_vm_cfg}) as fleet:
            first_resp = fleet.request(
                "POST",
                "/v1/sandboxes",
                payload={
                    "id": "whole-1",
                    "image": fleet.image,
                    "cpus": 2,
                    "memory_mb": 4096,
                    "disk_mb": 2048,
                    "network": "none",
                    "resource_class": "dedicated",
                },
            )
            self.assertEqual(first_resp.status, 201, first_resp.json())
            fleet.heartbeat()

            # Even though 4 vCPUs and 10 GiB RAM remain free, max_sandboxes_per_node=1 blocks a 2nd sandbox.
            second_resp = fleet.request(
                "POST",
                "/v1/sandboxes",
                payload={
                    "id": "whole-2",
                    "image": fleet.image,
                    "cpus": 2,
                    "memory_mb": 4096,
                    "disk_mb": 2048,
                    "network": "none",
                    "resource_class": "dedicated",
                },
            )
            self.assertEqual(second_resp.status, 503, second_resp.json())

            # Deleting whole-1 lets whole-2 land on the same warm VM immediately.
            del_resp = fleet.request("DELETE", "/v1/sandboxes/whole-1")
            self.assertEqual(del_resp.status, 200)
            fleet.heartbeat()
            second_ok_resp = fleet.request(
                "POST",
                "/v1/sandboxes",
                payload={
                    "id": "whole-2",
                    "image": fleet.image,
                    "cpus": 2,
                    "memory_mb": 4096,
                    "disk_mb": 2048,
                    "network": "none",
                    "resource_class": "dedicated",
                },
            )
            self.assertEqual(second_ok_resp.status, 201, second_ok_resp.json())


if __name__ == "__main__":
    unittest.main()
