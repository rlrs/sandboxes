"""Pure decision and parsing unit tests for gateway sandbox proxy logic."""

from __future__ import annotations

import json
from types import SimpleNamespace
import unittest

from sandboxes.gateway.node_rpc import ProxiedResponse
from sandboxes.gateway.sandbox_proxy import (
    build_program_request_transition_args,
    build_wake_unavailable_response,
    classify_buffered_bulk_request,
    is_warm_wake_route,
    lifecycle_node_payload,
    lifecycle_proxy_error,
    sandbox_supports_managed_lifecycle,
    sandbox_transport_epoch,
    validate_lifecycle_payload,
)
from sandboxes.http_contract import SandboxHttpRoute
from sandboxes.models import ResourceQuantity
from sandboxes.routing import SandboxRoute
from sandboxes.wake_placement import WakeUnavailable

TEST_TIER = "unit"

_NOW = "2026-10-18T00:00:00+00:00"


def _route(
    *,
    state: str = "running",
    worker_state: str = "attached",
    generation: int = 2,
    delete_operation_id: str = "",
    parkable: bool = True,
    managed_process: bool = True,
) -> SandboxRoute:
    return SandboxRoute(
        sandbox_id="sbx-1",
        node_id="node-1",
        job_id="job-1",
        node_url="http://node-1:8090",
        resources=ResourceQuantity(vcpu=2.0, memory_mb=2048, disk_mb=4096),
        spec={
            "id": "sbx-1",
            "image": "ubuntu:24.04",
            "parkable": parkable,
            "managed_process": managed_process,
        },
        state=state,
        generation=generation,
        create_operation_id="op-create",
        spec_hash="a" * 64,
        worker_state=worker_state,
        delete_operation_id=delete_operation_id,
        created_at=_NOW,
        updated_at=_NOW,
    )


class SandboxProxyCoreTests(unittest.TestCase):
    def test_is_warm_wake_route_checks_resident_state_and_generation(self) -> None:
        self.assertTrue(is_warm_wake_route(_route(state="running"), 2))
        self.assertTrue(is_warm_wake_route(_route(state="waking"), 2))
        self.assertFalse(is_warm_wake_route(_route(state="running"), 3))
        self.assertFalse(is_warm_wake_route(_route(state="parked"), 2))
        self.assertFalse(is_warm_wake_route(_route(delete_operation_id="del-1"), 2))
        self.assertFalse(
            is_warm_wake_route(
                SimpleNamespace(
                    delete_operation_id="",
                    worker_state="detached",
                    state="running",
                    generation=2,
                ),
                2,
            )
        )

    def test_validate_lifecycle_payload_checks_fields_generation_and_spec(self) -> None:
        route = _route(generation=2)
        payload, err = validate_lifecycle_payload(
            route,
            "wake",
            json.dumps(
                {
                    "operation_id": "op-1",
                    "generation": 2,
                    "request_id": "req-1",
                    "rollout_id": "roll-1",
                    "durable_lifecycle": True,
                }
            ).encode(),
        )
        self.assertIsNone(err)
        assert payload is not None
        self.assertEqual(payload["operation_id"], "op-1")

        # Generation mismatch -> 409 Conflict
        _, mismatch = validate_lifecycle_payload(
            route, "wake", json.dumps({"operation_id": "op-1", "generation": 1}).encode()
        )
        assert mismatch is not None
        self.assertEqual(mismatch[0], 409)

        # Missing request_id/rollout_id pair -> 400 Bad Request
        _, bad = validate_lifecycle_payload(
            route, "park", json.dumps({"operation_id": "op-1", "request_id": "req-1"}).encode()
        )
        assert bad is not None
        self.assertEqual(bad[0], 400)

        # Non-managed sandbox rejects request-bound lifecycle -> 409 Conflict
        non_managed = _route(parkable=False, managed_process=False)
        self.assertFalse(sandbox_supports_managed_lifecycle(non_managed.spec))
        _, conflict = validate_lifecycle_payload(
            non_managed,
            "park",
            json.dumps(
                {"operation_id": "op-1", "request_id": "req-1", "rollout_id": "roll-1"}
            ).encode(),
        )
        assert conflict is not None
        self.assertEqual(conflict[0], 409)

    def test_lifecycle_node_payload_and_proxy_error_formatting(self) -> None:
        park_body = lifecycle_node_payload(
            2,
            "park",
            {"operation_id": "op-1", "request_id": "req-1", "durable_lifecycle": True, "background": True},
        )
        self.assertEqual(
            park_body,
            {"operation_id": "op-1", "relay_request_id": "req-1", "generation": 2, "background": True},
        )
        with self.assertRaises(ValueError):
            lifecycle_node_payload(2, "park", {"operation_id": "op-1", "background": "yes"})

        resp = ProxiedResponse(503, {"Content-Type": "application/json"}, b'{"error":"busy"}')
        self.assertEqual(lifecycle_proxy_error(resp), "HTTP 503: busy")

    def test_transport_epoch_hashes_only_committed_migrations_for_incarnation(self) -> None:
        route = _route(generation=2)
        m1 = SimpleNamespace(
            migration_id="mig-1",
            sandbox_id="sbx-1",
            generation=2,
            create_operation_id="op-create",
            phase="complete",
        )
        m_uncommitted = SimpleNamespace(
            migration_id="mig-2",
            sandbox_id="sbx-1",
            generation=2,
            create_operation_id="op-create",
            phase="staged",
        )
        self.assertEqual(
            sandbox_transport_epoch(route, [m1]),
            sandbox_transport_epoch(route, [m1, m_uncommitted]),
        )
        self.assertNotEqual(
            sandbox_transport_epoch(route, []),
            sandbox_transport_epoch(route, [m1]),
        )

    def test_transition_args_bulk_classification_and_wake_unavailable(self) -> None:
        route = _route(generation=2)
        args = build_program_request_transition_args(
            route,
            {"request_id": "req-1", "rollout_id": "roll-1", "request_created_at": 1700000000.0},
            state="acting",
            now_iso=_NOW,
            warm_observation=("req-1", "sbx-1", 2, "2026-10-18T00:00:05+00:00"),
            clear_error=True,
        )
        assert args is not None
        self.assertEqual(args["wake_started_at"], "2026-10-18T00:00:05+00:00")
        self.assertEqual(args["response_ready_at"], "2026-10-18T00:00:05+00:00")
        self.assertTrue(args["clear_error"])

        files_action = SandboxHttpRoute(sandbox_id="sbx-1", action="files", wakes=True)
        self.assertTrue(classify_buffered_bulk_request("POST", 10, files_action))
        self.assertTrue(classify_buffered_bulk_request("POST", 100_000, None))
        self.assertFalse(classify_buffered_bulk_request("PUT", 100_000, files_action))
        self.assertFalse(classify_buffered_bulk_request("GET", 10, files_action))

        payload, headers = build_wake_unavailable_response(
            WakeUnavailable("busy", error_code="wake_busy", retry_after=3)
        )
        self.assertEqual(payload["error_code"], "wake_busy")
        self.assertEqual(headers["Retry-After"], "3")


if __name__ == "__main__":
    unittest.main()
