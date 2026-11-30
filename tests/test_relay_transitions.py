"""Pure decision and invariant tests for model-relay state transitions."""

from __future__ import annotations

import unittest

from hypothesis import given, strategies as st

from sandboxes.shared_control.relay_transitions import (
    CompleteLifecycle,
    RetryLifecycle,
    canonicalize_relay_request,
    classify_wait_mode,
    lifecycle_retry_delay_seconds,
    plan_lifecycle_dispatch_outcome,
)

TEST_TIER = "unit"


class RelayTransitionsTests(unittest.TestCase):
    def test_canonical_digest_ignores_trace_and_retry_headers(self) -> None:
        base = canonicalize_relay_request(
            rollout_id="r-1",
            endpoint="/v1/chat/completions",
            method="POST",
            headers={"Content-Type": "application/json", "X-Custom": "1"},
            raw_body=b'{"messages":[]}',
            response_reservation=4096,
        )
        with_trace = canonicalize_relay_request(
            rollout_id="r-1",
            endpoint="/v1/chat/completions",
            method="POST",
            headers={
                "Content-Type": "application/json",
                "X-Custom": "1",
                "Traceparent": "00-abc-def-01",
                "X-Request-Id": "req-999",
                "X-Stainless-Retry-Count": "2",
            },
            raw_body=b'{"messages":[]}',
            response_reservation=4096,
        )
        self.assertEqual(base.digest, with_trace.digest)
        self.assertEqual(base.reserved_bytes, base.payload_bytes + 4096)

    def test_classify_wait_mode_local_wait_suppresses_gateway_park(self) -> None:
        self.assertEqual(
            classify_wait_mode(
                sandbox_id="sbx-1",
                local_wait_requested=True,
                local_model_waits_enabled=True,
                has_park_notifier=True,
            ),
            (True, False),
        )
        self.assertEqual(
            classify_wait_mode(
                sandbox_id="sbx-1",
                local_wait_requested=False,
                local_model_waits_enabled=True,
                has_park_notifier=True,
            ),
            (False, True),
        )
        self.assertEqual(
            classify_wait_mode(
                sandbox_id=None,
                local_wait_requested=True,
                local_model_waits_enabled=True,
                has_park_notifier=True,
            ),
            (False, False),
        )

    def test_park_and_wake_reattach_is_order_independent(self) -> None:
        # Park finishes first (epoch A), then wake finishes on migrated epoch B.
        park_first = plan_lifecycle_dispatch_outcome(
            action="park",
            attempts=1,
            parked_transport_epoch=None,
            wake_transport_epoch=None,
            result_epoch="epoch-a",
            unavailable=False,
            failure=None,
            deferred=None,
        )
        self.assertIsInstance(park_first, CompleteLifecycle)
        assert isinstance(park_first, CompleteLifecycle)
        self.assertFalse(park_first.reattach_required)

        wake_second = plan_lifecycle_dispatch_outcome(
            action="wake",
            attempts=1,
            parked_transport_epoch="epoch-a",
            wake_transport_epoch=None,
            result_epoch="epoch-b",
            unavailable=False,
            failure=None,
            deferred=None,
        )
        assert isinstance(wake_second, CompleteLifecycle)
        self.assertTrue(wake_second.reattach_required)

        # Wake finishes first (epoch B), then delayed park receipt arrives (epoch A).
        park_late = plan_lifecycle_dispatch_outcome(
            action="park",
            attempts=1,
            parked_transport_epoch=None,
            wake_transport_epoch="epoch-b",
            result_epoch="epoch-a",
            unavailable=False,
            failure=None,
            deferred=None,
        )
        assert isinstance(park_late, CompleteLifecycle)
        self.assertTrue(park_late.reattach_required)

    def test_deferred_park_still_records_epoch_and_uses_deferral_delay(self) -> None:
        outcome = plan_lifecycle_dispatch_outcome(
            action="park",
            attempts=3,
            parked_transport_epoch=None,
            wake_transport_epoch=None,
            result_epoch="epoch-a",
            unavailable=False,
            failure=None,
            deferred=1.5,
        )
        self.assertEqual(
            outcome,
            RetryLifecycle(
                delay_seconds=1.5,
                last_error=None,
                record_park_epoch="epoch-a",
            ),
        )

    @given(attempts=st.integers(min_value=0, max_value=100))
    def test_backoff_is_positive_and_capped_at_five_seconds(self, attempts: int) -> None:
        delay = lifecycle_retry_delay_seconds(attempts)
        self.assertGreater(delay, 0.0)
        self.assertLessEqual(delay, 5.0)


if __name__ == "__main__":
    unittest.main()
