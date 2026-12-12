"""Pure decision and invariant tests for model-relay state transitions."""

from __future__ import annotations

import unittest

from hypothesis import given, strategies as st

from sandboxes.shared_control.relay_transitions import (
    CompleteLifecycle,
    RetryLifecycle,
    canonicalize_relay_request,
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

    def test_wake_dispatch_outcome_completes_or_retries(self) -> None:
        self.assertEqual(
            plan_lifecycle_dispatch_outcome(
                attempts=1,
                result_epoch="epoch-b",
                unavailable=False,
                failure=None,
                deferred=None,
            ),
            CompleteLifecycle(
                wake_notified=True,
                epoch="epoch-b",
                last_error=None,
            ),
        )
        self.assertEqual(
            plan_lifecycle_dispatch_outcome(
                attempts=1,
                result_epoch=None,
                unavailable=True,
                failure=None,
                deferred=None,
            ),
            CompleteLifecycle(
                wake_notified=False,
                epoch=None,
                last_error="caller_unavailable",
            ),
        )
        self.assertEqual(
            plan_lifecycle_dispatch_outcome(
                attempts=3,
                result_epoch=None,
                unavailable=False,
                failure=None,
                deferred=1.5,
            ),
            RetryLifecycle(delay_seconds=1.5, last_error=None),
        )

    @given(attempts=st.integers(min_value=0, max_value=100))
    def test_backoff_is_positive_and_capped_at_five_seconds(self, attempts: int) -> None:
        delay = lifecycle_retry_delay_seconds(attempts)
        self.assertGreater(delay, 0.0)
        self.assertLessEqual(delay, 5.0)


if __name__ == "__main__":
    unittest.main()
