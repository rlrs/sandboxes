from datetime import datetime, timedelta, timezone
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
import unittest

from tests.support import postgres_routing_file
from sandboxes.autoscaler_state import (
    DEPLOYMENT_LABEL,
    PROVIDER_OPERATION_LABEL,
    AutoscalerStateStore,
    OperationConflictError,
    stable_provider_operation_id,
)
from sandboxes.models import InstancePhase, ProviderInstance

TEST_TIER = "contract"


NOW = datetime(2026, 7, 9, 12, 0, tzinfo=timezone.utc)


def create_request(intent_key: str, deployment_id: str = "prod-a") -> dict:
    operation_id = stable_provider_operation_id(deployment_id, "create", intent_key)
    return {
        # The journal treats provider requests as opaque. Correlation is read
        # back from normalized ProviderInstance labels, never this payload.
        "providerSpecific": {
            "operation": operation_id,
            "deployment": deployment_id,
        }
    }


def provider_job(
    operation_id: str,
    job_id: str,
    deployment_id: str = "prod-a",
    *,
    final: bool = False,
) -> ProviderInstance:
    return ProviderInstance(
        id=job_id,
        name=job_id,
        application_name="vm-test",
        application_version="1",
        product_id="cpu",
        product_category="cpu",
        state="SUCCESS" if final else "RUNNING",
        phase=InstancePhase.TERMINAL if final else InstancePhase.RUNNING,
        labels={
            PROVIDER_OPERATION_LABEL: operation_id,
            DEPLOYMENT_LABEL: deployment_id,
        },
        # Deliberately provider-shaped nonsense: recovery must use only the
        # normalized labels above.
        raw={"specification": {"labels": {"wrong": "shape"}}},
    )


class AutoscalerStateTests(unittest.TestCase):
    def _store(self, raw_dir: str) -> AutoscalerStateStore:
        return AutoscalerStateStore(postgres_routing_file(self, Path(raw_dir) / "routes.sqlite"))

    def test_process_lock_has_one_local_holder_and_releases(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            first = store.process_lock()
            second = store.process_lock()

            self.assertTrue(first.acquire())
            self.assertFalse(second.acquire())
            first.release()
            self.assertTrue(second.acquire())
            second.release()

    def test_lock_file_is_owner_only(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            lock = store.process_lock()
            self.assertTrue(lock.acquire())
            lock.release()

            self.assertEqual(stat.S_IMODE(lock.path.stat().st_mode), 0o600)

    def test_drain_desired_state_survives_restart_and_cancellation(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            intent = store.prepare_drain_intent(
                deployment_id="prod-a", job_id="job-1", role="sandbox", now=NOW
            )
            repeated = AutoscalerStateStore(store.path).prepare_drain_intent(
                deployment_id="prod-a", job_id="job-1", role="sandbox", now=NOW
            )
            self.assertEqual(repeated.token, intent.token)

            canceling = store.begin_drain_cancellation(
                deployment_id="prod-a", job_id="job-1", now=NOW
            )
            self.assertEqual(canceling.state, "canceling")
            self.assertEqual(canceling.token, intent.token)
            store.retire_drain_intent(deployment_id="prod-a", job_id="job-1")
            self.assertEqual(store.pending_drain_intents(deployment_id="prod-a"), [])

            reincarnated = store.prepare_drain_intent(
                deployment_id="prod-a", job_id="job-1", role="sandbox", now=NOW
            )
            self.assertNotEqual(reincarnated.token, intent.token)

    def test_operation_is_stable_and_conflicting_reuse_is_rejected(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            request = create_request("sandbox:seed")
            operation = store.prepare_operation(
                intent_key="sandbox:seed",
                kind="create",
                deployment_id="prod-a",
                role="sandbox",
                request=request,
                now=NOW,
            )
            repeated = AutoscalerStateStore(store.path).prepare_operation(
                intent_key="sandbox:seed",
                kind="create",
                deployment_id="prod-a",
                role="sandbox",
                request=request,
                now=NOW,
            )
            self.assertEqual(repeated, operation)
            with self.assertRaises(OperationConflictError):
                store.prepare_operation(
                    intent_key="sandbox:seed",
                    kind="create",
                    deployment_id="prod-a",
                    role="builder",
                    request=request,
                    now=NOW,
                )

    def test_uncertain_create_recovers_by_indexed_provider_labels(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            operation = store.prepare_operation(
                intent_key="sandbox:seed",
                kind="create",
                deployment_id="prod-a",
                role="sandbox",
                request=create_request("sandbox:seed"),
                now=NOW,
            )
            store.begin_provider_call(operation.operation_id, now=NOW)
            store.mark_operation_uncertain(
                operation.operation_id, error="connection dropped", now=NOW
            )
            self.assertEqual(store.list_operations(states={"prepared"}), [])

            recovery = AutoscalerStateStore(store.path).reconcile_provider_inventory(
                [provider_job(operation.operation_id, "job-1")], now=NOW
            )
            self.assertEqual(recovery[0].state, "recovered")
            self.assertEqual(
                store.get_operation(operation.operation_id).state, "settled"
            )

    def test_uncertain_create_expires_after_grace_window_without_inventory_match(
        self,
    ) -> None:
        from sandboxes.autoscaler_state import DEFAULT_UNCERTAIN_CREATE_EXPIRY_SECONDS
        from sandboxes.autoscaler.actions import quota_blocked_roles

        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            operation = store.prepare_operation(
                intent_key="sandbox:seed-expire",
                kind="create",
                deployment_id="prod-a",
                role="sandbox",
                request=create_request("sandbox:seed-expire"),
                now=NOW,
            )
            store.begin_provider_call(operation.operation_id, now=NOW)
            store.mark_operation_uncertain(
                operation.operation_id,
                error="Hetzner POST /servers transport failed",
                now=NOW,
            )

            before_expiry = NOW + timedelta(
                seconds=DEFAULT_UNCERTAIN_CREATE_EXPIRY_SECONDS - 1
            )
            still_unresolved = store.reconcile_provider_inventory([], now=before_expiry)
            self.assertEqual(still_unresolved[0].state, "unresolved")
            self.assertEqual(
                store.get_operation(operation.operation_id).state, "uncertain"
            )

            at_expiry = NOW + timedelta(seconds=DEFAULT_UNCERTAIN_CREATE_EXPIRY_SECONDS)
            expired = store.reconcile_provider_inventory([], now=at_expiry)
            self.assertEqual(expired[0].state, "failed")
            stored = store.get_operation(operation.operation_id)
            self.assertEqual(stored.state, "failed")
            self.assertTrue(stored.response.get("expiredUnresolvedFromJobInventory"))
            self.assertIn("Hetzner POST /servers transport failed", stored.last_error)
            self.assertEqual(
                store.list_operations(kind="create", states={"uncertain", "accepted"}),
                [],
            )
            self.assertEqual(
                quota_blocked_roles(
                    store.list_operations(kind="create", states={"failed"}),
                    at_expiry,
                ),
                set(),
            )

            # A matching server still recovers even if observed past the expiry window.
            late_op = store.prepare_operation(
                intent_key="builder:seed-late",
                kind="create",
                deployment_id="prod-a",
                role="builder",
                request=create_request("builder:seed-late"),
                now=NOW,
            )
            store.begin_provider_call(late_op.operation_id, now=NOW)
            recovered = store.reconcile_provider_inventory(
                [provider_job(late_op.operation_id, "job-late")],
                now=at_expiry + timedelta(minutes=10),
            )
            self.assertEqual(recovered[0].state, "recovered")
            self.assertEqual(store.get_operation(late_op.operation_id).state, "settled")

    def test_duplicate_create_label_correlation_fails_closed(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            operation = store.prepare_operation(
                intent_key="sandbox:seed",
                kind="create",
                deployment_id="prod-a",
                role="sandbox",
                request=create_request("sandbox:seed"),
            )
            store.begin_provider_call(operation.operation_id)

            result = store.reconcile_provider_inventory(
                [
                    provider_job(operation.operation_id, "job-1"),
                    provider_job(operation.operation_id, "job-2"),
                ]
            )

            self.assertEqual(result[0].state, "conflict")
            self.assertEqual(
                store.get_operation(operation.operation_id).state, "uncertain"
            )

    def test_uncertain_stop_retries_same_record_or_recovers_from_final(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            operation = store.prepare_operation(
                intent_key="sandbox:job-1:drain-1",
                kind="stop",
                deployment_id="prod-a",
                role="sandbox",
                request={"type": "bulk", "items": [{"id": "job-1"}]},
                target_job_ids=("job-1",),
            )
            store.begin_provider_call(operation.operation_id)
            retry = store.reconcile_provider_inventory([])
            self.assertEqual(retry[0].state, "retry")
            self.assertEqual(
                store.get_operation(operation.operation_id).state, "prepared"
            )

            store.begin_provider_call(operation.operation_id)
            recovered = store.reconcile_provider_inventory(
                [provider_job(operation.operation_id, "job-1", final=True)]
            )
            self.assertEqual(recovered[0].state, "recovered")
            self.assertEqual(
                store.get_operation(operation.operation_id).state, "settled"
            )

    def test_accepted_stop_recovers_when_provider_no_longer_lists_target(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            operation = store.prepare_operation(
                intent_key="sandbox:job-1:drain-1",
                kind="stop",
                deployment_id="prod-a",
                role="sandbox",
                request={"type": "bulk", "items": [{"id": "job-1"}]},
                target_job_ids=("job-1",),
            )
            store.begin_provider_call(operation.operation_id)
            store.mark_operation_accepted(
                operation.operation_id,
                response={"providerAcceptedDelete": True},
                target_job_ids=("job-1",),
            )

            recovered = AutoscalerStateStore(store.path).reconcile_provider_inventory(
                []
            )

            self.assertEqual(len(recovered), 1)
            self.assertEqual(recovered[0].state, "recovered")
            self.assertEqual(recovered[0].job_ids, ("job-1",))
            self.assertEqual(
                store.get_operation(operation.operation_id).state, "settled"
            )

    def test_accepted_stop_stays_pending_while_target_is_running(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            operation = store.prepare_operation(
                intent_key="sandbox:job-1:drain-1",
                kind="stop",
                deployment_id="prod-a",
                role="sandbox",
                request={"type": "bulk", "items": [{"id": "job-1"}]},
                target_job_ids=("job-1",),
            )
            store.begin_provider_call(operation.operation_id)
            store.mark_operation_accepted(
                operation.operation_id,
                response={"providerAcceptedDelete": True},
                target_job_ids=("job-1",),
            )

            recovered = store.reconcile_provider_inventory(
                [provider_job(operation.operation_id, "job-1")]
            )

            self.assertEqual(recovered, [])
            self.assertEqual(
                store.get_operation(operation.operation_id).state, "accepted"
            )

    def test_slot_incarnation_does_not_scan_or_reuse_terminal_operation(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            first_key = store.allocate_operation_intent_key(
                deployment_id="prod-a", kind="create", base_key="sandbox:seed"
            )
            operation = store.prepare_operation(
                intent_key=first_key,
                kind="create",
                deployment_id="prod-a",
                role="sandbox",
                request=create_request(first_key),
            )
            store.begin_provider_call(operation.operation_id)
            store.mark_operation_accepted(
                operation.operation_id,
                response={"responses": [{"id": "job-1"}]},
                target_job_ids=("job-1",),
            )
            store.reconcile_provider_inventory(
                [provider_job(operation.operation_id, "job-1")]
            )

            second_key = store.allocate_operation_intent_key(
                deployment_id="prod-a", kind="create", base_key="sandbox:seed"
            )
            self.assertEqual(second_key, "sandbox:seed#2")
            self.assertEqual(store.compact_terminal_history(keep=0), 1)
            self.assertEqual(store.list_operations(), [])

    def test_stuck_start_sightings_track_unbroken_runs_per_deployment(self) -> None:
        with TemporaryDirectory() as raw_dir:
            store = self._store(raw_dir)
            a, b = ("j1", "a", 1, "op-a"), ("j1", "b", 1, "op-b")
            store.track_stuck_starts(deployment_id="d", keys=[a, b], now=NOW)
            later = store.track_stuck_starts(
                deployment_id="d", keys=[a], now=NOW + timedelta(minutes=10)
            )
            self.assertEqual(set(later), {a})
            self.assertEqual(int(later[a].timestamp()), int(NOW.timestamp()))

            back = store.track_stuck_starts(
                deployment_id="d", keys=[a, b], now=NOW + timedelta(minutes=30)
            )
            self.assertEqual(int(back[a].timestamp()), int(NOW.timestamp()))
            self.assertEqual(
                int(back[b].timestamp()),
                int((NOW + timedelta(minutes=30)).timestamp()),
            )
            other = store.track_stuck_starts(deployment_id="two", keys=[a], now=NOW + timedelta(hours=1))
            self.assertEqual(int(other[a].timestamp()), int((NOW + timedelta(hours=1)).timestamp()))


if __name__ == "__main__":
    unittest.main()
