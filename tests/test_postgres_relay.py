"""Run against real PostgreSQL on Linux; HTTP tests use the production app."""

from contextlib import AsyncExitStack, asynccontextmanager
import asyncio
import os
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
from hypothesis import given, strategies as st

from tests.support import uvicorn_test_server, wait_until_async
from sandboxes import model_relay as api
from sandboxes.shared_control import relay
from sandboxes.shared_control.model import cancel_until_done

TEST_TIER = "contract"

DSN = os.environ.get("UCLOUD_TEST_POSTGRES_DSN")
if DSN:
    import psycopg
    from psycopg import sql
    from psycopg_pool import PoolTimeout
    from sandboxes.shared_control.database import PostgresDatabase
    from sandboxes.shared_control.model import DatabaseAdmissionUnavailable
    from sandboxes.shared_control.relay import (
        PostgresRelayState,
        RESPONSE_RESERVATION,
    )


class LifecycleRenewalTests(unittest.TestCase):
    @given(st.floats(min_value=0.001, max_value=7 * 86400))
    def test_renewal_outpaces_lease_expiry(self, lease):
        interval, extension = relay.lifecycle_renewal(lease)
        # Each pass grants a full lease again, as the claim did.
        self.assertEqual(extension, lease)
        # A claim taken just after a pass is first renewed one interval later.
        # If that pass fails, the next still lands before the claim lapses,
        # with a quarter of the lease to spare for its own stall (event-loop
        # delay, a slow commit). Otherwise a peer, or the owner's own claim
        # loop, would wake again a delivery whose wake is still running.
        self.assertGreater(interval, 0)
        self.assertLess(2 * interval + lease / 4, extension)


@unittest.skipUnless(DSN, "requires real PostgreSQL")
class PostgresRelayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.schema = "ucloud_shared_relay_" + uuid4().hex
        self.states = []
        self.exit_stack = AsyncExitStack()
        admin = PostgresDatabase(DSN, "test", schema=self.schema)
        await admin.open()
        await admin.migrate()
        await admin.close()
        self.state = await self.new_state()
        self.reg = await self.state.register_rollout("agent")
        self.token = self.reg["registration_token"]

    async def new_state(self, **kwargs):
        store = PostgresDatabase(
            DSN,
            getattr(self, "deployment", "test"),
            schema=self.schema,
            max_connections=4,
        )
        state = PostgresRelayState(store, **kwargs)
        await state.open()
        self.states.append(state)
        return state

    async def asyncTearDown(self):
        await self.exit_stack.aclose()
        for state in self.states:
            await state.aclose()
        async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as conn:
            await conn.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema))
            )

    async def enqueue(self, state=None, **kwargs):
        return await (state or self.state).enqueue(
            rollout_id="agent",
            endpoint="/v1/responses",
            body={"hello": 1},
            headers={},
            **kwargs,
        )

    async def poll(self, state=None, **kwargs):
        return await (state or self.state).poll(
            rollout_id="agent",
            registration_token=self.token,
            timeout_seconds=kwargs.pop("timeout_seconds", 0.1),
            **kwargs,
        )

    async def respond(self, req, state=None, **kwargs):
        return await (state or self.state).respond(
            request_id=req.request_id,
            registration_token=self.token,
            lease_id=req.lease_id,
            response=api.RelayWorkerResponse(200, b"answer"),
            **kwargs,
        )

    async def test_lifecycle_dispatch_uses_configured_exporter(self):
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
        from sandboxes.telemetry import Telemetry
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        telemetry = Telemetry.disabled("relay-test")
        telemetry.tracer = provider.get_tracer("relay-test")
        async def wake(_request):
            with telemetry.span("test.worker.wake"):
                return "epoch"
        try:
            state = await self.bound_state(result_notifier=wake, telemetry=telemetry)
            request = await self.enqueue(state)
            (leased,) = await self.poll(state)
            await self.respond(leased, state, defer_delivery=True)
            await state.wait_for_response(request, timeout_seconds=2)
            spans = exporter.get_finished_spans()
            dispatch = next(s for s in spans if s.name == "relay.lifecycle.dispatch"
                            and s.attributes["relay.lifecycle.action"] == "wake")
            child = next(s for s in spans if s.name == "test.worker.wake")
            transport = next(s for s in spans if s.name == "relay.lifecycle.wake.http")
            self.assertEqual(transport.parent.span_id, dispatch.context.span_id)
            self.assertEqual(child.parent.span_id, transport.context.span_id)
            self.assertIn("relay.lifecycle.response_age_seconds", dispatch.attributes)
            self.assertIn("relay.lifecycle.due_wait_seconds", dispatch.attributes)
        finally:
            provider.shutdown()

    async def seed_renewal_claims(self, count):
        async with self.state.store.transaction("seed_claims") as conn:
            await conn.execute(
                """INSERT INTO relay_requests
                (deployment_id,request_id,rollout_id,registration_token,endpoint,method,
                created_at,expires_at,payload_bytes,reserved_bytes,state,request_digest,
                reattachable,delivery_pending)
                SELECT %s,'renew-'||i,'agent',%s,'/test','POST',0,1e12,0,0,'completed','digest',false,true
                FROM generate_series(1,%s) i""",
                (self.state.deployment, self.token, count),
            )
            rows = await (await conn.execute(
                """INSERT INTO relay_lifecycle
                (deployment_id,request_id,action,claim_token,claim_until,attempts)
                SELECT deployment_id,request_id,'wake',gen_random_uuid(),clock_timestamp()+interval '30 seconds',1
                FROM relay_requests WHERE request_id LIKE 'renew-%%'
                RETURNING request_id,action,claim_token,claim_until""",
            )).fetchall()
        self.state._active_claims.update({r["request_id"]: r["claim_token"] for r in rows})
        return rows

    async def test_stats_separate_due_deferred_and_claimed_work(self):
        await self.seed_renewal_claims(4)
        async with self.state.store.transaction("arrange_queue_states") as conn:
            await conn.execute("""UPDATE relay_lifecycle SET claim_token=NULL,claim_until=NULL,
                next_attempt_at=clock_timestamp()-interval '10 seconds', last_error='TimeoutError'
                WHERE request_id='renew-1'""")
            await conn.execute("""UPDATE relay_lifecycle SET claim_token=NULL,claim_until=NULL,
                next_attempt_at=clock_timestamp()+interval '30 seconds'
                WHERE request_id='renew-2'""")
            await conn.execute("""UPDATE relay_lifecycle SET claim_until=clock_timestamp()-interval '1 second',
                next_attempt_at=clock_timestamp()-interval '5 seconds'
                WHERE request_id='renew-3'""")
        lifecycle = (await self.state.stats())["lifecycle"]
        self.assertEqual(len(lifecycle), 1)
        row = lifecycle[0]
        self.assertEqual((row['n'], row['due'], row['deferred'], row['claimed']), (4, 2, 1, 1))
        self.assertEqual(row['retrying_after_error'], 1)
        self.assertGreaterEqual(row['oldest_due_seconds'], 10)
        self.assertLess(row['oldest_due_seconds'], 12)

    async def wake_claim(self, state, request):
        async with state.store.transaction("test_wake_claim") as conn:
            return await (await conn.execute(
                "SELECT claim_token,claim_until,attempts,done FROM relay_lifecycle "
                "WHERE deployment_id=%s AND request_id=%s AND action='wake'",
                (state.deployment, request.request_id),
            )).fetchone()

    async def held_wake(self, **kwargs):
        """A deferred delivery whose wake notifier is running until release is set."""
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []

        async def wake(req):
            seen.append(req.request_id)
            entered.set()
            await release.wait()

        state = await self.bound_state(result_notifier=wake, **kwargs)
        request = await self.enqueue(state)
        (leased,) = await self.poll(state)
        await self.respond(leased, state, defer_delivery=True)
        await asyncio.wait_for(entered.wait(), 2)
        return state, request, wake, release, seen

    async def test_batch_loop_renews_a_running_wake_claim_and_clears_it_on_return(self):
        # One dispatch slot and no peer: nothing can claim this wake again,
        # so the result does not depend on renewal beating lease expiry
        # (LifecycleRenewalTests covers that schedule).
        state, request, _, release, seen = await self.held_wake(
            lifecycle_lease_seconds=0.3, lifecycle_concurrency=1)
        claimed = await self.wake_claim(state, request)

        async def renewed():
            row = await self.wake_claim(state, request)
            return row["claim_until"] > claimed["claim_until"] and row

        row = await wait_until_async(renewed)
        self.assertEqual((row["claim_token"], row["attempts"], row["done"]),
                         (claimed["claim_token"], 1, False))
        release.set()
        self.assertEqual((await state.wait_for_response(request, timeout_seconds=2)).body, b"answer")
        self.assertEqual(seen, [request.request_id])
        row = await self.wake_claim(state, request)
        self.assertEqual((row["claim_token"], row["attempts"], row["done"]), (None, 1, True))

    async def test_peer_leaves_a_wake_with_a_live_claim_to_its_owner(self):
        # The default 30 s lease cannot lapse while this test runs.
        state, request, wake, release, seen = await self.held_wake()
        claimed = await self.wake_claim(state, request)
        peer = await self.new_state(result_notifier=wake)

        async def peer_claim_pass_finished():
            counters = (await peer.stats())["counters"]
            finished = (counters.get("lifecycle_wake_claim_empty", 0)
                        + counters.get("lifecycle_wake_claim_rows", 0))
            return finished and counters

        counters = await wait_until_async(peer_claim_pass_finished)
        self.assertEqual(counters.get("lifecycle_wake_claim_rows", 0), 0)
        row = await self.wake_claim(peer, request)
        self.assertEqual((row["claim_token"], row["attempts"]), (claimed["claim_token"], 1))
        self.assertEqual((await peer.stats())["delivery_pending"], 1)
        release.set()
        self.assertEqual((await peer.wait_for_response(request, timeout_seconds=2)).body, b"answer")
        self.assertEqual(seen, [request.request_id])

    async def test_terminal_node_loss_retires_pending_and_leased_callers(self):
        state = await self.bound_state()
        first = await self.enqueue(state)
        (leased,) = await self.poll(state)
        second = await self.enqueue(state)
        await state.reconcile_unavailable_callers({("s1", 1): "node_lost"})
        for request in (first, second):
            response = await state.wait_for_response(request, timeout_seconds=1)
            self.assertEqual(response.status, 410)
        with self.assertRaises(api.RelayHttpError) as caught:
            await self.respond(leased, state)
        self.assertEqual(caught.exception.status_code, 409)
        self.assertEqual(await state.pending_caller_incarnations(), set())

    async def test_registration_metadata_rejects_aliases_and_generation_coercion(self):
        invalid = [{"sandboxId": "s", "sandboxGeneration": 1},
                   {"sandbox_id": "s"}, {"sandbox_generation": 1}]
        invalid += [{"sandbox_id": "s", "sandbox_generation": value,
                     api.AGENT_LIFECYCLE_METADATA_KEY: api.MANAGED_AGENT_LIFECYCLE}
                    for value in (True, 1.0, "1", 0, -1)]
        for metadata in invalid:
            with self.subTest(metadata=metadata):
                with self.assertRaises(api.RelayHttpError) as caught:
                    await self.state.register_rollout("invalid", metadata)
                self.assertEqual(caught.exception.status_code, 400)
        self.assertEqual([row["rollout_id"] for row in await self.state.list_rollouts()], ["agent"])

    async def test_pending_delivery_cannot_expire_from_retention_gc(self):
        wake = asyncio.Event()
        async def hold_wake(_request):
            await wake.wait()
        state = await self.bound_state(result_notifier=hold_wake,
                                       completed_request_retention_seconds=0.001)
        request = await self.enqueue(state)
        (leased,) = await self.poll(state)
        await self.respond(leased, state, defer_delivery=True)
        async with state.store.transaction("test_age_completed") as conn:
            await conn.execute("UPDATE relay_requests SET completed_at=completed_at-3600 WHERE deployment_id=%s AND request_id=%s", (state.deployment, request.request_id))
        await state.maintain()
        self.assertEqual((await state.stats())["delivery_pending"], 1)
        self.assertGreater((await state.stats())["reserved_storage_bytes"], 0)
        # The delivered wake releases the response; only then is it reclaimed.
        wake.set()
        self.assertEqual((await state.wait_for_response(request, timeout_seconds=2)).body, b"answer")
        async def reclaimed():
            await state.maintain()
            return not (await state.stats())["reserved_storage_bytes"]
        await wait_until_async(reclaimed, timeout=2)

    async def test_live_migration_creates_only_relay_tables_and_status_is_read_only(self):
        from pathlib import Path
        from types import SimpleNamespace
        from sandboxes.shared_control.__main__ import run

        async with self.state.store.transaction("test_live_tables") as conn:
            rows = await (await conn.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname=%s", (self.schema,),
            )).fetchall()
        self.assertTrue(rows)
        self.assertTrue(all(row["tablename"].startswith("relay_") for row in rows))
        args = SimpleNamespace(
            command="status", dsn_file=Path("/unused-test-dsn"),
            deployment_id="not-running", schema=self.schema,
        )
        with patch("sandboxes.shared_control.credentials.read_private_dsn", return_value=DSN):
            status = await run(args)
        self.assertEqual(status["authority"], "relay")
        self.assertEqual(status["inflight"], 0)
        self.assertEqual(status["reserved_storage_bytes"], 0)
        async with self.state.store.transaction("test_status_no_write") as conn:
            row = await (await conn.execute(
                "SELECT count(*) AS n FROM relay_runtime_config WHERE deployment_id='not-running'",
            )).fetchone()
        self.assertEqual(row["n"], 0)

    async def test_ready_wait_does_not_swallow_concurrent_cancellation(self):
        from sandboxes.shared_control.relay import _wait_cancellable

        future = asyncio.get_running_loop().create_future()
        waiter = asyncio.create_task(_wait_cancellable(future, 5))
        await asyncio.sleep(0)  # Enter the wait before both events become ready.
        future.set_result("ready")
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter

    async def test_shutdown_does_not_restart_after_dependency_consumes_cancellation(self):
        from contextlib import asynccontextmanager

        entered = asyncio.Event()
        state = self.state
        transaction = state.store.transaction

        class Connection:
            async def execute(self, *args):
                return None

        @asynccontextmanager
        async def consumes_cancellation(operation):
            if operation != "relay_notify":
                async with transaction(operation) as conn:
                    yield conn
                return
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                pass  # Reproduce a dependency's ready/timeout cancellation race.
            yield Connection()

        with patch.object(state.store, "transaction", consumes_cancellation):
            state.notifier.publish("k")
            await asyncio.wait_for(entered.wait(), 2)
            await asyncio.wait_for(state.aclose(), 2)
        self.states.remove(state)
        self.assertFalse(state.notifier.running)
        self.assertTrue(all(task.done() for task in state._tasks))

    async def test_poll_commits_worker_heartbeat_and_batch_leases_together(self):
        requests = [await self.enqueue(idempotency_key=str(i)) for i in range(8)]
        samples = []
        self.state.store.observe = samples.append
        leased = await self.poll(limit=8, worker_id="worker")
        self.assertEqual([r.request_id for r in leased], [r.request_id for r in requests])
        self.assertEqual(len({r.lease_id for r in leased}), 8)
        self.assertTrue(all(len(r.lease_id) == 32 and r.delivery_count == 1 for r in leased))
        self.assertTrue(all(r.body == api._encoded_body({"hello": 1}) and r.leased_by == "worker" for r in leased))
        operations = [s.operation for s in samples]
        self.assertEqual(operations.count("relay_claim_inference"), 1)
        self.assertNotIn("relay_worker", operations)
        async with self.state.store.transaction("test_heartbeat") as conn:
            row = await (await conn.execute(
                "SELECT * FROM relay_workers WHERE rollout_id='agent' AND worker_id='worker'",
            )).fetchone()
        self.assertEqual(row["registration_token"], self.token)
        self.assertLessEqual(row["last_seen_at"], leased[0].delivered_at)

    async def test_poll_heartbeat_refresh_uses_existing_retention_and_lease_lifetimes(self):
        async def last_seen():
            async with self.state.store.transaction('test_time') as conn:
                row = await (await conn.execute(
                    "SELECT last_seen_at FROM relay_workers WHERE worker_id='idle'")).fetchone()
            return row['last_seen_at']

        for retention, lease in ((3600, 0.15), (0.15, 600)):
            with self.subTest(retention=retention, lease=lease):
                self.state.worker_retention = retention
                await self.poll(worker_id='idle', timeout_seconds=0, lease_seconds=lease)
                before = await last_seen()
                # An outstanding long poll refreshes on the shorter lifetime
                # even without notifications; the longer one is ten minutes or more.
                long_poll = asyncio.create_task(
                    self.poll(worker_id='idle', timeout_seconds=60, lease_seconds=lease))

                async def refreshed():
                    seen = await last_seen()
                    return seen > before and seen

                try:
                    after = await wait_until_async(refreshed)
                finally:
                    await cancel_until_done(long_poll)
                # An explicit heartbeat is never coalesced or metadata-delayed.
                explicit = await self.state.record_worker_heartbeat(rollout_id='agent',
                    registration_token=self.token, worker_id='idle', metadata={'ready': True})
                self.assertGreater(explicit['last_seen_at'], after)
                self.assertEqual(explicit['metadata'], {'ready': True})

    async def test_poll_with_stale_registration_does_not_write_worker_heartbeat(self):
        await self.enqueue()
        await self.state.register_rollout("agent")
        with self.assertRaises(api.RelayHttpError) as caught:
            await self.poll(worker_id="stale-worker")
        self.assertEqual(caught.exception.status_code, 409)
        async with self.state.store.transaction("test_no_stale_heartbeat") as conn:
            count = await (await conn.execute(
                "SELECT count(*) AS n FROM relay_workers WHERE worker_id='stale-worker'",
            )).fetchone()
        self.assertEqual(count["n"], 0)

    async def test_implicit_calls_remain_distinct_until_disconnect(self):
        first = await self.enqueue(
            idempotency_key="implicit", defer_idempotency_until_disconnect=True
        )
        second = await self.enqueue(
            idempotency_key="implicit", defer_idempotency_until_disconnect=True
        )
        self.assertNotEqual(first.request_id, second.request_id)
        await self.state.mark_caller_detached(first.request_id)
        replay = await self.enqueue(
            idempotency_key="implicit", defer_idempotency_until_disconnect=True
        )
        self.assertEqual(first.request_id, replay.request_id)
        await self.state.mark_caller_detached(second.request_id)

    async def test_storage_budget_is_admission_only_and_completed_result_survives(self):
        state = await self.new_state(storage_budget_bytes=RESPONSE_RESERVATION + 1000)
        await self.enqueue(state)
        with self.assertRaises(api.RelayHttpError) as caught:
            await self.enqueue(state)
        self.assertEqual(caught.exception.status_code, 429)
        (req,) = await self.poll(state)
        await self.respond(req, state)
        self.assertEqual(
            (await state.wait_for_response(req, timeout_seconds=1)).body, b"answer"
        )

    async def test_wake_release_and_delivery_progress_while_shared_pool_is_saturated(self):
        saturated = asyncio.Event()

        async def wake(_request):
            # Complete only once polls/enqueues hold every shared connection.
            await saturated.wait()

        state = await self.bound_state(result_notifier=wake)
        request = await self.enqueue(state)
        (leased,) = await self.poll(state)
        waiter = asyncio.create_task(state.wait_for_response(request, timeout_seconds=5))
        await self.respond(leased, state, defer_delivery=True)
        release, entered = asyncio.Event(), []

        async def occupy():
            async with state.store.transaction("occupy_shared_pool"):
                entered.append(True)
                await release.wait()

        occupants = [asyncio.create_task(occupy()) for _ in range(state.store.pool.max_size)]
        async def wait_until_saturated():
            while len(entered) < state.store.pool.max_size:
                await asyncio.sleep(0.005)

        try:
            await asyncio.wait_for(wait_until_saturated(), 2)
            saturated.set()
            response = await asyncio.wait_for(asyncio.shield(waiter), 3)
            self.assertEqual(response.body, b"answer")
        finally:
            release.set()
            await asyncio.gather(*occupants, return_exceptions=True)
            await cancel_until_done(waiter)

    async def test_a_local_wait_wakes_only_without_an_acknowledgment(self):
        notified = []

        async def notify(request):
            notified.append(request.request_id)
            return "epoch"
        state = await self.bound_state(result_notifier=notify)

        async def rows(request):
            async with state.store.transaction("test") as conn:
                return await (await conn.execute(
                    "SELECT action,done,next_attempt_at-clock_timestamp() AS due FROM relay_lifecycle "
                    "WHERE request_id=%s ORDER BY action", (request.request_id,))).fetchall()
        ingress = await self.enqueue(state)
        self.assertFalse(ingress.local_wait)
        self.assertEqual(await rows(ingress), [])
        local = await self.enqueue(state, local_wait=True, idempotency_key="call-1")
        self.assertTrue(local.local_wait)
        self.assertEqual(await rows(local), [])
        leased = []
        while not any(item.request_id == local.request_id for item in leased):
            leased = await self.poll(state)
        await self.respond(next(item for item in leased if item.request_id == local.request_id), state,
                           defer_delivery=True)
        # Delivered at once, with a wake held back for the guest's acknowledgment.
        self.assertEqual((await state.wait_for_response(local, timeout_seconds=2)).body, b"answer")
        (wake,) = await rows(local)
        self.assertEqual((wake["action"], wake["done"]), ("wake", False))
        self.assertGreater(wake["due"].total_seconds(), relay.LOCAL_WAKE_GRACE - 1)
        await state.confirm_local_delivery(local.request_id)
        self.assertEqual([(row["action"], row["done"]) for row in await rows(local)], [("wake", True)])
        self.assertNotIn(local.request_id, notified)

    async def test_an_unacknowledged_local_answer_is_reattachable(self):
        state = await self.bound_state(result_notifier=AsyncMock(return_value="epoch"))
        local = await self.enqueue(state, local_wait=True, idempotency_key="auto/x",
                                   defer_idempotency_until_disconnect=True)
        (leased,) = await self.poll(state)
        await self.respond(leased, state, defer_delivery=True)
        await state.mark_caller_detached(local.request_id)  # No acknowledgment by the grace.
        again = await self.enqueue(state, local_wait=True, idempotency_key="auto/x",
                                   defer_idempotency_until_disconnect=True)
        self.assertEqual((again.request_id, again.completed_response.body), (local.request_id, b"answer"))

    async def test_acknowledgment_is_every_written_byte_acked(self):
        accepted = asyncio.Queue()

        async def accept(reader, writer):
            await accepted.put((reader, writer))
        server = await asyncio.start_server(accept, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        async def pair():
            client = await asyncio.open_connection("127.0.0.1", port)
            return client, await asyncio.wait_for(accepted.get(), 5)
        (_reader, writer), (_peer_reader, peer) = await pair()
        probe = api._ack_probe(peer.transport)
        peer.write(b"x" * 100_000)  # The client's kernel acknowledges it unread.
        self.assertTrue(await api._acknowledged(probe, peer.transport, 2.0))
        with patch.object(api.fcntl, "ioctl", return_value=(17).to_bytes(4, "little")):
            self.assertFalse(await api._acknowledged(probe, peer.transport, 0.05))  # Still unacked.
        probe.close()
        self.assertFalse(await api._acknowledged(None, peer.transport, 0.05))
        writer.close()
        peer.close()
        # A guest that reads its answer and closes at once: the server's copy is
        # gone by the time it checks, the probe still sees the acknowledgment.
        (reader, writer), (_peer_reader, peer) = await pair()
        probe = api._ack_probe(peer.transport)
        peer.write(b"answer")
        await peer.drain()
        self.assertEqual(await reader.readexactly(6), b"answer")
        writer.close()
        await writer.wait_closed()
        peer.close()
        await peer.wait_closed()
        self.assertTrue(await api._acknowledged(probe, peer.transport, 1.0))
        probe.close()
        server.close()
        await server.wait_closed()

    async def bound_state(self, **kwargs):
        self.deployment = "bound"
        state = await self.new_state(**kwargs)
        self.reg = await state.register_rollout(
            "agent",
            {
                "sandbox_id": "s1",
                "sandbox_generation": 1,
                api.AGENT_LIFECYCLE_METADATA_KEY: api.MANAGED_AGENT_LIFECYCLE,
            },
        )
        self.token = self.reg["registration_token"]
        return state

    async def test_capacity_release_drains_wake_overflow(self):
        entered, release = asyncio.Queue(), asyncio.Queue()

        async def wake(request):
            await entered.put(request.request_id)
            await release.get()

        state = await self.bound_state(result_notifier=wake, lifecycle_concurrency=1)
        requests = [await self.enqueue(state) for _ in range(4)]
        for _ in requests:
            (leased,) = await self.poll(state)
            await self.respond(leased, state, defer_delivery=True)
        seen = []
        try:
            for _ in requests:
                seen.append(await asyncio.wait_for(entered.get(), 2))
                self.assertLessEqual(len(state._active), 1)
                await release.put(None)
            self.assertEqual(set(seen), {request.request_id for request in requests})
            self.assertEqual(len(seen), len(set(seen)))
            self.assertGreaterEqual(state._counters["lifecycle_wake_capacity_wakeups"], 3)
        finally:
            for _ in requests:
                await release.put(None)

    async def test_result_and_wake_commit_atomically_and_retry_without_client(self):
        attempts = 0

        async def wake(req):
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise OSError("temporary overload")
            return "epoch"

        state = await self.bound_state(result_notifier=wake)
        req = await self.enqueue(state)
        (leased,) = await self.poll(state, timeout_seconds=2)
        await self.respond(leased, state, defer_delivery=True)
        self.assertEqual(
            (await state.wait_for_response(req, timeout_seconds=5)).body, b"answer"
        )
        self.assertEqual(attempts, 3)
        self.assertEqual((await state.stats())["delivery_pending"], 0)

    async def test_commit_failure_rolls_back_both_result_and_intent(self):
        async def wake(req):
            return None

        state = await self.bound_state(result_notifier=wake)
        await self.enqueue(state)
        (req,) = await self.poll(state)
        async with state.store.transaction("inject") as conn:
            await conn.execute(
                "CREATE FUNCTION fail_wake() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$"
            )
            await conn.execute(
                "CREATE TRIGGER fail_wake BEFORE INSERT ON relay_lifecycle FOR EACH ROW EXECUTE FUNCTION fail_wake()"
            )
        with self.assertRaises(psycopg.errors.RaiseException):
            await self.respond(req, state, defer_delivery=True)
        async with state.store.transaction("inspect") as conn:
            self.assertEqual(
                (
                    await (
                        await conn.execute("SELECT count(*) AS n FROM relay_results")
                    ).fetchone()
                )["n"],
                0,
            )
        self.assertEqual((await state.stats())["inflight"], 1)

    async def test_process_replacement_recovers_uncertain_wake_same_identity(self):
        started = asyncio.Event()
        seen = []

        async def uncertain(req):
            seen.append(req.request_id)
            started.set()
            await asyncio.Event().wait()

        state = await self.bound_state(
            result_notifier=uncertain, lifecycle_lease_seconds=0.15
        )
        req = await self.enqueue(state)
        (leased,) = await self.poll(state)
        await self.respond(leased, state, defer_delivery=True)
        await asyncio.wait_for(started.wait(), 2)
        await state.aclose()
        self.states.remove(state)

        async def replay(req):
            seen.append(req.request_id)
            return None

        peer = await self.new_state(
            result_notifier=replay, lifecycle_lease_seconds=0.15
        )
        result = await peer.wait_for_response(req, timeout_seconds=3)
        self.assertEqual(result.body, b"answer")
        # The deliberately short lease can expire again on a busy host. Dispatch
        # is at least once: retries must preserve identity, not promise exactly
        # two network attempts under every scheduler/fsync delay.
        self.assertGreaterEqual(len(seen), 2)
        self.assertEqual(set(seen), {req.request_id})
        self.assertEqual((await peer.stats())["delivery_pending"], 0)

    async def test_no_pool_connection_held_during_wake(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def wake(req):
            entered.set()
            await release.wait()

        state = await self.bound_state(result_notifier=wake)
        req = await self.enqueue(state)
        (leased,) = await self.poll(state)
        await self.respond(leased, state, defer_delivery=True)
        await asyncio.wait_for(entered.wait(), 2)
        held = []
        try:
            for _ in range(4):
                held.append(await asyncio.wait_for(state.store.pool.getconn(), 1))
        finally:
            for conn in held:
                await state.store.pool.putconn(conn)
            release.set()
        await state.wait_for_response(req, timeout_seconds=2)

    async def test_gc_reclaims_reserved_space_without_losing_retained_response(self):
        state = await self.new_state(
            storage_budget_bytes=RESPONSE_RESERVATION + 1000,
            completed_request_retention_seconds=0.01,
        )
        await self.enqueue(state)
        (req,) = await self.poll(state)
        await self.respond(req, state)
        await state.maintain()
        self.assertLess((await state.stats())["reserved_storage_bytes"], 100000)
        await asyncio.sleep(0.02)
        await state.maintain()
        self.assertEqual((await state.stats())["reserved_storage_bytes"], 0)

    async def test_lost_notifications_still_deliver_committed_response(self):
        peer = await self.new_state()
        # Both listener and publisher can disappear without losing queue state.
        for state in (self.state, peer):
            await state.notifier.close()
        req = await self.enqueue()
        (leased,) = await self.poll(peer)
        waiting = asyncio.create_task(
            self.state.wait_for_response(req, timeout_seconds=2)
        )
        await asyncio.sleep(0.02)
        await self.respond(leased, peer)
        self.assertEqual((await waiting).body, b"answer")

    async def test_timeout_wakes_parked_caller_to_deliver_terminal_error(self):
        wake = asyncio.Event()

        async def notifier(request):
            wake.set()

        state = await self.bound_state(
            result_notifier=notifier, request_timeout_seconds=0.01
        )
        req = await self.enqueue(state)
        await asyncio.sleep(0.02)
        await state.maintain()
        await asyncio.wait_for(wake.wait(), 2)
        self.assertEqual(
            (await state.wait_for_response(req, timeout_seconds=2)).status, 504
        )

    async def test_mismatched_peer_lifecycle_configuration_is_rejected(self):
        async def wake(request):
            return None

        peer = PostgresRelayState(
            PostgresDatabase(DSN, "test", schema=self.schema), result_notifier=wake
        )
        with self.assertRaisesRegex(ValueError, "disagree"):
            await peer.open()

    async def test_reattach_reads_one_snapshot_while_peer_commits_result(self):
        peer = await self.new_state()
        original = await self.enqueue(idempotency_key="interleaved")
        (leased,) = await self.poll()
        test = self
        async with self.state.store.transaction("interleaved_reader") as conn:

            class InterleavedConnection:
                first = True

                async def execute(self, query, params):
                    cursor = await conn.execute(query, params)
                    if self.first:
                        self.first = False
                        # Real peer transaction commits after the first SELECT
                        # snapshot, before the reader consumes its result.
                        await test.respond(leased, peer)
                    return cursor

            reattached = await self.state._load(
                InterleavedConnection(), original.request_id
            )
        self.assertEqual(reattached.request_id, original.request_id)
        self.assertEqual(
            (await self.state.wait_for_response(reattached, timeout_seconds=2)).body,
            b"answer",
        )

    async def _start_app_client(self, app):
        base_url, _port = await self.exit_stack.enter_async_context(
            uvicorn_test_server(app)
        )
        return await self.exit_stack.enter_async_context(
            httpx.AsyncClient(base_url=base_url, timeout=30.0)
        )

    async def completion_client(self, wake, *, deployment="http-acceptance",
                                request_timeout_seconds=30):
        # The server's maintenance loop completes requests past their deadline
        # with a 504; a 1 s deadline let it win against a slow commit on a
        # loaded host, turning the worker's real completion into a 409.
        app = api.create_model_relay_app(
            postgres_store=PostgresDatabase(DSN, deployment, schema=self.schema),
            request_timeout_seconds=request_timeout_seconds,
            result_notifier=wake,
            worker_bearer_token="worker",
        )
        client = await self._start_app_client(app)
        return client, app.state.relay_state

    async def test_pool_exhaustion_is_predispatch_503_and_retry_commits_once(self):
        store = PostgresDatabase(
            DSN, "pool-admission", schema=self.schema,
            max_connections=1,
        )
        app = api.create_model_relay_app(
            postgres_store=store, worker_bearer_token="worker",
            maintenance_interval_seconds=60,
        )
        client = await self._start_app_client(app)
        state = app.state.relay_state
        # Exercise short acquisition failure after initialization, not a race
        # between a cold PostgreSQL connection and a 100 ms startup deadline.
        store.pool.timeout = 0.1
        request, payload = await self.completion_request(state)
        samples = []
        store.observe = samples.append
        async with store.pool.connection():
            with self.assertRaises(DatabaseAdmissionUnavailable):
                async with store.transaction("must_not_enter"):
                    self.fail("pool exhaustion entered transaction body")
            response = await client.get(
                "/worker/poll",
                params={
                    "rollout_id": "agent",
                    "registration_token": payload["registration_token"],
                    "timeout_seconds": "0",
                },
                headers={"Authorization": "Bearer worker"},
            )
            self.assertEqual(response.status_code, 503, response.text)
            self.assertTrue(response.json()["retryable"])
            response = await client.post(
                "/worker/respond",
                json=payload,
                headers={"Authorization": "Bearer worker"},
            )
            self.assertEqual(response.status_code, 503, response.text)
            self.assertEqual(response.json()["error_code"], "relay_database_busy")
            self.assertEqual(response.headers["Retry-After"], "1")
            response = await client.post(
                "/worker/renew",
                json=payload,
                headers={"Authorization": "Bearer worker"},
            )
            self.assertEqual(response.status_code, 503, response.text)
            self.assertEqual(response.headers["X-UCloud-Retryable"], "true")
            response = await client.request(
                "DELETE",
                "/v1/relay/rollouts/agent",
                json={"registration_token": payload["registration_token"]},
                headers={"Authorization": "Bearer worker"},
            )
            self.assertEqual(response.status_code, 503, response.text)
            self.assertEqual(response.json()["error_code"], "relay_database_busy")
        failed = [sample for sample in samples if not sample.succeeded]
        self.assertTrue(failed)
        self.assertTrue(all(sample.transaction_seconds == 0 for sample in failed))
        response = await client.post(
            "/worker/renew",
            json=payload,
            headers={"Authorization": "Bearer worker"},
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["request"]["lease_id"], payload["lease_id"])
        receipt = await self.post_completion(client, payload)
        self.assertTrue(receipt["committed"])
        self.assertFalse(receipt["duplicate"])
        duplicate = await self.post_completion(client, payload)
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual((await state.wait_for_response(request, timeout_seconds=2)).body,
                         b"accepted-once")
        for existed in (True, False):
            response = await client.request(
                "DELETE",
                "/v1/relay/rollouts/agent",
                json={"registration_token": payload["registration_token"]},
                headers={"Authorization": "Bearer worker"},
            )
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["existed"], existed)

    async def test_later_model_transaction_admission_does_not_claim_safe_http_retry(self):
        client, state = await self.completion_client(None)
        await state.register_rollout("model-caller")
        with patch.object(state, "wait_for_response", AsyncMock(side_effect=asyncio.TimeoutError)), \
             patch.object(state, "cancel_request", AsyncMock(side_effect=DatabaseAdmissionUnavailable)):
            response = await client.post(
                "/rollouts/model-caller/v1/responses", json={"model": "test"}
            )
            self.assertEqual(response.status_code, 500)
            self.assertNotIn("X-UCloud-Retryable", response.headers)
            self.assertNotIn("relay_database_busy", response.text)
        # The enqueue already committed; retrying this entire model call cannot
        # be justified by the later cancellation transaction failing admission.
        self.assertEqual((await state.stats())["pending"], {"model-caller": 1})

    async def test_acquired_transaction_timeout_is_never_admission_failure(self):
        store = self.state.store
        original = store.pool.connection
        for phase in ("BEGIN", "body", "COMMIT"):
            with self.subTest(phase=phase):
                @asynccontextmanager
                async def connection():
                    async with original() as actual:
                        class Connection:
                            async def execute(self, statement, *args):
                                result = await actual.execute(statement, *args)
                                if statement == phase:
                                    # COMMIT deliberately succeeds before its
                                    # acknowledgement is lost: never safe to
                                    # classify as a transaction not yet started.
                                    raise PoolTimeout("injected after acquisition")
                                return result

                            async def close(self):
                                await actual.close()
                        yield Connection()
                with patch.object(store.pool, "connection", connection):
                    with self.assertRaises(PoolTimeout):
                        async with store.transaction("ambiguous"):
                            if phase == "body":
                                raise PoolTimeout("injected in body")

    async def completion_request(self, state):
        reg = await state.register_rollout(
            "agent",
            {
                "sandbox_id": "s1",
                "sandbox_generation": 1,
                api.AGENT_LIFECYCLE_METADATA_KEY: api.MANAGED_AGENT_LIFECYCLE,
            },
        )
        request = await self.enqueue(state)
        (leased,) = await state.poll(
            rollout_id="agent",
            registration_token=reg["registration_token"],
            timeout_seconds=0,
        )
        return request, {
            "request_id": request.request_id,
            "registration_token": reg["registration_token"],
            "lease_id": leased.lease_id,
            "body": api._encoded_body(b"accepted-once"),
        }

    async def post_completion(self, client, payload, *, path="/worker/respond"):
        response = await client.post(
            path, json=payload, headers={"Authorization": "Bearer worker"}
        )
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

