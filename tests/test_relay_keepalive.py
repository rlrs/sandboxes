import asyncio
import unittest

from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse
import httpx

from sandboxes.model_relay import (
    AGENT_LIFECYCLE_METADATA_KEY, MANAGED_AGENT_LIFECYCLE, RelayWorkerResponse, create_model_relay_app,
)
from sandboxes.relay_lifecycle import RelayLifecycleDispatcher
from tests.postgres_fixture import postgres_database
from tests.support import uvicorn_test_server

TEST_TIER = "contract"


class RelayKeepaliveTests(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_interrupts_a_stalled_wake_and_leaves_delivery_pending(self):
        gateway = FastAPI()
        started = asyncio.Event()
        disconnected = asyncio.Event()

        @gateway.post("/v1/sandboxes/s1/wake")
        async def hold_wake(request: Request):
            await request.body()
            started.set()
            if (await request.receive())["type"] == "http.disconnect":
                disconnected.set()

        async with postgres_database() as database, uvicorn_test_server(gateway) as (base, _):
            dispatcher = RelayLifecycleDispatcher(base, "token")
            relay = create_model_relay_app(
                postgres_store=database, result_notifier=dispatcher.notify,
                stop_wakes=dispatcher.stop, on_shutdown=dispatcher.close,
            )
            async with asyncio.timeout(5), uvicorn_test_server(relay):
                state = relay.state.relay_state
                reg = await state.register_rollout("job", {
                    "sandbox_id": "s1", "sandbox_generation": 1,
                    AGENT_LIFECYCLE_METADATA_KEY: MANAGED_AGENT_LIFECYCLE,
                })
                token = reg["registration_token"]
                req = await state.enqueue(rollout_id="job", endpoint="/test", body={}, headers={})
                [lease] = await state.poll(rollout_id="job", registration_token=token, timeout_seconds=1)
                await state.respond(request_id=req.request_id, registration_token=token, lease_id=lease.lease_id,
                                    response=RelayWorkerResponse(200, b"answer"), defer_delivery=True)
                await started.wait()
            await asyncio.wait_for(disconnected.wait(), 2)
            async with database.fresh().pool as pool, pool.connection() as conn:
                row = await (await conn.execute(
                    "SELECT delivery_pending FROM relay_requests WHERE request_id=%s", (req.request_id,),
                )).fetchone()
                self.assertTrue(row["delivery_pending"])

    async def test_shutdown_detaches_all_callers_before_closing_postgres(self):
        async with postgres_database() as database, httpx.AsyncClient(timeout=20, trust_env=False) as client:
            # More callers than connections so detach transactions must queue.
            app = create_model_relay_app(postgres_store=database.fresh(max_connections=1))
            async with asyncio.timeout(15), asyncio.TaskGroup() as group, uvicorn_test_server(app) as (base, _):
                registration = await client.post(f"{base}/v1/relay/rollouts", json={"rollout_id": "job"})
                token = registration.json()["rollout"]["registration_token"]
                callers = [group.create_task(client.get(f"{base}/tunnels/job/{i}")) for i in range(8)]
                leases = []
                while len(leases) < len(callers):
                    poll = await client.get(f"{base}/worker/poll", params={
                        "rollout_id": "job", "registration_token": token, "timeout_seconds": 3, "limit": 8,
                    })
                    leases.extend(poll.json()["requests"])
                # Restart while the worker still holds every inference lease.

            self.assertEqual({caller.result().status_code for caller in callers}, {503})
            replacement = create_model_relay_app(postgres_store=database)
            async with uvicorn_test_server(replacement) as (base, _):
                for lease in leases:
                    completed = await client.post(f"{base}/worker/respond", json={
                        "registration_token": token, "request_id": lease["request_id"],
                        "lease_id": lease["lease_id"], "body": {"encoding": "json", "value": lease["endpoint"]},
                    })
                    self.assertEqual(completed.status_code, 200)
                for i in range(len(callers)):
                    retry = await client.get(f"{base}/tunnels/job/{i}", timeout=3)
                    self.assertEqual(retry.json(), f"/{i}")

    async def test_idle_connections_close_without_interrupting_active_requests(self):
        async with postgres_database() as database:
            app = create_model_relay_app(
                sandbox_bearer_token="sandbox-token",
                worker_bearer_token="worker-token",
                postgres_store=database,
            )
            started = asyncio.Event()
            release = asyncio.Event()

            @app.get("/held")
            async def held_request():
                started.set()
                await release.wait()
                return PlainTextResponse("complete")

            writer = None
            async with uvicorn_test_server(app) as (base_url, port):
                try:
                    async with httpx.AsyncClient(timeout=30.0) as client:
                        active = asyncio.create_task(client.get(f"{base_url}/held"))
                        await asyncio.wait_for(started.wait(), 2)
                        reader, writer = await asyncio.open_connection("127.0.0.1", port)
                        writer.write(
                            b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n"
                        )
                        await writer.drain()
                        headers = await asyncio.wait_for(
                            reader.readuntil(b"\r\n\r\n"), 2
                        )
                        self.assertIn(b"200 OK", headers)
                        length = next(
                            int(line.split(b":", 1)[1])
                            for line in headers.split(b"\r\n")
                            if line.lower().startswith(b"content-length:")
                        )
                        await reader.readexactly(length)
                        self.assertEqual(await asyncio.wait_for(reader.read(), 7), b"")
                        self.assertFalse(
                            active.done(), "active requests must outlive idle expiry"
                        )
                        release.set()
                        response = await asyncio.wait_for(active, 2)
                        self.assertEqual(response.text, "complete")
                finally:
                    release.set()
                    if writer is not None:
                        writer.close()
                        await writer.wait_closed()
