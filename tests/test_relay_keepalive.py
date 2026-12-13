import asyncio
import unittest

from fastapi.responses import PlainTextResponse
import httpx

from sandboxes.model_relay import create_model_relay_app
from tests.postgres_fixture import postgres_database
from tests.support import uvicorn_test_server

TEST_TIER = "contract"


class RelayKeepaliveTests(unittest.IsolatedAsyncioTestCase):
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
