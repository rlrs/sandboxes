"""Unit tests for gateway node RPC TCP connect timeout retries."""

from __future__ import annotations

import asyncio
import unittest

import httpx

from sandboxes.gateway.node_rpc import DEFAULT_MAX_PROXY_ERROR_BYTES, async_proxy

TEST_TIER = "unit"


class NodeRpcConnectRetryTests(unittest.TestCase):
    def test_downloads_stream_success_but_bound_worker_errors(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/file":
                return httpx.Response(200, stream=httpx.ByteStream(b"file bytes"))
            return httpx.Response(503, stream=httpx.ByteStream(b"x" * (DEFAULT_MAX_PROXY_ERROR_BYTES + 1)))

        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                options = dict(method="GET", headers={}, stream=True, response_limit=1)
                download = await async_proxy(client, url="http://worker/file", **options)
                self.assertEqual(await download.aread(), b"file bytes")
                error = await async_proxy(client, url="http://worker/error", **options)
                self.assertEqual(error.status, 502)
                self.assertEqual(error.json()["max_bytes"], DEFAULT_MAX_PROXY_ERROR_BYTES)

        asyncio.run(run())

    def test_async_proxy_retries_connect_timeout_and_succeeds(self):
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise httpx.ConnectTimeout("simulated 5-tuple blackhole")
            return httpx.Response(200, json={"ok": True, "attempts": attempts})

        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                return await async_proxy(
                    client,
                    method="POST",
                    url="http://10.42.0.4:8090/v1/sandboxes/sb-1/exec",
                    headers={"Content-Type": "application/json"},
                    body=b'{"command":["true"]}',
                )

        response = asyncio.run(run())
        self.assertEqual(response.status, 200)
        self.assertEqual(response.json(), {"ok": True, "attempts": 3})

    def test_async_proxy_does_not_retry_read_timeout(self):
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            raise httpx.ReadTimeout("slow worker after request sent")

        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                return await async_proxy(
                    client,
                    method="POST",
                    url="http://10.42.0.4:8090/v1/sandboxes/sb-1/exec",
                    headers={"Content-Type": "application/json"},
                    body=b'{"command":["true"]}',
                )

        response = asyncio.run(run())
        self.assertEqual(response.status, 504)
        self.assertEqual(response.json().get("code"), "node_request_timeout")
        self.assertEqual(attempts, 1)


if __name__ == "__main__":
    unittest.main()
