"""Unit tests for gateway node RPC TCP connect timeout retries."""

from __future__ import annotations

import asyncio
import unittest

import httpx

from sandboxes.gateway.node_rpc import async_proxy

TEST_TIER = "unit"


class NodeRpcConnectRetryTests(unittest.TestCase):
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
