import asyncio
import io
from contextvars import ContextVar
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
import httpx

from sandboxes import relay_lifecycle as lifecycle
from sandboxes.model_relay import RelayLifecycleDeferred
from tests.support import uvicorn_test_server

TEST_TIER = "contract"


class RelayLifecycleDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_transport_preserves_failure_fences_and_rejects_redirects(self):
        cases = {
            "missing": (404, {}, lifecycle.RelayCallerUnavailable),
            "lost": (410, {}, lifecycle.RelayCallerUnavailable),
            "obsolete": (409, {"retryable": False}, lifecycle.RelayCallerUnavailable),
            "busy": (409, {}, lifecycle._RelayLifecycleRetry),
            "capacity": (503, {"retryable": True}, lifecycle._RelayLifecycleRetry),
            "overload": (429, {"retryable": True}, lifecycle._RelayLifecycleRetry),
            "failure": (503, {}, lifecycle.HTTPError),
            "redirect": (307, {}, lifecycle.HTTPError),
        }
        seen = []

        app = FastAPI()

        @app.post("/v1/sandboxes/{sandbox}/wake")
        async def reply(sandbox: str):
            seen.append(sandbox)
            status, body, _error = cases[sandbox]
            return JSONResponse(
                body, status_code=status, headers={"Location": "/unexpected"}
            )

        async with (
            uvicorn_test_server(app) as (base_url, _port),
            httpx.AsyncClient(follow_redirects=False, trust_env=False) as session,
        ):
            for name, (_status, _body, error) in cases.items():
                request = SimpleNamespace(
                    sandbox_id=name,
                    sandbox_generation=7,
                    request_id=name,
                    rollout_id="r",
                    created_at=0,
                )
                with self.subTest(name=name), self.assertRaises(error):
                    await lifecycle._post_lifecycle_attempt(
                        session,
                        base_url,
                        "token",
                        request,
                        attempt=0,
                        deadline=lifecycle.time.monotonic() + 30,
                    )
        self.assertEqual(seen, list(cases))

    async def test_async_transport_bounds_streamed_bodies_and_actual_http_deadline(
        self,
    ):
        release = asyncio.Event()

        app = FastAPI()

        @app.post("/v1/sandboxes/{sandbox}/wake")
        async def reply(sandbox: str):
            if sandbox == "slow":
                await release.wait()
                return JSONResponse({})

            async def chunks():
                for _ in range(18):
                    yield b"x" * 65536

            return StreamingResponse(chunks())

        async with (
            uvicorn_test_server(app) as (base_url, _port),
            httpx.AsyncClient(follow_redirects=False, trust_env=False) as session,
        ):
            try:
                for name, error, seconds in [
                    ("large", ValueError, 5),
                    ("slow", asyncio.TimeoutError, 0.03),
                ]:
                    request = SimpleNamespace(
                        sandbox_id=name,
                        sandbox_generation=7,
                        request_id=name,
                        rollout_id="r",
                        created_at=0,
                    )
                    with self.subTest(name=name), self.assertRaises(error):
                        await lifecycle._post_lifecycle_attempt(
                            session,
                            base_url,
                            "token",
                            request,
                            attempt=0,
                            deadline=lifecycle.time.monotonic() + seconds,
                        )
            finally:
                release.set()

    async def test_durable_deferral_releases_dispatch_without_sleep(self):
        from sandboxes.model_relay import RelayLifecycleDeferred

        dispatcher = lifecycle.RelayLifecycleDispatcher("http://gateway", "token")
        with patch.object(
            lifecycle,
            "_post_lifecycle_attempt",
            side_effect=lifecycle._RelayLifecycleRetry(30),
        ):
            try:
                with self.assertRaises(RelayLifecycleDeferred) as caught:
                    await asyncio.wait_for(
                        dispatcher.notify(SimpleNamespace(durable_lifecycle=True)),
                        0.5,
                    )
                self.assertEqual(caught.exception.seconds, 30)
                self.assertFalse(dispatcher._active)
            finally:
                await dispatcher.close()

    async def test_async_wakes_do_not_lose_context_or_abandon_on_cancel(self):
        trace = ContextVar("test_trace", default="missing")
        trace.set("request-trace")
        dispatcher = lifecycle.RelayLifecycleDispatcher("http://gateway", "token")
        entered = asyncio.Event()
        release = asyncio.Event()
        count = 0

        async def post(_session, _url, _token, _request, **_kwargs):
            nonlocal count
            self.assertEqual(trace.get(), "request-trace")
            count += 1
            if count == 256:
                entered.set()
            await release.wait()
            return "epoch"

        with patch.object(lifecycle, "_post_lifecycle_attempt", side_effect=post):
            tasks = [
                asyncio.create_task(dispatcher.notify(SimpleNamespace()))
                for _ in range(256)
            ]
            try:
                await asyncio.wait_for(entered.wait(), 3)
                tasks[0].cancel()
                await asyncio.sleep(0.01)
                self.assertFalse(tasks[0].done())
            finally:
                release.set()
                results = await asyncio.gather(*tasks, return_exceptions=True)
                await dispatcher.close()
        self.assertIsInstance(results[0], asyncio.CancelledError)
        self.assertEqual(results[1:], ["epoch"] * 255)
        self.assertTrue(dispatcher._wake_session.is_closed)
        with self.assertRaisesRegex(RuntimeError, "closed"):
            await dispatcher.notify(SimpleNamespace())

    async def test_lifecycle_failure_releases_slot_and_propagates(self):
        dispatcher = lifecycle.RelayLifecycleDispatcher("http://gateway", "token")
        try:
            with patch.object(
                lifecycle,
                "_post_lifecycle_attempt",
                side_effect=[ValueError("failed"), "epoch"],
            ):
                with self.assertRaisesRegex(ValueError, "failed"):
                    await dispatcher.notify(SimpleNamespace())
                self.assertEqual(await dispatcher.notify(SimpleNamespace()), "epoch")
        finally:
            await dispatcher.close()

    async def test_capacity_deferral_releases_slots_and_preserves_retry_identity(self):
        from sandboxes.model_relay import RelayLifecycleDeferred

        dispatcher = lifecycle.RelayLifecycleDispatcher("http://gateway", "token")
        attempts = {}

        def post(_session, _url, _token, request, *, attempt, deadline):
            attempts[request.request_id] = attempts.get(request.request_id, 0) + 1
            if request.request_id != "ready" and attempts[request.request_id] == 1:
                raise lifecycle._RelayLifecycleRetry(1.0)
            return "epoch"

        requests = [SimpleNamespace(request_id=str(index)) for index in range(64)]
        with patch.object(lifecycle, "_post_lifecycle_attempt", side_effect=post):
            try:
                results = await asyncio.wait_for(
                    asyncio.gather(
                        *(dispatcher.notify(request) for request in requests),
                        return_exceptions=True,
                    ),
                    3,
                )
                self.assertTrue(
                    all(
                        isinstance(result, RelayLifecycleDeferred) for result in results
                    )
                )
                self.assertFalse(dispatcher._active)
                self.assertEqual(
                    await dispatcher.notify(SimpleNamespace(request_id="ready")),
                    "epoch",
                )
                # The durable dispatcher may later retry the same identities;
                # this transport holds no hidden task or timer in the meantime.
                self.assertEqual(
                    await asyncio.gather(
                        *(dispatcher.notify(request) for request in requests)
                    ),
                    ["epoch"] * 64,
                )
                self.assertTrue(
                    all(attempts[request.request_id] == 2 for request in requests)
                )
            finally:
                await dispatcher.close()

    async def test_expired_wake_never_sends_http(self):
        dispatcher = lifecycle.RelayLifecycleDispatcher("http://gateway", "token")
        try:
            with patch.object(lifecycle, "_post_lifecycle_attempt") as post:
                with self.assertRaises(TimeoutError):
                    await dispatcher.notify(
                        SimpleNamespace(expires_at=lifecycle.time.time() - 1)
                    )
                post.assert_not_called()
        finally:
            await dispatcher.close()

    async def test_shutdown_after_deferral_has_no_background_retry(self):
        dispatcher = lifecycle.RelayLifecycleDispatcher("http://gateway", "token")
        with patch.object(
            lifecycle,
            "_post_lifecycle_attempt",
            side_effect=lifecycle._RelayLifecycleRetry(1),
        ) as post:
            with self.assertRaises(RelayLifecycleDeferred):
                await dispatcher.notify(SimpleNamespace())
            await dispatcher.close()
            with self.assertRaisesRegex(RuntimeError, "closed"):
                await dispatcher.notify(SimpleNamespace())
            self.assertEqual(post.call_count, 1)
            self.assertFalse(dispatcher._active)

    async def test_real_http_backpressure_preserves_operation_and_authentication(self):
        blocked = asyncio.Event()
        calls = {}

        app = FastAPI()

        @app.post("/v1/sandboxes/{sandbox}/wake")
        async def wake(http_request: Request):
            self.assertEqual(http_request.headers["Authorization"], "Bearer token")
            body = await http_request.json()
            request_id = body["request_id"]
            previous = calls.setdefault(request_id, [])
            previous.append(body)
            if request_id != "ready" and len(previous) == 1:
                if len(calls) == 2:
                    blocked.set()
                return JSONResponse(
                    {"retryable": True, "error_code": "node_restore_busy"},
                    status_code=503,
                    headers={"Retry-After": "1"},
                )
            return JSONResponse(
                {},
                headers={
                    "X-UCloud-Sandbox-Transport-Epoch": "epoch-restored",
                },
            )

        def request(request_id):
            return SimpleNamespace(
                request_id=request_id,
                sandbox_id=request_id,
                sandbox_generation=7,
                rollout_id="rollout",
                created_at=1.0,
            )

        async with uvicorn_test_server(app) as (base_url, _port):
            dispatcher = lifecycle.RelayLifecycleDispatcher(base_url, "token")
            tasks = [
                asyncio.create_task(dispatcher.notify(request(str(index))))
                for index in range(2)
            ]
            try:
                await asyncio.wait_for(blocked.wait(), 3)
                ready = await asyncio.wait_for(
                    dispatcher.notify(request("ready")),
                    0.75,
                )
                self.assertEqual(ready, "epoch-restored")
                self.assertEqual(
                    [
                        type(result)
                        for result in await asyncio.gather(
                            *tasks, return_exceptions=True
                        )
                    ],
                    [RelayLifecycleDeferred] * 2,
                )
                self.assertEqual(
                    await asyncio.gather(
                        *(dispatcher.notify(request(str(index))) for index in range(2))
                    ),
                    ["epoch-restored"] * 2,
                )
            finally:
                await asyncio.gather(*tasks, return_exceptions=True)
                await dispatcher.close()
        for request_id in ("0", "1"):
            self.assertEqual(len(calls[request_id]), 2)
            self.assertEqual(calls[request_id][0], calls[request_id][1])
            self.assertEqual(
                calls[request_id][0]["operation_id"], f"relay-wake:{request_id}"
            )
            self.assertEqual(calls[request_id][0]["generation"], 7)


class CanonicalLifecycleProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def test_error_classifier_closes_bodies_and_preserves_failure_types(self):
        for status, body, terminal in (
            (404, b"not found", True),
            (410, b"gone", True),
            (409, b'{"retryable":false}', True),
            (503, b'{"retryable":false}', False),
            (503, b"upstream unavailable", False),
            (504, b"timeout", False),
            (403, b"forbidden", False),
        ):
            stream = io.BytesIO(body)
            error = lifecycle.HTTPError("http://gateway", status, "failure", {}, stream)
            with (
                self.subTest(status=status),
                self.assertRaises(
                    lifecycle.RelayCallerUnavailable
                    if terminal
                    else lifecycle.HTTPError
                ),
            ):
                lifecycle._raise_relay_lifecycle_http_error(
                    error,
                    attempt=0,
                    deadline=lifecycle.time.monotonic() + 60,
                )
            self.assertTrue(stream.closed)

    async def test_many_capacity_retries_keep_one_fenced_operation(self):
        calls = []

        app = FastAPI()

        @app.post("/v1/sandboxes/sandbox/wake")
        async def wake(request: Request):
            calls.append(await request.json())
            if len(calls) <= 80:
                return JSONResponse(
                    {"retryable": True, "error_code": "node_startup_busy"},
                    status_code=503,
                    headers={"Retry-After": "1"},
                )
            return JSONResponse(
                {}, headers={"X-UCloud-Sandbox-Transport-Epoch": "restored"}
            )

        async with uvicorn_test_server(app) as (base_url, _port):
            dispatcher = lifecycle.RelayLifecycleDispatcher(base_url, "token")
            try:
                request = SimpleNamespace(
                    sandbox_id="sandbox",
                    sandbox_generation=3,
                    request_id="request",
                    rollout_id="rollout",
                    created_at=1.0,
                )
                with patch.object(lifecycle.asyncio, "sleep") as sleep:
                    for _ in range(80):
                        with self.assertRaises(RelayLifecycleDeferred):
                            await dispatcher.notify(request)
                    result = await dispatcher.notify(request)
                self.assertEqual(result, "restored")
                sleep.assert_not_called()
            finally:
                await dispatcher.close()
        self.assertEqual(len(calls), 81)
        self.assertTrue(all(body == calls[0] for body in calls))
        self.assertEqual(calls[0]["operation_id"], "relay-wake:request")

    async def test_capacity_retry_respects_remaining_deadline(self):
        for retry_after in ("1", "invalid"):
            calls = []

            app = FastAPI()

            @app.post("/v1/sandboxes/sandbox/wake")
            async def reply(request: Request):
                calls.append(await request.json())
                return JSONResponse(
                    {"retryable": True, "error_code": "node_startup_busy"},
                    status_code=503,
                    headers={"Retry-After": retry_after},
                )

            async with uvicorn_test_server(app) as (base_url, _port):
                dispatcher = lifecycle.RelayLifecycleDispatcher(base_url, "token")
                try:
                    with self.assertRaisesRegex(
                        lifecycle.HTTPError, "node_startup_busy"
                    ):
                        await dispatcher.notify(
                            SimpleNamespace(
                                sandbox_id="sandbox",
                                sandbox_generation=3,
                                request_id="request",
                                rollout_id="rollout",
                                created_at=1.0,
                                expires_at=lifecycle.time.time() + 0.5,
                            ),
                        )
                    self.assertEqual(len(calls), 1)
                finally:
                    await dispatcher.close()

    async def test_wake_conflicts_retry_with_same_body_and_return_epoch(self):
        calls = []

        app = FastAPI()

        @app.post("/v1/sandboxes/sandbox/wake")
        async def wake(request: Request):
            calls.append(await request.json())
            if len(calls) < 3:
                return JSONResponse(
                    {"error": "lifecycle transition is in progress"},
                    status_code=409,
                )
            return JSONResponse(
                {}, headers={"X-UCloud-Sandbox-Transport-Epoch": "restored"}
            )

        async with uvicorn_test_server(app) as (base_url, _port):
            dispatcher = lifecycle.RelayLifecycleDispatcher(base_url, "token")
            try:
                request = SimpleNamespace(
                    sandbox_id="sandbox",
                    sandbox_generation=2,
                    request_id="request",
                    rollout_id="rollout",
                    created_at=1.0,
                )
                for _ in range(2):
                    with self.assertRaises(RelayLifecycleDeferred):
                        await dispatcher.notify(request)
                result = await dispatcher.notify(request)
                self.assertEqual(result, "restored")
            finally:
                await dispatcher.close()
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls, [calls[0]] * 3)
