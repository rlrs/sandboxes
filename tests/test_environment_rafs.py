"""Concurrent attach semantics for the RAFS environment backend."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time
import unittest

from tests.chunk_store_support import signing
from tests.test_environment_artifact import MemoryRegistry
from sandboxes.environment_artifact import EnvironmentArtifactRegistry, sign_rafs_component
from sandboxes.environment_backend import EnvironmentBackend

TEST_TIER = "contract"


class ConcurrentAttachTests(unittest.TestCase):
    """Design §4 item 6: one single flight per component, nothing global."""

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.key, trusted = signing()
        self.registry = EnvironmentArtifactRegistry(MemoryRegistry(), "environments", trusted)
        self.digest = self._publish("1", "fixture")

    def _publish(self, fill: str, tag: str) -> str:
        component = sign_rafs_component(
            source_image="sha256:" + fill * 64,
            source_layers=("sha256:" + fill * 64,),
            bootstrap={"digest": "sha256:" + fill * 64, "size": 4096},
            chunk_map={"digest": "sha256:" + fill * 64, "size": 4096},
            device_size=4096 * 64,
            layout="image",
            signing_key=self.key,
        )
        return self.registry.publish_rafs(component, tag=tag)

    def backend(self, devices=2, attach_concurrency=2, rafs=None):
        self.loads, self.gates, self.factory_calls, self.device_gate = [], {}, [], None
        load = self.registry.load

        def gated(digest):
            self.loads.append(digest)
            gate = self.gates.get(digest)
            if gate is not None:
                gate.wait(5)
            return load(digest)
        self.registry.load = gated
        test = self

        class Device:
            def __init__(self, path, *args, **kwargs):
                test.factory_calls.append(path)
                self.path = path
                if test.device_gate is not None and len(test.factory_calls) == 1:
                    test.device_gate.wait(5)  # The first bind is slow (a cold miss path).

            def close(self):
                pass
        backend = EnvironmentBackend(self.root / "backend", self.registry,
                                     devices=[Path(f"/dev/nbd{index}") for index in range(devices)],
                                     device_factory=Device, mount=lambda device, target: None,
                                     unmount=lambda target: None, mounted=lambda path: False,
                                     attach_concurrency=attach_concurrency, rafs=rafs)
        self.addCleanup(backend.close)
        return backend

    def other(self):
        return self._publish("2", "other")

    def test_a_slow_attach_does_not_block_another_component(self):
        backend, other = self.backend(), self.other()
        self.gates[self.digest] = threading.Event()
        with ThreadPoolExecutor(2) as pool:
            slow = pool.submit(backend.ensure, self.digest)
            started = time.monotonic()
            self.assertTrue(backend.ensure(other))
            self.assertLess(time.monotonic() - started, 2)
            self.assertFalse(slow.done())
            self.assertFalse(backend.drop(self.digest))  # Its attach still owns it.
            self.gates[self.digest].set()
            self.assertTrue(slow.result(5))
        self.assertEqual(len(self.factory_calls), 2)

    def test_attach_concurrency_bounds_parallel_binds(self):
        backend, other = self.backend(attach_concurrency=1), self.other()
        self.device_gate = threading.Event()
        with ThreadPoolExecutor(2) as pool:
            slow = pool.submit(backend.ensure, self.digest)
            time.sleep(.2)
            blocked = pool.submit(backend.ensure, other)
            time.sleep(.3)
            self.assertFalse(blocked.done())
            self.device_gate.set()
            self.assertTrue(slow.result(5) and blocked.result(5))

    def test_concurrent_callers_of_one_component_share_one_attach(self):
        backend = self.backend()
        self.gates[self.digest] = threading.Event()
        with ThreadPoolExecutor(4) as pool:
            calls = [pool.submit(backend.ensure, self.digest) for _ in range(4)]
            time.sleep(.2)
            self.gates[self.digest].set()
            self.assertEqual(len({call.result(5) for call in calls}), 1)
        self.assertEqual((len(self.loads), len(self.factory_calls)), (1, 1))

    def test_a_failed_attach_fails_its_joiners_and_the_next_call_retries(self):
        backend = self.backend()
        self.gates[self.digest] = threading.Event()
        self.registry.client.manifests.clear()
        with ThreadPoolExecutor(2) as pool:
            calls = [pool.submit(backend.ensure, self.digest) for _ in range(2)]
            time.sleep(.1)
            self.gates[self.digest].set()
            for call in calls:
                with self.assertRaises(Exception):
                    call.result(5)
        self.digest = self._publish("3", "fixture-retry")
        self.assertTrue(backend.ensure(self.digest))
