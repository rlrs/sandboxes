"""A slow publication consumes the same budget as Docker execution."""
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from sandboxes.build_deadline import ImageBuildTimeoutError, build_execution_deadline
from sandboxes.environment_builder import FreshEnvironmentBuilder
from sandboxes.managed_registry import RegistryClient, _read_response_bytes, _upload_blocks

TEST_TIER = "contract"


class BuildPublicationDeadlineTests(unittest.TestCase):
    def test_registry_connection_and_streaming_share_execution_budget(self):
        client = RegistryClient("http://registry.invalid", timeout_seconds=30)
        with build_execution_deadline(0.05):
            with patch("sandboxes.managed_registry.request.urlopen") as opened:
                client._request("/v2/", timeout_seconds=600)
                self.assertGreater(opened.call_args.kwargs["timeout"], 0)
                self.assertLessEqual(opened.call_args.kwargs["timeout"], 0.05)

            class SlowResponse:
                def read1(self, size):
                    time.sleep(0.06)
                    return b"x"
                read = read1

            with self.assertRaises(ImageBuildTimeoutError):
                _read_response_bytes(SlowResponse(), 100, deadline=None)
            with self.assertRaises(ImageBuildTimeoutError):
                next(_upload_blocks(io.BytesIO(b"payload")))

    def test_mkfs_receives_remaining_budget(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = FreshEnvironmentBuilder(None, None, root)
            with build_execution_deadline(0.1), patch(
                "sandboxes.environment_builder.subprocess.run"
            ) as run:
                builder._mkfs(root / "out", root, exclude_runtime_mounts=True, preserve_mtimes=False)
                self.assertLessEqual(run.call_args.kwargs["timeout"], 0.1)
                self.assertGreater(run.call_args.kwargs["timeout"], 0)


if __name__ == "__main__":
    unittest.main()
