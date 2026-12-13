from __future__ import annotations

import hashlib
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from sandboxes.storage_native_s3 import Boto3S3ObjectClient

TEST_TIER = "contract"


S3_ENDPOINT = os.environ.get("UCLOUD_TEST_S3_ENDPOINT", "").rstrip("/")
S3_ACCESS_KEY = os.environ.get("UCLOUD_TEST_S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.environ.get("UCLOUD_TEST_S3_SECRET_KEY", "minioadmin")
S3_BUCKET = "ucloud-contract"


def _digest(payload: bytes) -> str:
    return "sha256:" + hashlib.sha256(payload).hexdigest()


@unittest.skipUnless(
    S3_ENDPOINT,
    "set UCLOUD_TEST_S3_ENDPOINT to run the S3-compatible contract",
)
class S3CompatibleContractTests(unittest.TestCase):
    def test_object_and_file_upload_and_stat_contract(self) -> None:
        import boto3
        from botocore.config import Config

        credentials = {
            "access_key_id": S3_ACCESS_KEY,
            "secret_access_key": S3_SECRET_KEY,
        }
        administration = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT,
            region_name="us-east-1",
            aws_access_key_id=S3_ACCESS_KEY,
            aws_secret_access_key=S3_SECRET_KEY,
            config=Config(s3={"addressing_style": "path"}),
        )
        administration.create_bucket(Bucket=S3_BUCKET)
        client = Boto3S3ObjectClient(
            endpoint=S3_ENDPOINT,
            bucket=S3_BUCKET,
            region="us-east-1",
            credentials=credentials,
            force_path_style=True,
        )

        metadata = b'{"contract":true}'
        client.put_bytes("contract/metadata.json", metadata, sha256=_digest(metadata))
        stat = client.stat("contract/metadata.json")
        self.assertIsNotNone(stat)
        assert stat is not None
        self.assertEqual(stat.size, len(metadata))
        self.assertEqual(stat.sha256, _digest(metadata))
        self.assertIsNone(client.stat("contract/missing.bin"))

        with TemporaryDirectory() as raw_dir:
            payload = b"file upload through boto transfer manager\n"
            path = Path(raw_dir) / "payload.bin"
            path.write_bytes(payload)
            client.put_file("contract/payload.bin", path, sha256=_digest(payload))
        file_stat = client.stat("contract/payload.bin")
        self.assertIsNotNone(file_stat)
        assert file_stat is not None
        self.assertEqual(file_stat.size, len(payload))
        self.assertEqual(file_stat.sha256, _digest(payload))

        for key in ("contract/metadata.json", "contract/payload.bin"):
            administration.delete_object(Bucket=S3_BUCKET, Key=key)
        self.assertIsNone(client.stat("contract/metadata.json"))


if __name__ == "__main__":
    unittest.main()
