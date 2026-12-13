"""S3 object client adapter for chunk-store pack and metadata writes.

Worker-side S3 snapshot publishing lives in ``runtime/noded/src/storage/publisher.rs``.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import normalize_s3_endpoint


HETZNER_TRANSIENT_RETRY_ATTEMPTS = 8
HEAD_CONNECT_TIMEOUT = 5
HEAD_READ_TIMEOUT = 10


@dataclass(frozen=True)
class S3ObjectStat:
    size: int
    sha256: str = ""
    modified_at: float = 0.0


class Boto3S3ObjectClient:
    """Small boto3 adapter with bounded retries for chunk-store uploads."""

    def __init__(
        self,
        *,
        endpoint: str,
        bucket: str,
        region: str,
        credentials: dict[str, str],
        force_path_style: bool = False,
    ) -> None:
        endpoint = normalize_s3_endpoint(endpoint, bucket=bucket, region=region)
        try:
            import boto3
            from boto3.s3.transfer import TransferConfig
            from botocore.config import Config
            from botocore.exceptions import ClientError
        except ImportError as exc:  # pragma: no cover - packaging failure on a node
            raise RuntimeError("S3 chunk-store access requires boto3") from exc
        self.bucket = bucket
        self._client_error = ClientError
        self._transfer_config = TransferConfig(
            multipart_threshold=64 * 1024 * 1024,
            multipart_chunksize=64 * 1024 * 1024,
            max_concurrency=4,
            use_threads=True,
        )

        def client(*, connect_timeout: int, read_timeout: int):
            made = boto3.client(
                "s3",
                endpoint_url=endpoint,
                region_name=region,
                aws_access_key_id=credentials["access_key_id"],
                aws_secret_access_key=credentials["secret_access_key"],
                aws_session_token=credentials.get("security_token") or None,
                config=Config(
                    retries={"max_attempts": 8, "mode": "adaptive"},
                    connect_timeout=connect_timeout,
                    read_timeout=read_timeout,
                    max_pool_connections=32,
                    signature_version="s3v4",
                    request_checksum_calculation="when_required",
                    response_checksum_validation="when_required",
                    s3={
                        "addressing_style": "path" if force_path_style else "virtual",
                        "payload_signing_enabled": False,
                    },
                ),
            )
            if endpoint.endswith(".your-objectstorage.com"):
                made.meta.events.register_first(
                    "needs-retry.s3", _retry_transient_hetzner_gateway
                )
                made.meta.events.register_first(
                    "before-send.s3.*", _strip_expect_header
                )
            return made

        self._client = client(connect_timeout=10, read_timeout=120)
        self._head_client = client(
            connect_timeout=HEAD_CONNECT_TIMEOUT, read_timeout=HEAD_READ_TIMEOUT
        )

    def stat(self, key: str) -> S3ObjectStat | None:
        try:
            response = self._head_client.head_object(Bucket=self.bucket, Key=key)
        except self._client_error as exc:
            status = int(
                exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            )
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if status == 404 or code in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise
        metadata = response.get("Metadata") or {}
        return S3ObjectStat(
            size=int(response["ContentLength"]),
            sha256=str(metadata.get("sha256") or ""),
            modified_at=(
                response["LastModified"].timestamp()
                if response.get("LastModified") is not None
                else 0.0
            ),
        )

    def put_bytes(self, key: str, payload: bytes, *, sha256: str) -> None:
        self._client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=payload,
            ContentType="application/json",
            Metadata={"sha256": sha256},
        )

    def put_file(self, key: str, path: Path, *, sha256: str) -> None:
        self._client.upload_file(
            str(path),
            self.bucket,
            key,
            Config=self._transfer_config,
            ExtraArgs={
                "ContentType": "application/octet-stream",
                "Metadata": {"sha256": sha256},
            },
        )


def _strip_expect_header(request: Any, **_kwargs: Any) -> None:
    request.headers.pop("Expect", None)


def _retry_transient_hetzner_gateway(
    response: Any = None,
    attempts: int = 0,
    **_kwargs: Any,
) -> float | None:
    if response is None or not isinstance(response, tuple) or len(response) != 2:
        return None
    http_response, parsed = response
    status = int(getattr(http_response, "status_code", 0) or 0)
    error = parsed.get("Error") if isinstance(parsed, dict) else None
    code = str(error.get("Code") or "") if isinstance(error, dict) else ""
    if attempts >= HETZNER_TRANSIENT_RETRY_ATTEMPTS:
        return None
    if not (
        (status == 403 and code in {"", "403", "AccessDenied"})
        or (status == 404 and code == "NoSuchBucket")
    ):
        return None
    return min(0.1 * (2 ** max(attempts - 1, 0)), 2.0)
