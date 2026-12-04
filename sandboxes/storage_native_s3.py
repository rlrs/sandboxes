"""Gateway-side S3 object client adapter (used by S3 snapshot GC and chunk-store tools).

Worker-side S3 snapshot publishing lives in ``runtime/noded/src/storage/publisher.rs``.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import shlex
import subprocess
from typing import Any, Protocol

from .config import normalize_s3_endpoint


HETZNER_TRANSIENT_RETRY_ATTEMPTS = 8
HEAD_CONNECT_TIMEOUT = 5
HEAD_READ_TIMEOUT = 10


@dataclass(frozen=True)
class S3ObjectStat:
    size: int
    sha256: str = ""
    modified_at: float = 0.0


class S3ObjectClient(Protocol):
    def create_multipart_upload(self, key: str) -> str: ...

    def upload_part(
        self, key: str, upload_id: str, part_number: int, payload: bytes
    ) -> str: ...

    def complete_multipart_upload(
        self,
        key: str,
        upload_id: str,
        parts: tuple[tuple[int, str], ...],
    ) -> None: ...

    def abort_multipart_upload(self, key: str, upload_id: str) -> None: ...

    def stat(self, key: str) -> S3ObjectStat | None: ...

    def put_bytes(self, key: str, payload: bytes, *, sha256: str) -> None: ...

    def get_bytes(self, key: str, *, max_bytes: int) -> bytes: ...

    def copy(self, source_key: str, destination_key: str, *, size: int) -> None: ...

    def delete(self, key: str) -> None: ...

    def list_objects(self, prefix: str) -> tuple[tuple[str, S3ObjectStat], ...]: ...


class Boto3S3ObjectClient:
    """Small boto3 adapter with server-side multipart copy and bounded retries."""

    def __init__(
        self,
        *,
        endpoint: str,
        bucket: str,
        region: str,
        credential_process: str = "",
        credentials: dict[str, str] | None = None,
        force_path_style: bool = False,
    ) -> None:
        endpoint = normalize_s3_endpoint(endpoint, bucket=bucket, region=region)
        resolved_credentials = credentials or _resolve_credential_process(
            credential_process
        )
        try:
            import boto3
            from boto3.s3.transfer import TransferConfig
            from botocore.config import Config
            from botocore.exceptions import ClientError
        except ImportError as exc:  # pragma: no cover - packaging failure on a node
            raise RuntimeError("S3 snapshot publication requires boto3") from exc
        self.bucket = bucket
        self._client_error = ClientError
        self._transfer_config = TransferConfig(
            multipart_threshold=64 * 1024 * 1024,
            multipart_chunksize=64 * 1024 * 1024,
            max_concurrency=4,
            use_threads=True,
        )

        def client(*, connect_timeout, read_timeout):
            made = boto3.client(
                "s3",
                endpoint_url=endpoint,
                region_name=region,
                aws_access_key_id=resolved_credentials["access_key_id"],
                aws_secret_access_key=resolved_credentials["secret_access_key"],
                aws_session_token=resolved_credentials.get("security_token") or None,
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

    def create_multipart_upload(self, key: str) -> str:
        response = self._client.create_multipart_upload(
            Bucket=self.bucket,
            Key=key,
            Metadata={"ucloud-content": "streaming-snapshot-layer"},
        )
        return str(response["UploadId"])

    def upload_part(
        self, key: str, upload_id: str, part_number: int, payload: bytes
    ) -> str:
        response = self._client.upload_part(
            Bucket=self.bucket,
            Key=key,
            UploadId=upload_id,
            PartNumber=part_number,
            Body=payload,
        )
        return str(response["ETag"])

    def complete_multipart_upload(
        self,
        key: str,
        upload_id: str,
        parts: tuple[tuple[int, str], ...],
    ) -> None:
        self._client.complete_multipart_upload(
            Bucket=self.bucket,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={
                "Parts": [
                    {"PartNumber": part_number, "ETag": etag}
                    for part_number, etag in parts
                ]
            },
        )

    def abort_multipart_upload(self, key: str, upload_id: str) -> None:
        self._client.abort_multipart_upload(
            Bucket=self.bucket,
            Key=key,
            UploadId=upload_id,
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

    def get_bytes(self, key: str, *, max_bytes: int) -> bytes:
        response = self._client.get_object(Bucket=self.bucket, Key=key)
        length = int(response.get("ContentLength") or 0)
        if length > max_bytes:
            response["Body"].close()
            raise ValueError("S3 snapshot metadata exceeds its size limit")
        payload = response["Body"].read(max_bytes + 1)
        response["Body"].close()
        if len(payload) > max_bytes:
            raise ValueError("S3 snapshot metadata exceeds its size limit")
        return payload

    def copy(self, source_key: str, destination_key: str, *, size: int) -> None:
        self._client.copy(
            {"Bucket": self.bucket, "Key": source_key},
            self.bucket,
            destination_key,
            Config=self._transfer_config,
            ExtraArgs={
                "Metadata": {"sha256": destination_key.rsplit("/", 1)[-1]},
                "MetadataDirective": "REPLACE",
            },
        )

    def delete(self, key: str) -> None:
        self._client.delete_object(Bucket=self.bucket, Key=key)

    def list_objects(self, prefix: str) -> tuple[tuple[str, S3ObjectStat], ...]:
        result: list[tuple[str, S3ObjectStat]] = []
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for raw in page.get("Contents") or ():
                modified = raw.get("LastModified")
                result.append(
                    (
                        str(raw["Key"]),
                        S3ObjectStat(
                            size=int(raw["Size"]),
                            modified_at=(
                                modified.timestamp() if modified is not None else 0.0
                            ),
                        ),
                    )
                )
        return tuple(result)


def _resolve_credential_process(command: str) -> dict[str, str]:
    argv = shlex.split(command)
    if not argv:
        raise ValueError("S3 credential process is empty")
    result = subprocess.run(
        argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=30,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            "S3 credential process failed: " + result.stderr.strip()[:1024]
        )
    try:
        raw = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise ValueError("S3 credential process returned invalid JSON") from exc
    if not isinstance(raw, dict):
        raise ValueError("S3 credential process must return an object")
    access_key_id = str(
        raw.get("AccessKeyId")
        or raw.get("accessKeyId")
        or raw.get("access_key_id")
        or ""
    ).strip()
    secret_access_key = str(
        raw.get("SecretAccessKey")
        or raw.get("AccessKeySecret")
        or raw.get("secretAccessKey")
        or raw.get("secret_access_key")
        or ""
    ).strip()
    security_token = str(
        raw.get("SecurityToken")
        or raw.get("SessionToken")
        or raw.get("securityToken")
        or raw.get("security_token")
        or ""
    ).strip()
    if not access_key_id or not secret_access_key:
        raise ValueError("S3 credential process omitted access or secret key")
    return {
        "access_key_id": access_key_id,
        "secret_access_key": secret_access_key,
        "security_token": security_token,
    }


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
