"""Pure gateway path, query and payload parsers."""

from __future__ import annotations

from dataclasses import replace
from typing import Any
from urllib.parse import parse_qs, unquote

from pydantic import BaseModel, ConfigDict, StrictBool, StrictStr, field_validator

from ..hibernation import hibernation_disk_reservation_mb
from ..models import ResourceQuantity
from ..validation import NonNegFloat, NonNegInt, PosInt


def _collection_id_from_path(path: str, prefix: str) -> str | None:
    if not path.startswith(prefix):
        return None
    rest = path[len(prefix) :]
    if not rest:
        return None
    return unquote(rest.split("/", 1)[0])


def sandbox_id_from_path(path: str) -> str | None:
    return _collection_id_from_path(path, "/v1/sandboxes/")


def sandbox_migration_id_from_path(path: str) -> str | None:
    prefix = "/v1/sandboxes/"
    suffix = "/migration"
    if not path.startswith(prefix) or not path.endswith(suffix):
        return None
    encoded = path[len(prefix) : -len(suffix)]
    sandbox_id = unquote(encoded)
    if not sandbox_id or "/" in sandbox_id:
        return None
    return sandbox_id


def sandbox_detach_id_from_path(path: str) -> str | None:
    prefix = "/v1/sandboxes/"
    suffix = "/detach"
    if not path.startswith(prefix) or not path.endswith(suffix):
        return None
    encoded = path[len(prefix) : -len(suffix)]
    sandbox_id = unquote(encoded)
    if not sandbox_id or "/" in sandbox_id:
        return None
    return sandbox_id


def image_build_key_from_path(path: str) -> str | None:
    return _collection_id_from_path(path, "/v1/images/builds/")


def image_build_cancel_key_from_path(path: str) -> str | None:
    """The build id of POST /v1/images/builds/<id>:cancel, else None."""
    key = image_build_key_from_path(path)
    if key is None or not key.endswith(":cancel") or "/" in path[len("/v1/images/builds/"):]:
        return None
    return key[: -len(":cancel")] or None


def exec_session_id_from_path(path: str) -> str | None:
    return _collection_id_from_path(path, "/v1/exec/")


def prepare_id_from_path(path: str) -> str | None:
    return _collection_id_from_path(path, "/v1/capacity/prepare/")


def builder_prepare_id_from_path(path: str) -> str | None:
    return _collection_id_from_path(path, "/v1/builders/prepare/")


def truthy_query_param(parsed: Any, name: str) -> bool:
    values = parse_qs(str(getattr(parsed, "query", ""))).get(name, [])
    return any(
        str(value).lower() in {"1", "true", "yes", "on", "full"} for value in values
    )


class _PreparedResourcesPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    cpus: NonNegFloat = 0.0
    memory_mb: NonNegInt = 0
    disk_mb: NonNegInt = 0
    parkable: StrictBool = False


class PrepareCapacityPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: StrictStr | None = None
    count: PosInt = 1
    ttl_seconds: PosInt = 900
    cpus: NonNegFloat = 0.0
    memory_mb: NonNegInt = 0
    disk_mb: NonNegInt = 0
    parkable: StrictBool = False
    image: StrictStr = ""

    @field_validator("id")
    @classmethod
    def _valid_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if cleaned and "/" in cleaned:
            raise ValueError("prepare id must be non-empty and cannot contain '/'.")
        return cleaned


class PrepareBuilderPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: StrictStr | None = None
    count: PosInt = 1
    ttl_seconds: PosInt = 900

    @field_validator("id")
    @classmethod
    def _valid_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if cleaned and "/" in cleaned:
            raise ValueError("prepare id must be non-empty and cannot contain '/'.")
        return cleaned


class DrainNodePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    evict: StrictBool = False


def prepared_resources_from_payload(raw: dict[str, Any]) -> ResourceQuantity:
    parsed = _PreparedResourcesPayload.model_validate(raw)
    prepared = ResourceQuantity(
        vcpu=parsed.cpus,
        memory_mb=parsed.memory_mb,
        disk_mb=parsed.disk_mb,
    )
    if not parsed.parkable:
        return prepared
    if prepared.memory_mb <= 0:
        raise ValueError("parkable prepared capacity requires memory_mb.")
    if prepared.disk_mb <= 0:
        raise ValueError("parkable prepared capacity requires disk_mb.")
    return replace(
        prepared,
        disk_mb=hibernation_disk_reservation_mb(
            memory_mb=prepared.memory_mb,
            writable_disk_mb=prepared.disk_mb,
        ),
    )


def strict_positive_integer(value: object, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{label} must be a positive integer.")
    return value


def validate_prepared_resources(resources: ResourceQuantity) -> None:
    if resources.vcpu < 0:
        raise ValueError("vcpu must be non-negative.")
    if resources.memory_mb < 0:
        raise ValueError("memory_mb must be non-negative.")
    if resources.disk_mb < 0:
        raise ValueError("disk_mb must be non-negative.")
    if resources == ResourceQuantity():
        raise ValueError("prepared capacity resources are required.")
