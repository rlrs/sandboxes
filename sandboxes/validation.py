"""Shared Pydantic v2 strict validation types and dataclass schema helpers."""

from __future__ import annotations

from collections.abc import Set
from dataclasses import fields
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any, TypeVar

from pydantic import (
    AfterValidator,
    ConfigDict,
    Field,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    TypeAdapter,
)

T = TypeVar("T")

STRICT_CONFIG = ConfigDict(extra="forbid")
STRICT_ARBITRARY_CONFIG = ConfigDict(extra="forbid", arbitrary_types_allowed=True)


def _no_control_chars(value: str) -> str:
    if any(ch in value for ch in ("\x00", "\r", "\n")):
        raise ValueError("contains invalid control characters")
    return value.strip()


def _non_empty_clean(value: str) -> str:
    cleaned = _no_control_chars(value)
    if not cleaned:
        raise ValueError("must be a non-empty string")
    return cleaned


def _abs_non_root_path(value: str) -> str:
    cleaned = _non_empty_clean(value)
    if not Path(cleaned).is_absolute() or cleaned == "/":
        raise ValueError("must be an absolute non-root path")
    return cleaned


StrictFiniteFloat = Annotated[
    StrictFloat | StrictInt,
    Field(allow_inf_nan=False),
    AfterValidator(float),
]
NonNegFloat = Annotated[
    StrictFloat | StrictInt,
    Field(ge=0.0, allow_inf_nan=False),
    AfterValidator(float),
]
PosFloat = Annotated[
    StrictFloat | StrictInt,
    Field(ge=0.01, allow_inf_nan=False),
    AfterValidator(float),
]
UnitFloat = Annotated[
    StrictFloat | StrictInt,
    Field(ge=0.01, le=1.0, allow_inf_nan=False),
    AfterValidator(float),
]
WeightFloat = Annotated[
    StrictFloat | StrictInt,
    Field(ge=0.0, le=1.0, allow_inf_nan=False),
    AfterValidator(float),
]
PercentFloat = Annotated[
    StrictFloat | StrictInt,
    Field(ge=1.0, le=100.0, allow_inf_nan=False),
    AfterValidator(float),
]
NonNegInt = Annotated[StrictInt, Field(ge=0)]
PosInt = Annotated[StrictInt, Field(ge=1)]
PortInt = Annotated[StrictInt, Field(ge=1, le=65535)]
CleanStr = Annotated[StrictStr, AfterValidator(_no_control_chars)]
NonEmptyStr = Annotated[StrictStr, AfterValidator(_non_empty_clean)]
AbsPathStr = Annotated[StrictStr, AfterValidator(_abs_non_root_path)]
EnvVarStr = Annotated[StrictStr, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
Sha1HexStr = Annotated[StrictStr, Field(pattern=r"^[0-9a-f]{40}$")]
Sha256HexStr = Annotated[StrictStr, Field(pattern=r"^[0-9a-f]{64}$")]
RepoStr = Annotated[StrictStr, Field(pattern=r"^[a-z0-9]+(?:[._/-][a-z0-9]+)*$")]


@lru_cache(maxsize=64)
def _adapter_for(cls: type[Any]) -> TypeAdapter[Any]:
    return TypeAdapter(cls)


@lru_cache(maxsize=64)
def _field_names(cls: type[Any]) -> frozenset[str]:
    return frozenset(item.name for item in fields(cls))


def validate_dict(
    cls: type[T],
    raw: object,
    *,
    label: str = "",
    require_all: bool = False,
    optional: Set[str] = frozenset(),
) -> T:
    """Validate a JSON object dict against a Pydantic dataclass or BaseModel.

    When ``require_all=True``, every dataclass field not in ``optional`` must be
    explicitly present in ``raw`` (preserving strict config schemas while still
    allowing Python defaults on the dataclass itself).
    """
    name = label or cls.__name__
    if not isinstance(raw, dict):
        raise ValueError(f"{name} must be a JSON object")
    if require_all:
        missing = _field_names(cls).difference(raw, optional)
        if missing:
            raise ValueError(f"{name} fields do not match schema (missing: {', '.join(sorted(missing))})")
    return _adapter_for(cls).validate_python(raw)


__all__ = [
    "AbsPathStr",
    "CleanStr",
    "EnvVarStr",
    "NonEmptyStr",
    "NonNegFloat",
    "NonNegInt",
    "PercentFloat",
    "PortInt",
    "PosFloat",
    "PosInt",
    "RepoStr",
    "STRICT_ARBITRARY_CONFIG",
    "STRICT_CONFIG",
    "Sha1HexStr",
    "Sha256HexStr",
    "StrictBool",
    "StrictFiniteFloat",
    "StrictFloat",
    "StrictInt",
    "StrictStr",
    "UnitFloat",
    "WeightFloat",
    "validate_dict",
]
