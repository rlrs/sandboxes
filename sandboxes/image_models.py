"""Pure image and image-build data models, specs, validation, and fingerprints.

Shared by the control plane gateway and builder agents without pulling in
builder-local SQLite state, tar extraction, or Docker CLI subprocess code.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, StrictStr, ValidationError

from .managed_registry import canonical_image_digest_ref, normalize_manifest_digest
from .models import parse_iso_datetime

IMAGE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
_UPLOADED_CONTEXT_IDENTITY_RE = re.compile(r"archive:sha256:[0-9a-f]{64}")
BUILD_TERMINAL_STATES = {"succeeded", "failed"}
DEFAULT_MAX_ACTIVE_IMAGE_BUILDS = 4


class ImageBuildCapacityError(RuntimeError):
    pass


class ImageBuildConflictError(RuntimeError):
    pass


def _normalize_dockerfile_path(dockerfile: str) -> str:
    if not dockerfile.strip() or "\\" in dockerfile:
        raise ValueError("dockerfile must be a context-relative path")
    path = Path(dockerfile)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError("dockerfile must stay within the build context")
    normalized = path.as_posix()
    if normalized in {"", "."}:
        raise ValueError("dockerfile must name a file within the build context")
    return normalized


def image_id_from_tag(image: str) -> str:
    if IMAGE_ID_RE.fullmatch(image):
        return image

    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "-", image).strip("-._")
    if not cleaned:
        cleaned = "image"

    # Sanitizing and truncating are both many-to-one transformations. Keep a
    # readable prefix, but bind every transformed ID to the exact source ref so
    # two tags cannot silently address the same image record.
    suffix = "-" + hashlib.sha256(
        image.encode("utf-8", errors="surrogatepass")
    ).hexdigest()[:16]
    prefix = cleaned[: 64 - len(suffix)].rstrip("-._") or "image"
    return prefix + suffix


@dataclass(frozen=True)
class ImageBuildSpec:
    id: str
    tag: str
    context_path: str
    dockerfile: str = "Dockerfile"
    build_args: dict[str, str] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)
    # Gateway-set BuildKit named contexts: an OCI-released image a build names
    # -> its regenerated copy (docker-image://...); M2 plan §5.4.
    base_contexts: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ImageBuildSpec":
        build_args = raw.get("build_args") or {}
        labels = raw.get("labels") or {}
        tag = str(raw.get("tag") or "")
        return cls(
            id=str(raw.get("id") or image_id_from_tag(tag)),
            tag=tag,
            context_path=str(raw.get("context_path") or "."),
            dockerfile=_normalize_dockerfile_path(
                str(raw.get("dockerfile") or "Dockerfile")
            ),
            build_args={str(k): str(v) for k, v in dict(build_args).items()},
            labels={str(k): str(v) for k, v in dict(labels).items()},
            base_contexts={str(k): str(v) for k, v in dict(raw.get("base_contexts") or {}).items()},
        )

    def validate(self) -> None:
        if not IMAGE_ID_RE.match(self.id):
            raise ValueError(
                "image id must be 1-64 characters of letters, digits, _, . or - "
                "and start with a letter or digit."
            )
        if not self.tag.strip():
            raise ValueError("image tag is required.")
        if not self.context_path.strip():
            raise ValueError("image context_path is required.")
        _normalize_dockerfile_path(self.dockerfile)
        for name, value in self.base_contexts.items():
            if (
                not re.fullmatch(r"[^\s=]+", name)
                or not value.startswith("docker-image://")
                or not re.fullmatch(r"\S+", value)
            ):
                raise ValueError(
                    "image base_contexts must map image references to docker-image:// references."
                )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def image_build_fingerprint(
    spec: ImageBuildSpec,
    *,
    context_identity: str,
    push: bool = False,
) -> str:
    """Return the exact immutable identity used for build single-flight."""
    spec.validate()
    if _UPLOADED_CONTEXT_IDENTITY_RE.fullmatch(context_identity) is None:
        raise ValueError("image builds require an uploaded content-addressed context")
    payload = {
        "build_args": dict(spec.build_args),
        "context_identity": context_identity,
        "dockerfile": _normalize_dockerfile_path(spec.dockerfile),
        "image_id": spec.id,
        "labels": dict(spec.labels),
        "push": bool(push),
        "tag": spec.tag,
        "version": 1,
    }
    if spec.base_contexts:  # Only then: every other build keeps its identity.
        payload["base_contexts"] = dict(spec.base_contexts)
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class _ImageRecordPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: StrictStr = ""
    tag: StrictStr = ""
    source: StrictStr = ""
    state: StrictStr = ""
    created_at: Any = None
    updated_at: Any = None
    labels: dict[StrictStr, StrictStr] = Field(default_factory=dict)
    pushed: StrictBool = False
    manifest_digest: StrictStr = ""


@dataclass(frozen=True)
class ImageRecord:
    id: str
    tag: str
    source: str
    state: str
    created_at: datetime
    updated_at: datetime
    labels: dict[str, str] = field(default_factory=dict)
    pushed: bool = False
    manifest_digest: str = ""

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ImageRecord":
        unsupported = sorted(
            set(raw) - set(cls.__dataclass_fields__) - {"available_to_sandboxes"}
        )
        if unsupported:
            raise ValueError("unsupported image record fields: " + ", ".join(unsupported))
        p = _ImageRecordPayload.model_validate(
            {k: v for k, v in raw.items() if k in cls.__dataclass_fields__ and v is not None}
        )
        created_at = parse_iso_datetime(p.created_at)
        updated_at = parse_iso_datetime(p.updated_at)
        if created_at is None or updated_at is None:
            raise ValueError("image record has invalid timestamps.")
        if not IMAGE_ID_RE.fullmatch(p.id):
            raise ValueError("image record has an invalid image id.")
        if not p.tag or not p.source or not p.state:
            raise ValueError("image record is missing tag, source, or state.")
        manifest_digest = normalize_manifest_digest(p.manifest_digest)
        if p.manifest_digest and not manifest_digest:
            raise ValueError("image record has an invalid manifest digest.")
        return cls(
            id=p.id,
            tag=p.tag,
            source=p.source,
            state=p.state,
            created_at=created_at,
            updated_at=updated_at,
            labels=dict(p.labels),
            pushed=p.pushed,
            manifest_digest=manifest_digest,
        )

    def to_dict(self) -> dict[str, Any]:
        raw = asdict(self)
        raw.update(
            created_at=self.created_at.isoformat(),
            updated_at=self.updated_at.isoformat(),
            available_to_sandboxes=self.pushed or self.source == "registry",
        )
        return raw

    @property
    def digest_ref(self) -> str:
        return canonical_image_digest_ref(self.tag, self.manifest_digest)


class _ImageBuildRecordPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    build_id: StrictStr = Field(min_length=1)
    image_id: StrictStr = Field(min_length=1)
    tag: StrictStr
    status: StrictStr = Field(min_length=1)
    created_at: StrictStr = Field(min_length=1)
    updated_at: StrictStr = Field(min_length=1)
    context_path: StrictStr
    dockerfile: StrictStr
    push: StrictBool
    command: list[StrictStr]
    push_command: list[StrictStr]
    exit_code: StrictInt | None
    push_exit_code: StrictInt | None
    error: StrictStr
    log_tail: StrictStr
    started_at: StrictStr
    finished_at: StrictStr
    image: dict[StrictStr, Any]
    timings: dict[StrictStr, Any]
    owner_pid: StrictInt = Field(ge=0)
    request_fingerprint: StrictStr
    queued_at: StrictStr = ""
    execution_started_at: StrictStr = ""
    admission_phase: StrictStr = ""
    environment_root: StrictStr = ""
    source_image: StrictStr = ""


@dataclass(frozen=True)
class ImageBuildRecord:
    build_id: str
    image_id: str
    tag: str
    status: str
    created_at: str
    updated_at: str
    context_path: str = ""
    dockerfile: str = "Dockerfile"
    push: bool = False
    command: tuple[str, ...] = ()
    push_command: tuple[str, ...] = ()
    exit_code: int | None = None
    push_exit_code: int | None = None
    error: str = ""
    log_tail: str = ""
    started_at: str = ""
    finished_at: str = ""
    image: dict[str, Any] = field(default_factory=dict)
    timings: dict[str, Any] = field(default_factory=dict)
    owner_pid: int = 0
    request_fingerprint: str = ""
    queued_at: str = ""
    execution_started_at: str = ""
    admission_phase: str = ""
    environment_root: str = ""
    source_image: str = ""

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ImageBuildRecord | None":
        try:
            p = _ImageBuildRecordPayload.model_validate(
                {
                    "queued_at": "",
                    "execution_started_at": "",
                    "admission_phase": "",
                    "environment_root": "",
                    "source_image": "",
                    **raw,
                }
            )
        except ValidationError:
            return None
        if p.admission_phase not in {"", "preparing_solving", "finishing", "released"}:
            return None
        values = p.model_dump() | {
            "command": tuple(p.command),
            "push_command": tuple(p.push_command),
        }
        return cls(**values)

    def to_dict(self) -> dict[str, Any]:
        raw = asdict(self)
        raw.update(command=list(self.command), push_command=list(self.push_command))
        if not self.admission_phase:
            raw.pop("admission_phase")
        if not self.environment_root:
            raw.pop("environment_root")
        if not self.source_image:
            raw.pop("source_image")
        return raw

    @property
    def terminal(self) -> bool:
        return self.status in BUILD_TERMINAL_STATES
