"""Configuration schema for the build package cache served by ``ucloud-stored``."""
from __future__ import annotations

from dataclasses import asdict, field
from pathlib import Path
import re
from typing import Annotated
from urllib import parse

from pydantic import Field, StrictInt, StrictStr, field_validator
from pydantic.dataclasses import dataclass

from .validation import STRICT_CONFIG, validate_dict

_HOST = re.compile(r"[a-z0-9.-]+")


@dataclass(frozen=True, config=STRICT_CONFIG)
class PackageCacheConfig:
    """``chunk_store.store_node.package_cache``."""
    listen: StrictStr  # host:port on the private network
    url: StrictStr  # how build sandboxes name it (their http_proxy)
    cache_dir: StrictStr
    max_bytes: Annotated[StrictInt, Field(ge=1024 ** 3)]
    # Allowlisted host -> the upstream origin serving the same paths.
    upstreams: dict[StrictStr, StrictStr] = field(default_factory=dict)
    index_seconds: Annotated[StrictInt, Field(ge=0, le=86400)] = 600
    # A GitHub token (read-only, public repositories) for /github/ git fetches; "" for none.
    github_token_file: StrictStr = ""

    @field_validator("listen")
    @classmethod
    def _validate_listen(cls, value: str) -> str:
        host, _, port = value.rpartition(":")
        if not host or not port.isdigit() or not 0 < int(port) < 65536:
            raise ValueError("package_cache.listen must be host:port")
        return value

    @field_validator("url")
    @classmethod
    def _validate_url(cls, value: str) -> str:
        if not value.startswith("http://"):
            raise ValueError("package_cache.url must be http://")
        return value

    @field_validator("cache_dir")
    @classmethod
    def _validate_cache_dir(cls, value: str) -> str:
        if not Path(value).is_absolute():
            raise ValueError("package_cache.cache_dir must be absolute")
        return value

    @field_validator("github_token_file")
    @classmethod
    def _validate_token_file(cls, value: str) -> str:
        if value and not Path(value).is_absolute():
            raise ValueError("package_cache.github_token_file must be an absolute path or empty")
        return value

    @field_validator("upstreams")
    @classmethod
    def _validate_upstreams(cls, value: dict[str, str]) -> dict[str, str]:
        if not value:
            raise ValueError("package_cache.upstreams must allowlist at least one host")
        for host, origin in value.items():
            parsed = parse.urlsplit(origin)
            if (not _HOST.fullmatch(host or "") or parsed.scheme not in ("http", "https")
                    or not parsed.hostname or parsed.path not in ("", "/") or parsed.query):
                raise ValueError(f"package_cache.upstreams[{host!r}] must map a host to an http(s) origin")
        return value

    @classmethod
    def from_dict(cls, raw):
        return validate_dict(cls, raw, label="chunk_store.store_node.package_cache")

    def to_dict(self):
        return asdict(self)
