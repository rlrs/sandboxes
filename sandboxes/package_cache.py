"""Configuration schema for the build package cache served by ``ucloud-stored``."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
import re
from urllib import parse

_HOST = re.compile(r"[a-z0-9.-]+")


@dataclass(frozen=True)
class PackageCacheConfig:
    """``chunk_store.store_node.package_cache``."""
    listen: str  # host:port on the private network
    url: str  # how build sandboxes name it (their http_proxy)
    cache_dir: str
    max_bytes: int
    # Allowlisted host -> the upstream origin serving the same paths.
    upstreams: dict = field(default_factory=dict)
    index_seconds: int = 600
    # A GitHub token (read-only, public repositories) for /github/ git fetches; "" for none.
    github_token_file: str = ""

    @classmethod
    def from_dict(cls, raw):
        if not isinstance(raw, dict) or set(raw) - {f for f in cls.__dataclass_fields__}:
            raise ValueError("chunk_store.store_node.package_cache fields do not match schema")
        result = cls(**raw)
        host, _, port = result.listen.rpartition(":")
        if not host or not port.isdigit() or not 0 < int(port) < 65536:
            raise ValueError("package_cache.listen must be host:port")
        if not result.url.startswith("http://") or not Path(result.cache_dir).is_absolute():
            raise ValueError("package_cache.url must be http:// and cache_dir absolute")
        if type(result.max_bytes) is not int or result.max_bytes < 1024 ** 3:
            raise ValueError("package_cache.max_bytes must be at least 1 GiB")
        if type(result.index_seconds) is not int or not 0 <= result.index_seconds <= 86400:
            raise ValueError("package_cache.index_seconds must be 0-86400")
        if not isinstance(result.github_token_file, str) or (
                result.github_token_file and not Path(result.github_token_file).is_absolute()):
            raise ValueError("package_cache.github_token_file must be an absolute path or empty")
        if not isinstance(result.upstreams, dict) or not result.upstreams:
            raise ValueError("package_cache.upstreams must allowlist at least one host")
        for host, origin in result.upstreams.items():
            parsed = parse.urlsplit(origin) if isinstance(origin, str) else None
            if (not _HOST.fullmatch(host or "") or parsed is None or parsed.scheme not in ("http", "https")
                    or not parsed.hostname or parsed.path not in ("", "/") or parsed.query):
                raise ValueError(f"package_cache.upstreams[{host!r}] must map a host to an http(s) origin")
        return result

    def to_dict(self):
        return asdict(self)
