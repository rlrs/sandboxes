from __future__ import annotations

from dataclasses import dataclass
import ipaddress
from typing import Annotated, TypeAlias
from urllib.parse import urlsplit

from pydantic import Field, StrictBool, StringConstraints, field_validator, model_validator, with_config

from ...validation import PosInt, STRICT_CONFIG, validate_dict
from ..base import ProviderConfiguration


DEFAULT_HETZNER_API_BASE_URL = "https://api.hetzner.cloud/v1"
DEFAULT_HETZNER_API_TOKEN_ENV = "HETZNER_API_KEY"
RequiredString = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]
HetznerImage: TypeAlias = PosInt | RequiredString


@with_config(STRICT_CONFIG)
@dataclass(frozen=True)
class HetznerSettings:
    """Exact provider-owned configuration for Hetzner Cloud compute."""

    project_name: RequiredString
    network_id: PosInt
    sandbox_image: HetznerImage
    builder_image: HetznerImage
    api_token_env: Annotated[RequiredString, Field(pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$")] = DEFAULT_HETZNER_API_TOKEN_ENV
    api_base_url: RequiredString = DEFAULT_HETZNER_API_BASE_URL
    location: RequiredString = "hel1"
    sandbox_server_type: RequiredString = "cpx62"
    builder_server_type: RequiredString = "cpx62"
    ssh_user: Annotated[RequiredString, Field(pattern=r"^[a-z_][a-z0-9_-]{0,31}$")] = "root"
    ssh_key_ids: tuple[PosInt, ...] = ()
    firewall_ids: tuple[PosInt, ...] = ()
    placement_group_id: PosInt | None = None
    enable_ipv4: StrictBool = False
    enable_ipv6: StrictBool = False
    enable_private_egress: StrictBool = False
    private_dns_servers: tuple[RequiredString, ...] = ("1.1.1.1", "8.8.8.8")

    @classmethod
    def from_provider(cls, provider: ProviderConfiguration) -> "HetznerSettings":
        values = provider.settings_for("hetzner", cls, scope="project_name")
        if values.get("placement_group_id") == "":
            del values["placement_group_id"]
        return validate_dict(cls, {"project_name": provider.scope_id, **values})

    @field_validator("ssh_key_ids", "firewall_ids", "private_dns_servers", mode="before")
    @classmethod
    def _list(cls, value: object) -> object:
        if not isinstance(value, (list, tuple)):
            raise ValueError("must be a list")
        return value

    @field_validator("private_dns_servers")
    @classmethod
    def _dns(cls, servers: tuple[str, ...]) -> tuple[str, ...]:
        addresses = [ipaddress.IPv4Address(item) for item in servers]
        if not addresses or any(addr.is_unspecified or addr.is_multicast for addr in addresses):
            raise ValueError("must contain usable IPv4 addresses")
        return tuple(map(str, addresses))

    @field_validator("ssh_key_ids", "firewall_ids", "private_dns_servers")
    @classmethod
    def _distinct(cls, values: tuple) -> tuple:
        if len(values) != len(set(values)):
            raise ValueError("cannot contain duplicates")
        return values

    @field_validator("api_base_url")
    @classmethod
    def _api_base_url(cls, value: str) -> str:
        url = value.rstrip("/")
        parsed = urlsplit(url)
        if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
                or parsed.password is not None or parsed.query or parsed.fragment):
            raise ValueError("provider hetzner api_base_url must be a safe HTTPS URL")
        return url

    @model_validator(mode="after")
    def _validate_network(self) -> "HetznerSettings":
        if not self.ssh_key_ids:
            raise ValueError("provider hetzner ssh_key_ids must contain at least one key")
        if self.enable_ipv4 or self.enable_ipv6:
            if not self.firewall_ids:
                raise ValueError("provider hetzner public networking requires at least one firewall_id")
            if self.enable_private_egress:
                raise ValueError("provider hetzner private egress cannot be combined with public networking")
        return self
