"""Host-owned relay routing configuration and virtual IP allocation."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import ipaddress
import re
from typing import Sequence

from .network_policy import RELAY_NAME, SandboxNetworkPolicy

NETWORK_CIDR = ipaddress.IPv4Network("100.96.0.0/16")
SANDBOX_NETWORK = "100.96.0.0/16"


class DirectNetworkError(RuntimeError):
    pass


@dataclass(frozen=True)
class DirectNetworkTcpEgress:
    address: str
    port: int

    @classmethod
    def parse(cls, value: str) -> DirectNetworkTcpEgress:
        raw_address, separator, raw_port = value.rpartition(":")
        if not separator or not raw_address or not raw_port:
            raise ValueError("direct network TCP egress must use the IPv4:port form")
        try:
            port = int(raw_port)
        except ValueError as exc:
            raise ValueError("direct network TCP egress must use the HOST:port form") from exc
        if not 1 <= port <= 65535:
            raise ValueError("direct network TCP egress port must be in 1..65535")
        try:
            address = str(ipaddress.IPv4Address(raw_address))
        except ValueError:
            address = raw_address.rstrip(".").lower()
            if (
                len(address) > 253
                or not re.fullmatch(
                    r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
                    r"(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*",
                    address,
                )
            ):
                raise ValueError(
                    "direct network TCP egress must use the IPv4-or-DNS:port form"
                )
        return cls(address=address, port=port)

    def endpoint(self) -> str:
        return f"{self.address}:{self.port}"

    @property
    def is_dynamic(self) -> bool:
        try:
            ipaddress.IPv4Address(self.address)
        except ValueError:
            return True
        return False


def relay_ipv4_addresses(addresses: Sequence[str]) -> tuple[str, ...]:
    resolved = tuple(sorted({str(ipaddress.IPv4Address(ip)) for ip in addresses}))
    for value in resolved:
        ip = ipaddress.IPv4Address(value)
        if (
            ip.is_loopback
            or ip.is_link_local
            or ip.is_multicast
            or ip.is_unspecified
            or ip.is_reserved
        ):
            raise ValueError("relay must resolve to a remote unicast IPv4 endpoint")
        if ip in ipaddress.IPv4Network(SANDBOX_NETWORK):
            raise ValueError("relay cannot resolve to a sandbox network address")
    return resolved


@dataclass(frozen=True)
class NetworkRelay:
    name: str
    host: str
    port: int

    @classmethod
    def parse(cls, name: str, endpoint: str) -> NetworkRelay:
        if not isinstance(name, str) or not RELAY_NAME.fullmatch(name):
            raise ValueError("network relay names must match [a-z][a-z0-9-]{0,31}")
        if not isinstance(endpoint, str):
            raise ValueError("network relay endpoints must be HOST:PORT strings")
        parsed = DirectNetworkTcpEgress.parse(endpoint)
        if not parsed.is_dynamic:
            relay_ipv4_addresses((parsed.address,))
        return cls(name, parsed.address, parsed.port)

    @property
    def endpoint(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def virtual_ip(self) -> str:
        try:
            return str(ipaddress.IPv4Address(self.host))
        except ValueError:
            slot = int.from_bytes(
                hashlib.sha256(self.name.encode()).digest()[:4], "big"
            )
            return str(ipaddress.IPv4Address("198.18.0.0") + (slot % 131070 + 1))

    @property
    def capability(self) -> str:
        return SandboxNetworkPolicy.relay_only(self.name).capability


def parse_network_relays(raw: object) -> dict[str, NetworkRelay]:
    if not isinstance(raw, dict) or len(raw) > 64:
        raise ValueError(
            "network_relays must be an object with at most 64 named endpoints"
        )
    return {name: NetworkRelay.parse(name, endpoint) for name, endpoint in raw.items()}
