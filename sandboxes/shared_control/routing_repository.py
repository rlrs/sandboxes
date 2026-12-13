"""Compatibility re-exports for the unified PostgreSQL RoutingStore."""

from __future__ import annotations

from ..routing import PlacementCommandRejected
from .routing_store import RoutingStore
from .routing_tx import _Row, _begun, init_routing_authority

PostgresRoutingStore = RoutingStore

__all__ = [
    "PlacementCommandRejected",
    "PostgresRoutingStore",
    "RoutingStore",
    "_Row",
    "_begun",
    "init_routing_authority",
]
