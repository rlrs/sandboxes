"""Explicit I/O ports for the autoscaler reconcile cycle."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from ..models import NodeHeartbeat, ProviderInstance


@dataclass(frozen=True)
class AutoscalerPorts:
    """I/O boundary injected into the autoscaler reconcile loop.

    All network, SSH, token-file, and CLI-adapter effects cross through these
    callables so the reconcile workflow stays decoupled from global transport
    helpers and testable without private monkey-patching.
    """

    load_instances: Callable[..., list[ProviderInstance]]
    read_required_token_file: Callable[[Any, str], str]
    post_node_drain: Callable[..., dict[str, Any]]
    post_gateway_migration: Callable[..., dict[str, Any]]
    post_gateway_detach: Callable[..., dict[str, Any]]
    delete_gateway_sandbox: Callable[..., dict[str, Any]]
    delete_node_sandbox: Callable[..., dict[str, Any]]
    probe_nodes: Callable[
        [dict[str, NodeHeartbeat], str | None, int],
        dict[str, tuple[NodeHeartbeat | None, bool]],
    ]
    vm_init_options_for_node: Callable[..., Any]
    apply_bootstrap_requirements: Callable[[Any], Any]
    execute_bootstrap_phase: Callable[..., tuple[dict[str, Any], list[dict[str, Any]]]]
    compute_provider_from_args: Callable[..., Any]
    node_to_dict: Callable[[Any], dict[str, Any]]
    scale_decision_to_dict: Callable[[Any], dict[str, Any]]
    dashboard_scale_policy_to_dict: Callable[[Any], dict[str, Any]]
    vm_bootstrap_intent_to_dict: Callable[[Any], dict[str, Any]]
    apply_soft_drain: Callable[..., tuple[dict[str, Any], list[dict[str, Any]]]] | None = None
    replay_pending_deletes: Callable[..., list[dict[str, Any]]] | None = None
    delete_stuck_starts: Callable[..., list[dict[str, Any]]] | None = None
    quarantine_unverified_guests: Callable[..., tuple[list[ProviderInstance], dict[str, NodeHeartbeat]]] | None = None
    pending_delete_timeout_seconds: float = 30.0
