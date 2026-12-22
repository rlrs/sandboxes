"""C3.2 group create (docs/api.md).

``POST /v1/sandboxes:batch`` creates ``count`` ordinary sandboxes
``<group>-<i:04d>`` of one spec, resolved once; GET lists them and DELETE
deletes them. Members pack onto few workers, so each worker attaches the image
once: per worker one ensure, one intent transaction and one confirm. Rejected
members are re-planned elsewhere for GROUP_ROUNDS rounds; the rest become
pending demand with a retryable answer, and a repeat places only those.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import contextvars
from dataclasses import dataclass, replace
import hashlib
from http import HTTPStatus
import json
import re
from typing import Any, Callable

from ..models import NodeHeartbeat
from ..placement_choice import FleetView, PlacementRequest
from ..routing import SandboxGroup, SandboxGroupDeletedError, SandboxRoute
from ..sandbox import SandboxSpec, sandbox_spec_fingerprint
from .create import Created, CreateMember, CreatePlacement, placement_request
from .fleet import heartbeat_has_image

GROUP_PATH = "/v1/sandboxes:batch"
# A member id appends "-dddd", within the 64 characters of a sandbox id.
GROUP_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,58}$")
MAX_GROUP_SIZE = 512
GROUP_ROUNDS = 4
MAX_GROUP_DISPATCH = 32  # Member POSTs one group has in flight, over all its workers.
MEMBER_DELETE_CONCURRENCY = 8
UNFINISHED = frozenset({"pending", "creating"})


def group_budget(target_creates_per_node: int) -> int:
    """Members packed onto one worker: twice its create concurrency keeps its
    admission queue short; past 32 one attach no longer pays for the wait."""
    return min(32, 2 * target_creates_per_node)


@dataclass(frozen=True)
class GroupRequest:
    group_id: str
    count: int
    template: dict[str, Any]
    policy: str = "pack"

    @property
    def request_hash(self) -> str:
        """Identifies a retry: the client's spec and count, not the resolution."""
        raw = json.dumps([self.count, self.template], sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def member(self) -> SandboxSpec:
        return SandboxSpec.from_dict({**self.template, "id": f"{self.group_id}-0000"})


def parse_group_request(raw: object) -> GroupRequest:
    if not isinstance(raw, dict) or set(raw) - {"group_id", "count", "spec", "placement"}:
        raise ValueError("group payload is an object of group_id, count, spec and placement")
    group_id, count, template = raw.get("group_id"), raw.get("count"), raw.get("spec")
    if not isinstance(group_id, str) or not GROUP_ID_RE.match(group_id):
        raise ValueError("group_id must be 1-59 characters of [A-Za-z0-9_.-], starting alphanumeric")
    if isinstance(count, bool) or not isinstance(count, int) or not 1 <= count <= MAX_GROUP_SIZE:
        raise ValueError(f"count must be an integer from 1 to {MAX_GROUP_SIZE}")
    if not isinstance(template, dict) or "id" in template:
        raise ValueError("spec must be a sandbox spec object without id")
    if raw.get("placement", "pack") not in ("pack", "spread"):
        raise ValueError("placement must be pack or spread")
    request = GroupRequest(group_id, count, dict(template), raw.get("placement", "pack"))
    spec = request.member()
    if spec.environment_root is not None:
        raise ValueError("environment_root is set by the gateway, not by clients")
    spec.validate()
    return request


# placement_queue finishes a group command whose 503 delivered members (same name there).
GROUP_DELIVERED_HEADER = "X-UCloud-Group-Delivered"


def _result(member_id: str, status: str, route: SandboxRoute | None = None, **extra: Any) -> dict[str, Any]:
    owner = {"generation": route.generation, "node_id": route.node_id} if route is not None else {}
    return {"id": member_id, "status": status, **owner, **extra}


def _conflict(member_id: str) -> dict[str, Any]:
    return _result(member_id, "conflict", error="sandbox already exists with a different spec")


class GroupCreate:
    """Shares the per-process overlay and chooser of the single create path."""

    def __init__(self, creates: CreatePlacement, *, target_creates_per_node: int) -> None:
        self.creates, self.store = creates, creates.routing_store
        self.budget = group_budget(target_creates_per_node)

    def create(
        self, ex: Any, group: SandboxGroup, policy: str, root: Any,
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        ids = group.member_ids()
        template = SandboxSpec.from_dict({**group.spec, "id": ids[0]})
        routes = self.store.sandbox_routes_by_id_readonly(ids)
        results: dict[str, dict[str, Any]] = {}
        unplaced: list[CreateMember] = []
        replays: dict[str, list[CreateMember]] = {}
        for sid in ids:
            spec = replace(template, id=sid)
            route = routes.get(sid)
            if route is None and spec.id not in group.placed:
                unplaced.append(CreateMember(spec))
            elif route is None or route.delete_operation_id:  # Deleted since the group confirmed it.
                results[spec.id] = _result(spec.id, "deleted")
            elif route.spec_hash != sandbox_spec_fingerprint(spec):
                results[spec.id] = _conflict(spec.id)
            elif route.state.lower() in {"creating", "unknown"}:
                # An ambiguous earlier attempt: replay that incarnation where it is.
                replays.setdefault(route.job_id, []).append(CreateMember(spec, route, replay=True))
            else:
                results[spec.id] = _result(spec.id, route.state.lower(), route)
        request = placement_request(template)
        root.set_attribute("sandbox.group.unplaced", len(unplaced))
        excluded: set[str] = set()
        reason = ""
        for round_index in range(GROUP_ROUNDS):
            if not unplaced and not replays:
                break
            view = self.creates.view()
            try:
                planned, unplaced = self._plan(view, request, unplaced, excluded, policy, group, results)
            except SandboxGroupDeletedError:
                for member in unplaced:  # Delete owns any intents already written.
                    if member.route is not None:
                        self.creates.release(member.route)
                results.update({sid: _result(sid, "deleted") for sid in ids})
                unplaced = []
                break

            # Fresh placements and replays on the same worker share its image check.
            ready = {node.job_id: node for node in view.nodes}
            for job_id, members in replays.items():
                if job_id in ready:
                    planned.setdefault(job_id, []).extend(members)
                else:
                    results.update({m.id: _result(m.id, "creating", m.route) for m in members})
            replays.clear()
            if not planned:
                break
            batches = [(ready[job_id], members) for job_id, members in planned.items()]
            for outcome, rejected in self._run(ex, group, batches):
                results.update(outcome)
                for member, reason in rejected:
                    excluded.add(member.route.job_id)
                    unplaced.append(member)
            root.set_attribute("sandbox.group.rounds", round_index + 1)
        if unplaced:
            results.update(self._leave_pending(group, unplaced, reason or "no_ready_node"))
        members = [results[sid] for sid in ids]
        counts: dict[str, int] = {}
        for item in members:
            counts[item["status"]] = counts.get(item["status"], 0) + 1
        created = any(item.get("sandbox") for item in members)
        if created:
            self.creates.registry_refs.record_image_used(request.image)
        root.set_attribute("sandbox.group.counts", json.dumps(counts, sort_keys=True))
        payload: dict[str, Any] = {
            "group": {"id": group.group_id, "count": group.count, "state": group.state,
                      "image": request.image, "placement": policy},
            "sandboxes": members, "counts": counts,
        }
        if counts.get("conflict") or counts.get("failed"):
            status = HTTPStatus.CONFLICT if counts.get("conflict") else HTTPStatus.BAD_GATEWAY
            return status, {**payload, "retryable": False}, {}
        if any(counts.get(status) for status in UNFINISHED):
            root.status = "deferred"
            return HTTPStatus.SERVICE_UNAVAILABLE, {
                **payload, "error": "some group members are not placed yet; repeat the request",
                "error_code": reason or "sandbox_group_incomplete", "retryable": True,
            }, {"Retry-After": "1", "X-UCloud-Sandbox-Retryable": "true",
                # The queue finishes a command that delivered members, rather than requeue it.
                GROUP_DELIVERED_HEADER: str(sum(bool(item.get("sandbox")) for item in members))}
        return (HTTPStatus.CREATED if created else HTTPStatus.OK), payload, {}

    def _plan(
        self, view: FleetView, request: PlacementRequest, members: list[CreateMember],
        excluded: set[str], policy: str, group: SandboxGroup, results: dict[str, dict[str, Any]],
    ) -> tuple[dict[str, list[CreateMember]], list[CreateMember]]:
        """Pack ``members`` and write each worker's intents in one transaction.
        Returns the batches and the members the view fits nowhere."""

        if not members:
            return {}, []
        require_digest = self.creates.registry_refs.requires_digest_identity(request.image)
        resident = frozenset(
            node.job_id for node in view.nodes
            if heartbeat_has_image(node, request.image, require_digest=require_digest)
        )
        with self.creates.chooser.planning:  # The plan and its holds at once: concurrent groups see them.
            slices = self.creates.chooser.plan_group(
                view, replace(
                    request, excluded_job_ids=frozenset(excluded),
                    residency={node.node_id: 1.0 for node in view.nodes if node.job_id in resident},
                ), len(members), per_node_budget=self.budget, policy=policy, include_job_ids=resident,
            )
            holds = [(item.heartbeat.job_id, self.creates.overlay.hold(item.heartbeat, request))
                     for item in slices for _member in range(item.count)]
        batches = {}
        try:
            for item in slices:
                chosen, members = members[:item.count], members[item.count:]
                placed = self.creates.assign(chosen, item.heartbeat, request, group_id=group.group_id)
                for member in set(chosen).difference(placed):
                    # Another request won this id, or the route changed during a move.
                    results[member.id] = (_conflict(member.id) if member.route is None
                                          else _result(member.id, "creating", member.route))
                if placed:
                    batches[item.heartbeat.job_id] = placed
            return batches, members
        finally:
            for hold in holds:
                self.creates.overlay.release(*hold)

    def _run(self, ex: Any, group: SandboxGroup,
             batches: list[tuple[NodeHeartbeat, list[CreateMember]]]) -> list[Any]:
        """Each worker's batch on its own thread; member POSTs share one pool."""

        width = min(MAX_GROUP_DISPATCH, sum(len(members) for _node, members in batches))
        with ThreadPoolExecutor(len(batches)) as workers, ThreadPoolExecutor(width) as posts:
            return [future.result() for future in [
                workers.submit(in_context(self._run_batch), ex, group, shared, members, posts)
                for shared, members in batches
            ]]

    def _run_batch(
        self, ex: Any, group: SandboxGroup, shared: NodeHeartbeat,
        members: list[CreateMember], posts: ThreadPoolExecutor,
    ) -> tuple[dict[str, dict[str, Any]], list[tuple[CreateMember, str]]]:
        """One image check and confirmation transaction for all members on a worker."""
        results: dict[str, dict[str, Any]] = {}
        rejected: list[tuple[CreateMember, str]] = []
        try:
            outcomes = self.creates.dispatch(ex, shared, members, group_id=group.group_id, posts=posts)
        except SandboxGroupDeletedError:
            return {m.id: _result(m.id, "deleted") for m in members}, []
        accepted: list[tuple[CreateMember, Created]] = []
        for member, result in outcomes.items():
            if isinstance(result, Created):
                accepted.append((member, result))
            elif result.kind == "rejected":
                rejected.append((member, result.reason))
            elif result.kind == "image_failed":
                results[member.id] = _result(member.id, "failed", error_code="image_pull_failed",
                                             pull=result.response.json())
            elif result.kind == "failed":
                results[member.id] = _result(member.id, "failed", status_code=int(result.response.status),
                                             error=result.response.json().get("error") or "node create failed")
            else:
                results[member.id] = _result(member.id, "creating", member.route, error_code=result.reason)
        if accepted:
            confirmed = self.store.confirm_creates(
                [receipt.route for _, receipt in accepted], group_id=group.group_id,
            )
            for (member, receipt), route in zip(accepted, confirmed, strict=True):
                if route is None:
                    ex.delete_unowned_create(receipt.route)
                    results[member.id] = _result(member.id, "deleted")
                else:
                    self.creates.scheduled(member, route)
                    results[member.id] = _result(member.id, route.state.lower(), route, sandbox=receipt.record)
        return results, rejected

    def _leave_pending(
        self, group: SandboxGroup, members: list[CreateMember], reason: str,
    ) -> dict[str, dict[str, Any]]:
        try:
            deferred, _ = self.creates.release_intents(members, reason, group_id=group.group_id)
        except SandboxGroupDeletedError:
            return {m.id: _result(m.id, "deleted") for m in members}
        return {
            m.id: (_result(m.id, "pending", error_code=reason) if m.id in deferred
                   else _result(m.id, "creating", m.route))
            for m in members
        }

    def status(self, group_id: str) -> tuple[int, dict[str, Any]]:
        group = self.store.sandbox_group(group_id)
        if group is None:
            return HTTPStatus.NOT_FOUND, {"error": "sandbox group not found"}
        return HTTPStatus.OK, self._members(group)

    def _members(self, group: SandboxGroup) -> dict[str, Any]:
        routes = self.store.sandbox_routes_by_id_readonly(group.member_ids())
        absent = "pending" if group.state == "active" else "deleted"
        return {
            "group": {"id": group.group_id, "count": group.count, "state": group.state,
                      "image": group.spec.get("image", "")},
            "sandboxes": [
                _result(member, routes[member].state.lower(), routes[member]) if member in routes
                else _result(member, "deleted" if member in group.placed else absent)
                for member in group.member_ids()
            ],
        }

    def delete(
        self,
        delete_sandbox: Callable[[str], tuple[int, dict[str, Any]]],
        group_id: str,
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        """Refuse the group further intents, then delete each member through
        the gateway's own single-sandbox delete."""

        group = self.store.delete_sandbox_group(group_id)
        if group is None:
            return HTTPStatus.NOT_FOUND, {"error": "sandbox group not found"}, {}
        routed = sorted(self.store.sandbox_routes_by_id_readonly(group.member_ids()))
        with ThreadPoolExecutor(MEMBER_DELETE_CONCURRENCY) as pool:
            answers = list(pool.map(in_context(delete_sandbox), routed))
        outcomes = [{"id": member, "status_code": status, **({"error": body.get("error")} if status >= 300 else {})}
                    for member, (status, body) in zip(routed, answers)]
        payload = {**self._members(group), "deleted": outcomes}
        if any(item["status_code"] >= 300 and item["status_code"] != HTTPStatus.NOT_FOUND for item in outcomes):
            return HTTPStatus.SERVICE_UNAVAILABLE, {**payload, "retryable": True}, {
                "Retry-After": "1", "X-UCloud-Sandbox-Retryable": "true"}
        return HTTPStatus.OK, payload, {}


def in_context(function: Callable[..., Any]) -> Callable[..., Any]:
    """Run on a pool thread in a copy of the caller's context: its trace span
    and, on the placement worker, the durable command claim."""

    context = contextvars.copy_context()
    return lambda *args, **kwargs: context.copy().run(function, *args, **kwargs)
