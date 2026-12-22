from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path
import time
from typing import Any, Callable, Sequence

from ...models import ProviderInstance
from ...providers.base import (
    InstanceBootstrapAccess,
    InstanceCreateIntent,
    ProviderError,
    ProviderMutationResult,
)
from .api import SessionStore, UCloudClient, UCloudError, UCloudHttpError
from .bootstrap import bootstrap_access
from .payloads import (
    DEFAULT_VM_DISK_GB,
    VmApplicationRef,
    VmProductRef,
    VmSubmissionOptions,
    VmTimeAllocation,
    bulk_submission_payload,
)
from .models import instance_from_payload


@dataclass(frozen=True)
class UCloudCreateProfile:
    private_network_id: str | None
    require_private_network: bool = True
    product: VmProductRef = VmProductRef()
    application: VmApplicationRef = VmApplicationRef()
    disk_gb: int = DEFAULT_VM_DISK_GB
    time_allocation: VmTimeAllocation = VmTimeAllocation()
    ssh_enabled: bool = False
    allow_duplicate_job: bool = False


class UCloudJobProvider:
    """Shared UCloud session and job operations. Each job type defines proof of success."""

    _private_network_ids: frozenset[str] = frozenset()
    _allocation_preflight = False
    _create_errors = ("UCloud explicitly rejected the create operation",
                      "UCloud response did not prove whether the create operation applied")
    _terminate_errors = ("UCloud explicitly rejected the terminate operation",
                         "UCloud response did not prove whether the terminate operation applied")

    def __init__(
        self, project_id: str, client: UCloudClient | None,
        session_file: str | Path | None, client_factory: Callable[[SessionStore], UCloudClient],
        deployment_id: str,
    ) -> None:
        if not project_id.strip():
            raise ValueError("UCloud project id is required")
        self.scope_id = project_id.strip()
        self._client = client
        self._session_file = Path(session_file) if session_file is not None else None
        self._client_factory = client_factory
        self._deployment_id = deployment_id.strip()

    @property
    def client(self) -> UCloudClient:
        if self._client is None:
            if self._session_file is None:
                raise ValueError(
                    "UCloud session file is required for provider API calls"
                )
            self._client = self._client_factory(SessionStore(self._session_file))
        return self._client

    def _browse(self, **filters: str) -> list[ProviderInstance]:
        try:
            jobs = self.client.browse_all_jobs(self.scope_id, include_application=False, **filters)
        except UCloudError as exc:
            raise ProviderError(str(exc)) from exc
        return [self.decode_instance(item) for item in jobs if self._payload_is_managed(item)]

    def _payload_is_managed(self, payload: dict[str, Any]) -> bool:
        raise NotImplementedError

    def decode_instance(self, payload: dict[str, Any]) -> ProviderInstance:
        return instance_from_payload(payload)

    def retrieve_instance(self, instance_id: str, *, include_updates: bool = True) -> ProviderInstance:
        try:
            job = self.client.retrieve_job(self.scope_id, instance_id, include_updates=include_updates)
        except UCloudError as exc:
            raise ProviderError(str(exc)) from exc
        return self.decode_instance(job)

    def bootstrap_access(self, instance: ProviderInstance) -> InstanceBootstrapAccess:
        return bootstrap_access(instance, private_network_ids=self._private_network_ids)

    def create(self, request: dict[str, Any]) -> ProviderMutationResult:
        try:
            response = self.client.submit_jobs(self.scope_id, request)
        except UCloudHttpError as exc:
            preflight = self._allocation_preflight and single_create_allocation_rejection(request, exc)
            return _http_error_result(exc, preflight=preflight)
        except Exception as exc:
            return ProviderMutationResult(status="uncertain", error=str(exc))
        ids = _response_instance_ids(response)
        if not self._create_confirmed(ids):
            ids = ()
        return _mutation_result(response, ids, self._create_errors)

    def _create_confirmed(self, ids: tuple[str, ...]) -> bool:
        return bool(ids)

    def terminate(self, instance_ids: tuple[str, ...]) -> ProviderMutationResult:
        try:
            response = self.client.terminate_jobs(self.scope_id, instance_ids)
        except UCloudHttpError as exc:
            return _http_error_result(exc)
        except Exception as exc:
            return ProviderMutationResult(status="uncertain", error=str(exc))
        confirmed = self._termination_confirmed(instance_ids, response)
        return _mutation_result(response, instance_ids if confirmed else (), self._terminate_errors)

    def _termination_confirmed(self, ids: tuple[str, ...], response: dict[str, Any]) -> bool:
        return set(ids).issubset(_response_instance_ids(response))


class UCloudProvider(UCloudJobProvider):
    """Translate the provider-neutral autoscaler contract to SDU UCloud."""

    kind = "ucloud"
    _allocation_preflight = True
    # Readiness-derived SUSPENDED is ambiguous, including after RUNNING.
    # Recover capacity through authenticated guest continuity, never deletion.
    requires_continuity_history = True
    requires_guest_continuity = True
    _active_job_states = ("IN_QUEUE", "RUNNING", "SUSPENDED")

    def __init__(
        self,
        project_id: str,
        client: UCloudClient | None = None,
        *,
        session_file: str | Path | None = None,
        client_factory: Callable[[SessionStore], UCloudClient] = UCloudClient,
        sandbox_profile: UCloudCreateProfile,
        builder_profile: UCloudCreateProfile,
        deployment_id: str = "",
        full_inventory_refresh_seconds: float = 300.0,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        super().__init__(project_id, client, session_file, client_factory, deployment_id)
        self._profiles = {"sandbox": sandbox_profile, "builder": builder_profile}
        self._private_network_ids = frozenset(
            p.private_network_id for p in self._profiles.values() if p.private_network_id
        )
        self._full_inventory_refresh_seconds = max(
            1.0, float(full_inventory_refresh_seconds)
        )
        self._monotonic = monotonic
        self._inventory_by_id: dict[str, ProviderInstance] = {}
        self._recent_terminal_by_id: dict[str, ProviderInstance] = {}
        self._last_full_inventory_at: float | None = None
        self._force_full_inventory = True
        self._awaiting_instance_ids: set[str] = set()
        self._discovery_retry_until = 0.0

    def list_instances(self) -> list[ProviderInstance]:
        now = self._monotonic()
        if self._full_inventory_due(now):
            self._replace_from_full_inventory(self._browse())
            self._last_full_inventory_at = now
            self._force_full_inventory = False
        elif self._inventory_by_id:
            active = [job for state in self._active_job_states for job in self._browse(filter_state=state)]
            self._replace_active_inventory(active)
        return [*self._inventory_by_id.values(), *self._recent_terminal_by_id.values()]

    def _full_inventory_due(self, now: float) -> bool:
        if self._awaiting_instance_ids and now <= self._discovery_retry_until:
            return True
        if now > self._discovery_retry_until:
            self._awaiting_instance_ids.clear()
        return bool(
            self._force_full_inventory
            or self._last_full_inventory_at is None
            or now - self._last_full_inventory_at
            >= self._full_inventory_refresh_seconds
        )

    def _replace_from_full_inventory(self, observed: list[ProviderInstance]) -> None:
        previous_active_ids = set(self._inventory_by_id)
        self._awaiting_instance_ids.difference_update(item.id for item in observed)
        self._inventory_by_id = {
            item.id: item for item in observed if not item.is_final
        }
        self._recent_terminal_by_id = {
            item.id: item
            for item in observed
            if item.is_final and item.id in previous_active_ids
        }

    def _replace_active_inventory(self, observed: list[ProviderInstance]) -> None:
        previous = self._inventory_by_id
        active = {item.id: item for item in observed if not item.is_final}
        vanished_ids = set(previous) - set(active)
        terminals = dict(self._recent_terminal_by_id)
        for instance_id in vanished_ids:
            try:
                terminal = self.retrieve_instance(instance_id, include_updates=False)
            except ProviderError:
                # Preserve the last non-terminal observation until a full census
                # can safely establish whether the job vanished or the narrow
                # provider query was transiently incomplete.
                active[instance_id] = previous[instance_id]
                continue
            if terminal.is_final:
                terminals[instance_id] = terminal
            else:
                active[instance_id] = terminal
        self._inventory_by_id = active
        self._recent_terminal_by_id = terminals

    def _payload_is_managed(self, payload: dict[str, Any]) -> bool:
        if not self._deployment_id:
            return True
        specification = payload.get("specification")
        labels = specification.get("labels") if isinstance(specification, dict) else None
        return bool(
            isinstance(labels, dict)
            and labels.get("ucloud-sandboxes/deployment") == self._deployment_id
            and (
                labels.get("ucloud-sandboxes/node") == "true"
                or labels.get("ucloud-sandboxes/builder") == "true"
            )
        )

    def instance_is_eligible(self, instance: ProviderInstance) -> bool:
        return not self._private_network_ids or not self._private_network_ids.isdisjoint(instance.private_network_ids)

    def render_create_request(
        self,
        intents: Sequence[InstanceCreateIntent],
    ) -> dict[str, Any]:
        options: list[VmSubmissionOptions] = []
        for intent in intents:
            profile = self._profiles[intent.role]
            if profile.require_private_network and not profile.private_network_id:
                raise ValueError(
                    "UCloud private network id is required for autoscaled nodes"
                )
            product = (
                replace(profile.product, id=intent.product_id)
                if intent.product_id
                else profile.product
            )
            options.append(
                VmSubmissionOptions(
                    name=intent.name,
                    hostname=intent.node_id,
                    private_network_id=profile.private_network_id,
                    product=product,
                    application=profile.application,
                    disk_gb=intent.disk_gb or profile.disk_gb,
                    time_allocation=profile.time_allocation,
                    ssh_enabled=profile.ssh_enabled,
                    allow_duplicate_job=profile.allow_duplicate_job,
                    labels=intent.labels,
                )
            )
        return bulk_submission_payload(options)

    def _create_confirmed(self, ids: tuple[str, ...]) -> bool:
        return len(ids) == 1

    def create(self, request: dict[str, Any]) -> ProviderMutationResult:
        result = super().create(request)
        if result.status == "accepted":
            self._force_full_inventory = True
            self._awaiting_instance_ids.update(result.instance_ids)
            self._discovery_retry_until = self._monotonic() + 60.0
        return result


def _mutation_result(
    response: dict[str, Any], ids: tuple[str, ...], errors: tuple[str, str],
) -> ProviderMutationResult:
    rejected, uncertain = errors
    if _response_is_rejection(response):
        return ProviderMutationResult(status="rejected", response=response, error=rejected)
    if ids:
        return ProviderMutationResult(status="accepted", instance_ids=ids, response=response)
    return ProviderMutationResult(status="uncertain", response=response, error=uncertain)


def single_create_allocation_rejection(request: dict[str, Any], exc: UCloudHttpError) -> bool:
    """Recognize the allocation preflight failure before ResourceCreate.

    UCloud checks allocations before creating a job, but reports a wallet
    lookup failure as HTTP 502. Only a single-item create is safe: a bulk call
    can already have created preceding items. Other 5xx/transport failures
    remain ambiguous and must never be automatically replayed.
    """
    items = request.get("items")
    if (exc.method != "POST" or exc.path != "/api/jobs" or exc.status != 502
            or not isinstance(exc.payload, dict) or exc.payload.get("statusCode") != 502
            or not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict)):
        return False
    product = items[0].get("product")
    if not isinstance(product, dict):
        return False
    category = product.get("category") or product.get("provider")
    reason = exc.payload.get("why")
    return bool(isinstance(category, str) and category and isinstance(reason, str)
                and reason.casefold() ==
                f"could not validate that you have access to '{category}' - try again later".casefold())


def _http_error_result(exc: UCloudHttpError, *, preflight: bool = False) -> ProviderMutationResult:
    rejected = preflight or (400 <= exc.status < 500 and exc.status not in {408, 425, 429})
    return ProviderMutationResult(
        status="rejected" if rejected else "uncertain",
        response={"status": exc.status, "payload": exc.payload},
        error=str(exc),
    )


def _response_instance_ids(response: dict[str, Any]) -> tuple[str, ...]:
    raw = response.get("responses")
    if not isinstance(raw, list):
        return ()
    values: list[str] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        instance_id = item.get("id")
        if instance_id not in (None, ""):
            values.append(str(instance_id))
    return tuple(values)


def _response_is_rejection(response: dict[str, Any]) -> bool:
    responses = response.get("responses")
    if not isinstance(responses, list) or not responses:
        return False
    return all(
        isinstance(item, dict)
        and not item.get("id")
        and any(item.get(key) not in (None, "") for key in ("error", "why", "message"))
        for item in responses
    )
