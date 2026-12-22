"""C4.3 phases 1-2: power-of-k creates.

Tier: contract. Two gateways over one routing and heartbeat state place
creates. Power-of-k moves a definitely rejected create to the
next candidate as a fresh incarnation, keeps an ambiguous one where it is,
and queues demand once every candidate rejects. A worker bounds its
admission wait by the gateway's header. The route intent keeps today's
generation, operation and spec-hash fences. With
the durable queue, both gateways claim queued creates and run them.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import os
from pathlib import Path
import random
from tempfile import TemporaryDirectory
from threading import Barrier
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import uuid4

from tests.harness import LocalFleet
from tests.harness.assembly import fixed_metrics
from tests.test_placement_choice import heartbeat
from sandboxes.admission import ADMISSION_WAIT_HEADER, parse_admission_wait
from sandboxes.capabilities import ENVIRONMENT_RAFS_CAPABILITY, ENVIRONMENT_ROOT_CAPABILITY
from sandboxes.config import DeploymentConfig
from sandboxes.gateway.create import CreatePlacement, create_sandbox_locked
from sandboxes.gateway.groups import GroupCreate
from sandboxes.gateway.node_rpc import ProxiedResponse
from sandboxes.gateway.registry_refs import RegistryReferences
from sandboxes.models import ResourceQuantity
from sandboxes.routing import RoutingStore, SandboxGroup, SandboxRouteAllocation, SandboxRouteConflictError
from sandboxes.sandbox import SandboxSpec
from sandboxes.telemetry import Telemetry
from tests.support import routing_store_for

EXPECTED_NODE_EPOCH_HEADER = "X-UCloud-Expected-Node-Epoch"
TEST_TIER = "contract"
DSN = os.environ.get("UCLOUD_TEST_POSTGRES_DSN")
SPEC = {"cpus": 1, "memory_mb": 256, "disk_mb": 1024, "network": "none"}
ROOT = "sha256:" + "7" * 64
HASH = "a" * 64


class TwoGatewayTests(unittest.TestCase):
    def test_atomic_allocation_spec_conflict_never_dispatches_to_node(self):
        with LocalFleet(nodes=1) as fleet:
            fleet.create("raced")
            winner = fleet.route("raced")
            routes = fleet.gateway.RequestHandlerClass.routing_store
            # The preflight read missed the concurrent winner. The real reservation must see it.
            with patch.object(routes, "get_sandbox_readonly", return_value=None):
                response = fleet.request("POST", "/v1/sandboxes", token="sandbox", payload={
                    "id": "raced", "image": fleet.image, **SPEC, "memory_mb": 512,
                })
            self.assertEqual(response.status, 409)
            self.assertEqual(fleet.route("raced"), winner)
            self.assertEqual(fleet.nodes[0].requests.count(("POST", "/v1/sandboxes")), 1)

    def test_creates_place_from_either_gateway(self):
        with LocalFleet(nodes=2, gateways=2) as fleet:
            names = [f"sbx-{index}" for index in range(6)]
            for index, name in enumerate(names):
                response = fleet.request("POST", "/v1/sandboxes", payload={"id": name, **SPEC, "image": fleet.image},
                                         token="sandbox", gateway=index % 2)
                self.assertEqual(response.status, 201, response.body)
            for name in names:
                route = fleet.route(name)
                self.assertEqual((route.generation, route.state), (1, "running"))
                self.assertIsNotNone(fleet.node_for(name).registration(name))
            retried = fleet.request("POST", "/v1/sandboxes", payload={"id": names[0], **SPEC, "image": fleet.image},
                                    token="sandbox", gateway=1)
            self.assertEqual((retried.status, retried.json()["recovered"]), (200, True))
            self.assertEqual(fleet.exec(names[1], ["cat", "/opt/greeting"]).stdout,
                             "hello from the image\n")
            self.assertEqual(fleet.delete(names[2]).status, 200)
            self.assertIsNone(fleet.route(names[2]))

    def test_a_stale_view_sends_a_deferred_create_to_the_next_candidate(self):
        with LocalFleet(nodes=2) as fleet:
            first, second = fleet.nodes
            # The second ranks behind; CPU alone defers nothing at the worker.
            second.sample_metrics = lambda: replace(fixed_metrics(), cpu_percent=90.0)
            fleet.heartbeat()
            # The first runs out of memory headroom after its last heartbeat.
            first.sample_metrics = lambda: replace(fixed_metrics(), memory_available_mb=100)
            started = time.monotonic()
            created = fleet.create("moved")
            # It waited the short admission wait there, not the full 30 s.
            self.assertLess(time.monotonic() - started, 10)
            route = fleet.route("moved")
            self.assertEqual((route.job_id, route.generation), (second.job_id, 2))
            self.assertEqual((created["generation"], created["operation_id"]),
                             (2, route.create_operation_id))
            self.assertIn(("POST", "/v1/sandboxes"), first.requests)
            self.assertIsNone(first.registration("moved"))

    def test_an_image_check_the_worker_could_not_answer_moves_the_create(self):
        # Before any create is dispatched, a retryable image-check failure (here a
        # gateway timeout) tries the next candidate instead of failing with 502.
        timed_out = ProxiedResponse(504, {"Content-Type": "application/json"}, b'{"error": '
                                    b'"sandbox node request timed out", "code": "node_request_timeout", "retryable": true}')
        with LocalFleet(nodes=2) as fleet:
            first, second = fleet.nodes
            second.sample_metrics = lambda: replace(fixed_metrics(), cpu_percent=90.0)  # Ranks behind.
            fleet.heartbeat()
            handler = fleet.gateway.state
            original = handler.ensure_image_for_create

            def first_times_out(heartbeat, image, environment_root=None):
                if heartbeat.job_id == first.job_id:
                    return timed_out
                return original(heartbeat, image, environment_root)

            with patch.object(handler, "ensure_image_for_create", first_times_out):
                fleet.create("moved")
            self.assertEqual(fleet.route("moved").job_id, second.job_id)
            self.assertNotIn(("POST", "/v1/sandboxes"), first.requests)

    def test_every_candidate_rejecting_queues_retryable_demand(self):
        with LocalFleet() as fleet:
            node = fleet.nodes[0]
            fleet.create("seed")  # Its image is cached: the create itself is refused.
            fleet.heartbeat()
            self.assertEqual(node.drain("solo").status, 200)  # The gateway does not know.
            refused = fleet.request("POST", "/v1/sandboxes", payload={"id": "refused", **SPEC, "image": fleet.image}, token="sandbox")
            self.assertEqual(refused.status, 503, refused.body)
            self.assertEqual((refused.json()["error_code"], refused.json()["retryable"]),
                             ("node_admission_closed", True))
            self.assertEqual(refused.headers["X-UCloud-Sandbox-Retryable"], "true")
            self.assertIsNone(fleet.route("refused"))
            pending = fleet.gateway.RequestHandlerClass.routing_store.load().pending
            self.assertEqual((pending["refused"].failure_reason, pending["refused"].generation),
                             ("node_admission_closed", 1))

    def test_a_dispatched_root_needs_a_capable_worker(self):
        with LocalFleet() as fleet:
            handler = fleet.gateway.RequestHandlerClass
            mapped = {fleet.image: ROOT}
            handler.dispatch_environment_roots = True
            handler.services.registry_refs.dependency_resolver = SimpleNamespace(root=mapped.get)
            pinned = fleet.request("POST", "/v1/sandboxes", payload={"id": "pinned", **SPEC, "image": fleet.image}, token="sandbox")
            self.assertEqual((pinned.status, pinned.json()["error_code"]), (503, "no_ready_node"), pinned.body)
            self.assertIsNone(fleet.route("pinned"))
            mapped.clear()
            self.assertEqual(fleet.create("plain")["state"], "running")
            self.assertNotIn("environment_root", fleet.route("plain").spec)


def claimed(fleet, gate=None):
    """Per gateway, the (kind, id) of each command it ran; ``gate`` runs first."""
    seen = [[] for _ in fleet.gateways]
    for index, (server, _thread) in enumerate(fleet.gateways):
        claims = server.RequestHandlerClass.placement_claims

        def dispatch(command, run=claims.dispatch, ran=seen[index]):
            ran.append((command["kind"], command["sandbox_id"]))
            if gate is not None:
                gate()
            return run(command)
        claims.dispatch = dispatch
    return seen


def commands(fleet):
    with fleet.gateway.RequestHandlerClass.routing_store.pool.connection() as conn:
        return conn.execute("SELECT sandbox_id,kind,state,attempts,result_status FROM gateway_commands "
                            "ORDER BY sandbox_id").fetchall()


class QueuedCreateTests(unittest.TestCase):
    """C4.3 phase 2: with the durable queue, every API process claims creates
    and groups and runs them itself. Here two gateways are those processes."""

    def fleet(self, nodes=2, **options):
        return LocalFleet(nodes=nodes, gateways=2,
                          gateway_options={"queue_placement": True, **options})

    def test_two_api_processes_claim_creates_and_place_each_once(self):
        barrier = Barrier(4)
        with self.fleet(create_claim_budget=2) as fleet:
            # Four creates meet at the barrier only if each process holds two.
            seen = claimed(fleet, gate=lambda: barrier.wait(timeout=10))
            names = [f"q-{index}" for index in range(4)]
            with ThreadPoolExecutor(4) as pool:
                answers = list(pool.map(lambda name: fleet.request(
                    "POST", "/v1/sandboxes", payload={"id": name, **SPEC, "image": fleet.image}, token="sandbox",
                    gateway=int(name[-1]) % 2), names))
            self.assertEqual([answer.status for answer in answers], [201] * 4, answers[0].body)
            self.assertEqual([len(ran) for ran in seen], [2, 2])
            self.assertEqual(sorted(name for ran in seen for _kind, name in ran), names)
            for name in names:
                self.assertEqual((fleet.route(name).generation, fleet.route(name).state), (1, "running"))
                self.assertEqual(sum(node.registration(name) is not None for node in fleet.nodes), 1)
            self.assertEqual(sum(node.requests.count(("POST", "/v1/sandboxes")) for node in fleet.nodes), 4)
            self.assertEqual({(row["state"], row["attempts"], row["result_status"]) for row in commands(fleet)},
                             {("done", 1, 201)})

    def test_a_group_command_runs_in_the_api_process_that_claims_it(self):
        with self.fleet() as fleet:
            seen = claimed(fleet)
            created = fleet.request("POST", "/v1/sandboxes:batch", token="sandbox", gateway=1,
                                    payload={"group_id": "g", "count": 3, "spec": {**SPEC, "image": fleet.image}})
            self.assertEqual((created.status, created.json()["counts"]), (201, {"running": 3}), created.body)
            self.assertEqual(seen[0] + seen[1], [("group", "g")])
            self.assertEqual(fleet.gateway.RequestHandlerClass.routing_store.sandbox_group("g").placed,
                             {"g-0000", "g-0001", "g-0002"})
            self.assertEqual([(row["kind"], row["state"]) for row in commands(fleet)], [("group", "done")])

    def test_a_retryable_answer_requeues_the_create_until_a_worker_takes_it(self):
        with self.fleet(nodes=1) as fleet:
            node = fleet.nodes[0]
            fleet.create("seed")  # Its image is cached: the create itself is refused.
            fleet.heartbeat()
            self.assertEqual(node.drain("solo").status, 200)  # The gateway does not know.
            seen = claimed(fleet)
            with ThreadPoolExecutor(1) as pool:
                answer = pool.submit(fleet.request, "POST", "/v1/sandboxes", token="sandbox",
                                     payload={"id": "requeued", **SPEC, "image": fleet.image})
                deadline = time.monotonic() + 10
                while len(seen[0] + seen[1]) < 2 and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertGreaterEqual(len(seen[0] + seen[1]), 2)  # The first was refused and requeued.
                self.assertFalse(answer.done())  # The client waits through the requeues.
                self.assertEqual(node.drain("solo", draining=False).status, 200)
                self.assertEqual(answer.result(30).status, 201, answer.result().body)
            # Each refused attempt was its own incarnation, deleted before the next.
            self.assertGreater(fleet.route("requeued").generation, 1)
            row = next(row for row in commands(fleet) if row["sandbox_id"] == "requeued")
            self.assertEqual((row["state"], row["result_status"]), ("done", 201))
            self.assertGreaterEqual(row["attempts"], 2)


class CreateLoopTests(unittest.TestCase):
    """The outcome handling against scripted workers and a real route store."""

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.store = routing_store_for(self, Path(self.temp.name) / "routes.sqlite")
        self.nodes = [heartbeat("a", cpu=10.0), heartbeat("b", cpu=50.0)]
        self.placement = CreatePlacement(
            self.store, SimpleNamespace(load_heartbeats=lambda shared=False: {
                node.job_id: node for node in self.nodes}),
            heartbeat_ttl_seconds=120, metrics_store=None, telemetry=Telemetry.disabled("test"),
            registry_refs=RegistryReferences(registry_url=None, registry_worker_url=None, usage_store=None,
                                             deployment_id="test", dependency_resolver=None),
            target_creates_per_node=8, api_processes=1, rng=random.Random(0),
        )

    def tearDown(self):
        self.temp.cleanup()

    def scripted_state(self, worker):
        return SimpleNamespace(
            services=SimpleNamespace(creates=self.placement, registry_refs=self.placement.registry_refs),
            routing_store=self.store, telemetry=self.placement.telemetry, metrics_store=None,
            image_recipes=None, dispatch_environment_roots=False,
            resolve_request_image_reference=lambda image, **kwargs: (image, None),
            external_image_import=lambda image, **kwargs: (image, None),
            proxy_request=worker, sandbox_record_on_node=lambda *_: None,
            route_worker_is_fresh=lambda *args, **kwargs: True,
            heartbeat_for_route=lambda job_id, **kwargs: next(node for node in self.nodes if node.job_id == job_id),
            ensure_image_for_create=lambda *_: None,
            confirm_sandbox_observation=lambda route, confirm=None: (confirm or self.store.confirm_create)(route),
        )

    def test_replays_keep_the_assignment_through_an_image_failure_and_require_the_same_boot(self):
        template = {"image": "harness/base:1", **SPEC}
        group = self.store.ensure_sandbox_group(SandboxGroup("g", HASH, template, 1))
        groups = GroupCreate(self.placement, target_creates_per_node=8)
        single = SandboxSpec.from_dict({"id": "s", **template})
        timeout = ProxiedResponse(504, {}, b'{"retryable":true}')

        def worker(url, path, *, body, extra_headers=None, **kwargs):
            if (extra_headers or {}).get(EXPECTED_NODE_EPOCH_HEADER) != "epoch-1":
                return ProxiedResponse(409, {}, b'{"error_code":"node_epoch_mismatch"}')
            return accepted(body) if available else timeout

        state = self.scripted_state(worker)
        state.ensure_image_for_create = lambda *_: image_failure
        with state.telemetry.span("group") as root:
            available, image_failure = False, None
            self.assertEqual(create_sandbox_locked(state, single).status, 504)
            self.assertEqual(groups.create(state, group, "pack", root)[1]["counts"], {"creating": 1})
            routes = self.store.sandbox_routes_by_id_readonly(["s", "g-0000"])
            self.assertEqual(len(routes), 2)
            image_failure = timeout
            self.assertEqual(create_sandbox_locked(state, single).status, 504)
            self.assertEqual(groups.create(state, group, "pack", root)[1]["counts"], {"creating": 1})
            self.assertEqual(self.store.sandbox_routes_by_id_readonly(list(routes)), routes)
            available, image_failure = True, None
            recovered = create_sandbox_locked(state, single)
            self.assertEqual((recovered.status, json.loads(recovered.body)["recovered"]), (200, True))
            self.assertEqual(groups.create(state, group, "pack", root)[1]["counts"], {"running": 1})
            for sid, original in routes.items():
                route = self.store.get_sandbox(sid)
                self.assertEqual((route.job_id, route.generation, route.create_operation_id, route.state),
                                 (original.job_id, original.generation, original.create_operation_id, "running"))

    def run_create(self, answers, **spec):
        calls, written = [], []

        def proxy(node_url, path, *, method, body=None, timeout_seconds=0, forwarded_headers=None, extra_headers=None):
            del forwarded_headers
            calls.append((node_url.split("//")[1].split(":")[0], extra_headers))
            answer = answers[calls[-1][0]]
            return answer(body) if callable(answer) else answer

        from sandboxes.gateway.state import GatewayError
        state = self.scripted_state(proxy)
        try:
            sandbox = SandboxSpec.from_dict({"id": "s", "image": "harness/base:1", **SPEC, **spec})
            resp = create_sandbox_locked(state, sandbox)
            written.append(resp.status)
        except GatewayError as exc:
            written.append((exc.status, exc.payload.get("error_code") or exc.payload))
        return calls, written

    def test_an_accepted_create_is_confirmed_and_stays_charged(self):
        calls, written = self.run_create({"a": accepted})
        self.assertEqual(
            (calls, written),
            ([("a", {ADMISSION_WAIT_HEADER: "1", EXPECTED_NODE_EPOCH_HEADER: "epoch-1"})], [201]),
        )
        route = self.store.get_sandbox("s")
        self.assertEqual((route.job_id, route.generation, route.state), ("job-a", 1, "running"))
        # Charged until a heartbeat reports the incarnation.
        self.assertEqual(self.placement.overlay.reservation_count(), 1)

    def test_a_definite_reject_moves_the_intent_to_the_next_candidate(self):
        calls, written = self.run_create({"a": refused("node_active_admission_deferred"), "b": accepted})
        # The last candidate waits the worker's full admission time.
        self.assertEqual(
            (calls, written),
            (
                [
                    ("a", {ADMISSION_WAIT_HEADER: "1", EXPECTED_NODE_EPOCH_HEADER: "epoch-1"}),
                    ("b", {EXPECTED_NODE_EPOCH_HEADER: "epoch-1"}),
                ],
                [201],
            ),
        )
        route = self.store.get_sandbox("s")
        self.assertEqual((route.job_id, route.generation, route.state), ("job-b", 2, "running"))
        self.assertEqual(self.placement.overlay.reservation_count(), 1)

    def test_an_ambiguous_answer_keeps_the_route_on_its_worker(self):
        calls, written = self.run_create({"a": ProxiedResponse(504, {}, b"{}")})
        self.assertEqual(
            (calls, written),
            ([("a", {ADMISSION_WAIT_HEADER: "1", EXPECTED_NODE_EPOCH_HEADER: "epoch-1"})], [504]),
        )
        route = self.store.get_sandbox("s")
        self.assertEqual((route.job_id, route.generation, route.state), ("job-a", 1, "creating"))
        self.assertEqual(self.placement.overlay.reservation_count(), 1)

    def test_a_rejected_replay_moves_once_and_releases_the_original_charge(self):
        self.run_create({"a": ProxiedResponse(504, {}, b"{}")})
        _, written = self.run_create({"a": refused("node_admission_closed"), "b": accepted})
        route = self.store.get_sandbox("s")
        self.assertEqual((written, route.job_id, route.generation, route.state), ([201], "job-b", 2, "running"))
        self.assertEqual(self.placement.overlay.reservation_count(), 1)
        self.assertIsNone(self.store.get_pending("s"))

    def test_a_rejected_replay_without_another_worker_records_demand_once(self):
        self.nodes = self.nodes[:1]
        self.run_create({"a": ProxiedResponse(504, {}, b"{}")})
        original = self.store.get_sandbox("s")
        _, written = self.run_create({"a": refused("node_admission_closed")})
        self.assertEqual(written, [(503, "node_admission_closed")])
        self.assertIsNone(self.store.get_sandbox("s"))
        pending = self.store.get_pending("s")
        self.assertEqual((pending.generation, pending.operation_id, pending.attempts),
                         (original.generation, original.create_operation_id, 1))
        self.assertEqual(self.placement.overlay.reservation_count(), 0)

    def test_a_late_refusal_cannot_remove_a_concurrently_confirmed_route(self):
        def late_refusal(body):
            route = self.store.get_sandbox("s")
            self.store.confirm_create(replace(route, state="running", activity_epoch=2))
            return ProxiedResponse(400, {}, b'{"error":"refused"}')

        self.run_create({"a": late_refusal})
        self.assertEqual(self.store.get_sandbox("s").state, "running")
        self.assertIsNone(self.store.get_pending("s"))

    def test_reboot_can_reject_a_fresh_post_but_cannot_disprove_an_earlier_one(self):
        changed = ProxiedResponse(409, {}, b'{"error_code":"node_epoch_mismatch"}')
        _, written = self.run_create({"a": changed, "b": ProxiedResponse(504, {}, b"{}")})
        route = self.store.get_sandbox("s")
        self.assertEqual((written, route.job_id, route.generation), ([504], "job-b", 2))
        self.assertEqual(self.run_create({"b": changed})[1], [409])
        self.assertEqual(self.store.get_sandbox("s"), route)

    def test_mixed_group_receipts_only_confirm_the_exact_assignment(self):
        self.nodes = [replace(self.nodes[0], capabilities=(
            *self.nodes[0].capabilities, ENVIRONMENT_ROOT_CAPABILITY, ENVIRONMENT_RAFS_CAPABILITY))]
        template = {"image": "harness/base:1", "environment_root": ROOT, **SPEC}
        group = self.store.ensure_sandbox_group(SandboxGroup("mixed", HASH, template, 4))
        groups = GroupCreate(self.placement, target_creates_per_node=8)
        records = {}

        def worker(url, path, *, body, **kwargs):
            record = accepted(body).json()["sandbox"]
            sid = record["spec"]["id"]
            if sid == "mixed-0002":
                return ProxiedResponse(201, {}, json.dumps({"sandbox": dict(record, operation_id="wrong")}).encode())
            if sid == "mixed-0003":
                return ProxiedResponse(400, {}, b'{"error":"refused"}')
            records[sid] = record if sid == "mixed-0000" else dict(record, generation="bad")
            return ProxiedResponse(409, {}, json.dumps({"error": f"{sid} already exists"}).encode())

        state = self.scripted_state(worker)
        state.ensure_image_for_create = lambda node, image, root=None: (
            None if root == ROOT else ProxiedResponse(404, {}, b"{}")
        )
        state.sandbox_record_on_node = lambda url, sid: records[sid]
        with state.telemetry.span("group") as root:
            status, payload, _ = groups.create(state, group, "pack", root)
        self.assertEqual((status, payload["counts"]), (502, {"running": 1, "creating": 2, "failed": 1}))
        self.assertEqual(self.store.sandbox_group("mixed").placed, {"mixed-0000"})
        self.assertEqual([self.store.get_sandbox(sid).state for sid in group.member_ids()[:3]],
                         ["running", "creating", "creating"])
        self.assertIsNone(self.store.get_sandbox("mixed-0003"))
        self.assertEqual(self.placement.overlay.reservation_count(), 3)

    def test_every_rejection_queues_demand_and_releases_the_charge(self):
        calls, written = self.run_create({node: refused("node_admission_closed") for node in "ab"})
        self.assertEqual(([node for node, _ in calls], written), (["a", "b"], [(503, "node_admission_closed")]))
        self.assertIsNone(self.store.get_sandbox("s"))
        pending = self.store.load().pending["s"]
        self.assertEqual((pending.failure_reason, pending.generation), ("node_admission_closed", 2))
        self.assertEqual(self.placement.overlay.reservation_count(), 0)

    def test_a_dispatched_root_samples_only_capable_workers(self):
        self.nodes[1] = replace(self.nodes[1], capabilities=(
            *self.nodes[1].capabilities, ENVIRONMENT_ROOT_CAPABILITY, ENVIRONMENT_RAFS_CAPABILITY))
        calls, written = self.run_create({"b": accepted}, environment_root=ROOT)
        self.assertEqual((calls, written), ([("b", {EXPECTED_NODE_EPOCH_HEADER: "epoch-1"})], [201]))
        self.nodes.pop()
        self.store.delete_sandbox("s")
        self.assertEqual(self.run_create({}, environment_root=ROOT), ([], [(503, "no_ready_node")]))


def accepted(body):
    spec = json.loads(body)
    operation = spec.pop("_ucloud_operation")
    return ProxiedResponse(201, {}, json.dumps({"sandbox": {
        "spec": spec, "generation": operation["generation"], "operation_id": operation["operation_id"],
        "spec_hash": operation["spec_hash"], "state": "running", "node_epoch": "epoch-1", "activity_epoch": 1,
    }}).encode())


def refused(code):
    return ProxiedResponse(503, {}, json.dumps({"error": "no", "error_code": code, "retryable": True}).encode())


class AdmissionWaitTests(unittest.TestCase):
    def test_the_header_parses_or_is_ignored(self):
        for raw, parsed in (("1", 1.0), (" 0.5 ", 0.5), ("0", 0.0), (None, None), ("", None),
                            ("-1", None), ("nan", None), ("inf", None), ("soon", None)):
            self.assertEqual(parse_admission_wait(raw), parsed, raw)

    def test_a_config_naming_power_of_k_still_loads_and_ranked_is_refused(self):
        raw = DeploymentConfig.default(scope_id="project").to_dict()
        self.assertNotIn("gateway_create_placement", raw)
        self.assertEqual(DeploymentConfig.from_dict({**raw, "gateway_create_placement": "power_of_k"}),
                         DeploymentConfig.from_dict(raw))
        with self.assertRaises(ValueError):
            DeploymentConfig.from_dict({**raw, "gateway_create_placement": "ranked"})


class IntentFences:
    store: RoutingStore

    def allocation(self, node, sandbox_id="s"):
        return SandboxRouteAllocation(
            sandbox_id=sandbox_id, node_id=node, job_id="job-" + node, node_url=f"http://{node}:8090",
            resources=ResourceQuantity(memory_mb=256), spec={"id": sandbox_id}, node_epoch="e",
        )

    def reserve(self, node, operation, sandbox_id="s", spec_hash=HASH):
        return self.store.reserve_create_intent(
            self.allocation(node, sandbox_id), spec_hash=spec_hash, create_operation_id=operation)[0]

    def test_reserve_retarget_and_confirm_keep_the_incarnation_fences(self):
        route = self.reserve("a", "create-1")
        self.assertEqual((route.generation, route.job_id, route.state), (1, "job-a", "creating"))
        self.assertEqual(self.reserve("b", "create-2").create_operation_id, "create-1")
        with self.assertRaises(SandboxRouteConflictError):
            self.reserve("b", "create-2", spec_hash="b" * 64)
        moved = self.store.retarget_create_intent(route, self.allocation("b"), create_operation_id="create-3")
        self.assertEqual((moved.generation, moved.job_id, moved.create_operation_id), (2, "job-b", "create-3"))
        # The old incarnation can neither move again nor confirm late.
        self.assertIsNone(self.store.retarget_create_intent(route, self.allocation("c"), create_operation_id="x"))
        self.assertIsNone(self.store.confirm_create(replace(route, state="running")))
        confirmed = self.store.confirm_create(replace(moved, state="running", activity_epoch=3))
        self.assertEqual((confirmed.state, confirmed.job_id), ("running", "job-b"))
        # A confirmed sandbox is no longer a create to move.
        self.assertIsNone(self.store.retarget_create_intent(confirmed, self.allocation("a"), create_operation_id="x"))
        deleting = self.store.prepare_sandbox_delete("s")
        self.assertIsNone(self.store.confirm_create(replace(deleting, state="running", activity_epoch=4)))
        self.store.delete_sandbox_if_current("s", generation=deleting.generation)
        self.assertEqual(self.reserve("a", "create-6").generation, 3)


@unittest.skipUnless(DSN, "requires real PostgreSQL (UCLOUD_TEST_POSTGRES_DSN)")
class PostgresIntentFenceTests(IntentFences, unittest.TestCase):
    def setUp(self):
        from sandboxes.shared_control.routing_repository import PostgresRoutingStore

        self.temp = TemporaryDirectory()
        self.schema = "ucloud_routing_intent_" + uuid4().hex
        self.store = PostgresRoutingStore(Path(self.temp.name) / "routes", dsn=DSN, schema=self.schema,
                                          max_connections=16)
        self.store.migrate()

    def tearDown(self):
        import psycopg
        from psycopg import sql

        self.store.close()
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))
        self.temp.cleanup()

    def race(self, count, attempt):
        barrier = Barrier(count)

        def run(index):
            barrier.wait(timeout=5)
            return attempt(index)

        with ThreadPoolExecutor(count) as pool:
            return list(pool.map(run, range(count)))

    def test_concurrent_intents_for_one_sandbox_share_one_route(self):
        routes = self.race(8, lambda index: self.reserve("abcdefgh"[index], f"create-{index}"))
        self.assertEqual(len({(route.generation, route.create_operation_id) for route in routes}), 1)
        self.assertEqual(self.store.get_sandbox("s"), routes[0])

    def test_one_workers_creates_wait_for_row_locks_instead_of_aborting(self):
        routes = self.race(12, lambda index: self.reserve("a", f"create-{index}", sandbox_id=f"s{index}"))
        self.race(12, lambda index: self.store.confirm_create(replace(routes[index], state="running")))
        self.assertEqual({route.state for route in self.store.sandbox_routes_readonly()}, {"running"})
        self.assertEqual(self.store.serialization_retries, 0)


if __name__ == "__main__":
    unittest.main()
