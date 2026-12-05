# Working in this repository

## Layout

- `sandboxes/`: Python control plane & CLI (`cli.py`, `control_plane.py`, `gateway/`,
  `shared_control/`, `routing.py`, `policy.py`, `builder_agent.py`, `vm_init.py`,
  `standalone_noded_config.py`, `environment_*.py`, `chunk_*.py`, `model_relay.py`,
  `providers/`).
- `runtime/noded/`: `ucloud-noded`, the standalone Rust sandbox worker daemon (with embedded storage engine).
- `runtime/gatewayd/`, `runtime/stored/`, `runtime/managed_process/`: Go daemons and helpers.
- `runtime/gvisor/`, `runtime/storage_native/`, `runtime/nydusd/`: pinned upstream builds and patches.
- `runtime/toolkits/`: agent toolkits.
- `infra/`: OpenTofu (`hetzner/`) and Ansible (`ansible/`) host provisioning and convergence.
- `scripts/`: checks (`check.sh`, `run_tests.py`), `ops/`, `release/`, `images/`, `bench/`.
- `tests/`, `docs/`.

The SDK lives in a separate repo, [ucloud-sandboxes-sdk](https://github.com/rlrs/ucloud-sandboxes-sdk);
`scripts/check.sh` expects a checkout at `./ucloud-sandboxes-sdk` (gitignored).

Some names still say `ucloud` because they are wire or on-disk contracts with running
deployments and the SDK: `UCLOUD_*` environment variables, `X-UCloud-*` headers,
`/etc/ucloud-sandboxes` and other host paths, `ucloud-sandbox-*` systemd units, the
`ucloud-*` runtime binaries, and the `ucloud-sandboxes.` label prefix. Renaming them
requires a planned migration, not find-and-replace. `providers/ucloud` is the UCloud provider itself.

## Checks

```bash
uv sync --extra postgres
bash scripts/check.sh                              # everything
uv run python scripts/run_tests.py                 # Python suite only
uv run python scripts/run_tests.py --tier unit     # fast subset
```

Test modules declare `TEST_TIER` (`unit` by default, `contract`, `linux`, `live`).
PostgreSQL tests (routing, gateway, LocalFleet) require `UCLOUD_TEST_POSTGRES_DSN`
(`check.sh` refuses to run without it); `linux` tests need root and `runsc`; `live`
tests need a deployment. Start a local PostgreSQL:

```bash
docker run -d --rm --name sandboxes-test-pg -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:17
export UCLOUD_TEST_POSTGRES_DSN=postgresql://postgres:test@127.0.0.1:55432/postgres
```

## Tests

Write tests of four kinds:

- **Decisions.** Pure functions taking state and `now` (`admission_decision.decide`,
  `placement_choice`, `policy.evaluate_scale`). Test with plain inputs and Hypothesis for invariants; pass `now` instead of sleeping.
- **Contracts.** One suite per boundary with a real dependency (PostgreSQL routing/relay,
  registry, S3, node API). Python and Rust agree through shared recorded traces.
- **Scenarios.** Public HTTP behaviour on the `LocalFleet` harness (`tests/harness/`).
- **Real runtime.** Targeted scenarios with real `runsc`, `ublk`, and EROFS on staging before release.

Rules:

- Test a behaviour once, at the lowest layer that can show it.
- Wait for end states with `tests.support.wait_until(condition)` (or `wait_until_async`). Never sleep to synchronize or assert on elapsed time.
- Don't patch, call, or assign private members (`_name`), and don't build objects with `object.__new__`.
- Assert on results (responses, stored state, files), not mock calls, log lines, or non-API error text.
- Shared fixtures live in `tests/support.py` and `tests/harness/`; never import other test modules.
- Fix or delete flaky tests; never retry them.
- Don't add tests for code being deleted or for `scripts/bench/`.

`scripts/check_test_rules.py` (run by `check.sh`) fails when a test module gains violations;
after removing old violations, run `--update` to lower `tests/test_rules_baseline.json`.

## Changes

- Behaviour changes ship with tests. Rust ports of Python logic are pinned by golden files.
- Workers and the gateway may run different releases; nodes are chosen by advertised capabilities.
  A new worker feature the gateway depends on must add a capability checked by the gateway.
- Risky behaviour ships behind a config flag that defaults off; once rolled out, make it the default and delete the old path.
- Keep docs short and accurate (`README.md`, `docs/{architecture,api,operations}.md`).

## Releases

Cut from `main`: bump `version` in `pyproject.toml`, add a `## X.Y.Z - YYYY-MM-DD (components)` entry to `CHANGELOG.md`, and tag `vX.Y.Z`.

## This repository is public

Never commit credentials, production identifiers (addresses, hostnames, bucket names,
UCloud project/job IDs), home-directory paths, or raw run output (logs, telemetry,
DB exports). Scripts read `UCLOUD_SANDBOX_URL`, `UCLOUD_SANDBOX_API_TOKEN`, and
`UCLOUD_RELAY_URL` instead of hard-coding them.
