#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"
check_root=$(mktemp -d "${TMPDIR:-/tmp}/ucloud-sandboxes-check.XXXXXX")
trap 'rm -rf "$check_root"' EXIT
root_project_venv="$check_root/root-project-venv"
sdk_project_venv="$check_root/sdk-project-venv"

# Routing, the gateway and LocalFleet scenarios run on PostgreSQL; without a
# DSN those tests skip, so the check refuses to pass without one by default.
if [ -z "${UCLOUD_TEST_POSTGRES_DSN:-}" ]; then
  if [ "${UCLOUD_CHECK_ALLOW_MISSING_POSTGRES:-0}" = 1 ]; then
    echo "UCLOUD_TEST_POSTGRES_DSN is unset; explicitly skipping PostgreSQL tests" >&2
  else
    echo "UCLOUD_TEST_POSTGRES_DSN is required (AGENTS.md; set UCLOUD_CHECK_ALLOW_MISSING_POSTGRES=1 to opt out)" >&2
    exit 1
  fi
fi
UV_PROJECT_ENVIRONMENT="$root_project_venv" uv sync --locked --extra postgres
UV_PROJECT_ENVIRONMENT="$root_project_venv" \
  uv run --extra postgres ruff check sandboxes tests scripts
# AGENTS.md test rules: no test module may gain violations (tests/test_rules_baseline.json).
UV_PROJECT_ENVIRONMENT="$root_project_venv" uv run --extra postgres python scripts/check_test_rules.py

for script in scripts/*.sh scripts/*/*.sh; do
  bash -n "$script"
done
if command -v shellcheck >/dev/null 2>&1; then
  shellcheck --severity=warning scripts/*.sh scripts/*/*.sh
elif [ "${UCLOUD_CHECK_ALLOW_MISSING_SHELLCHECK:-0}" = 1 ]; then
  echo "shellcheck is unavailable; explicitly skipping shell lint" >&2
else
  echo "shellcheck is required (set UCLOUD_CHECK_ALLOW_MISSING_SHELLCHECK=1 to opt out)" >&2
  exit 1
fi

# Modules that need a real ucloud-noded build it with `cargo build --offline`;
# fetch the locked crates first so a fresh machine can.
if command -v cargo >/dev/null 2>&1; then
  (
    cd runtime/noded
    cargo fetch --locked
  )
fi

# One process per test module, in parallel, with a per-test watchdog.
test_runner_flags=()
if command -v eatmydata >/dev/null 2>&1; then
  # fsync becomes a no-op. Suite durability tests kill processes, never the
  # kernel, so what they observe through the page cache is unchanged.
  test_runner_flags+=(--no-fsync)
fi
UV_PROJECT_ENVIRONMENT="$root_project_venv" uv run --extra postgres python scripts/run_tests.py \
  ${test_runner_flags[@]+"${test_runner_flags[@]}"}
uv build --out-dir "$check_root/root-dist"
root_wheels=("$check_root"/root-dist/*.whl)
if [ "${#root_wheels[@]}" -ne 1 ] || [ ! -f "${root_wheels[0]}" ]; then
  echo "expected exactly one root wheel" >&2
  exit 1
fi
uv venv "$check_root/root-venv"
uv pip install --python "$check_root/root-venv/bin/python" "${root_wheels[0]}"
(
  cd "$check_root"
  "$check_root/root-venv/bin/python" "$repo_root/scripts/release/verify_installed_wheel.py"
)

if command -v go >/dev/null 2>&1; then
  if [ "$(uname -s)" = Darwin ]; then
    (
      cd runtime/managed_process
      go test -ldflags=-linkmode=external ./...
    )
  else
    (
      cd runtime/managed_process
      go test ./...
    )
  fi
  (
    cd runtime/chunk_serve
    CGO_ENABLED=0 GOTOOLCHAIN=local go vet ./...
    CGO_ENABLED=0 GOTOOLCHAIN=local go test ./...
  )
  (
    cd runtime/stored
    CGO_ENABLED=0 GOTOOLCHAIN=local go vet ./...
    CGO_ENABLED=0 GOTOOLCHAIN=local go test ./...
  )
  (
    cd runtime/gatewayd
    CGO_ENABLED=0 GOTOOLCHAIN=local go vet ./...
    CGO_ENABLED=0 GOTOOLCHAIN=local go test ./...
  )
else
  echo "Go is required for the managed-process contract tests" >&2
  exit 1
fi

if command -v cargo >/dev/null 2>&1; then
  (
    cd runtime/noded
    cargo test --locked --quiet
  )
else
  echo "cargo is required for the node front door (runtime/noded) tests" >&2
  exit 1
fi

sdk_root="$repo_root/ucloud-sandboxes-sdk"
if [ -f "$sdk_root/pyproject.toml" ]; then
  (
    cd "$sdk_root"
    UV_PROJECT_ENVIRONMENT="$sdk_project_venv" uv sync --locked --no-dev
    UV_PROJECT_ENVIRONMENT="$sdk_project_venv" \
      uv run --no-dev python -c "import ucloud_sandboxes_sdk"
    uv build --out-dir "$check_root/sdk-dist"
    sdk_wheels=("$check_root"/sdk-dist/*.whl)
    if [ "${#sdk_wheels[@]}" -ne 1 ] || [ ! -f "${sdk_wheels[0]}" ]; then
      echo "expected exactly one SDK wheel" >&2
      exit 1
    fi
    uv venv "$check_root/sdk-venv"
    uv pip install --python "$check_root/sdk-venv/bin/python" "${sdk_wheels[0]}"
    (
      cd "$check_root"
      "$check_root/sdk-venv/bin/python" \
        "$repo_root/scripts/release/verify_installed_sdk_wheel.py"
    )
    UV_PROJECT_ENVIRONMENT="$sdk_project_venv" uv sync --locked --all-extras
    "$root_project_venv/bin/ruff" check \
      --config "$repo_root/pyproject.toml" src tests
    UV_PROJECT_ENVIRONMENT="$sdk_project_venv" \
      uv run --all-extras python -m unittest
  )
elif [ "${UCLOUD_CHECK_ALLOW_MISSING_SDK:-0}" = 1 ]; then
  echo "SDK peer checkout absent; explicitly skipping its suite" >&2
else
  echo "SDK peer checkout is required (set UCLOUD_CHECK_ALLOW_MISSING_SDK=1 to opt out)" >&2
  exit 1
fi
