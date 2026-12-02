# Provider-Agnostic Host Convergence (Ansible)

Converges the permanent **gateway** and **store** hosts across Hetzner Cloud,
UCloud, or any SSH-reachable Ubuntu VM using built-in Ansible modules only (no
external Galaxy collections required).

Ephemeral sandbox workers and builders remain managed by the gateway autoscaler
via snapshot + digest-pinned bundles.

## Quick Start

1. Copy the matching example inventory into a gitignored `.deploy/<env>/inventory/` directory:

   ```bash
   cp -r infra/ansible/inventories/hetzner.example .deploy/prod/inventory
   # Edit .deploy/prod/inventory/hosts.yml and group_vars/all.yml
   ```

2. Dry-run with full diff before touching production:

   ```bash
   cd infra/ansible
   ansible-playbook -i ../../.deploy/prod/inventory/hosts.yml site.yml --check --diff
   ```

3. Apply convergence:

   ```bash
   ansible-playbook -i ../../.deploy/prod/inventory/hosts.yml site.yml
   ```

## Fast Application Upgrades

Build a versioned release directory (wheel + `ucloud-gatewayd` + `ucloud-chunk-serve`):

```bash
uv run python scripts/release/build_release.py --out dist/releases/candidate
```

Then roll out to Gateway and Store in one command:

```bash
cd infra/ansible
ansible-playbook -i ../../.deploy/prod/inventory/hosts.yml upgrade.yml \
  -e release_dir=../../dist/releases/candidate
```
