# Host setup and upgrades (Ansible)

These Ansible playbooks configure and upgrade the permanent **gateway** and **store** VMs on Hetzner Cloud, UCloud, or any Ubuntu VM reachable over SSH. They use only built-in Ansible modules (no external collections needed).

Sandbox workers and builders are temporary VMs managed by the gateway autoscaler.

## Initial setup

1. Copy an example inventory to `.deploy/<env>/inventory/` (this directory is gitignored):

   ```bash
   cp -r infra/ansible/inventories/hetzner.example .deploy/prod/inventory
   # Edit .deploy/prod/inventory/hosts.yml and group_vars/all.yml
   ```

2. Preview changes without modifying the servers:

   ```bash
   cd infra/ansible
   ansible-playbook -i ../../.deploy/prod/inventory/hosts.yml site.yml --check --diff
   ```

3. Apply the configuration:

   ```bash
   ansible-playbook -i ../../.deploy/prod/inventory/hosts.yml site.yml
   ```

## Upgrades

Build a release directory containing the Python wheel, `ucloud-gatewayd`, `ucloud-stored`, and checksums:

```bash
uv run python scripts/release/build_release.py --out dist/releases/candidate
```

Install the release on Gateway and Store:

```bash
cd infra/ansible
ansible-playbook -i ../../.deploy/prod/inventory/hosts.yml upgrade.yml \
  -e release_dir=../../dist/releases/candidate
```
