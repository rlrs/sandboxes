# Hetzner Cloud infrastructure (OpenTofu)

This OpenTofu configuration creates the permanent Hetzner Cloud resources for one deployment:

- Private network, subnet, and default outbound route through the gateway VM
- SSH bootstrap key and firewalls for the gateway and workers
- Static IPv4 addresses protected against accidental deletion (`auto_delete = false`, `prevent_destroy = true`)
- Persistent volume for the store node (`prevent_destroy = true`)
- Gateway VM and Store VM (default `cpx32`: 4 vCPU, 8 GiB RAM, 160 GiB NVMe)

Temporary sandbox workers and builders are created and deleted by the gateway autoscaler.

## Usage

Keep your environment variables file outside Git (for example under `.deploy/<env>/`, which is gitignored):

```bash
export HCLOUD_TOKEN="$HETZNER_API_KEY"
cd infra/hetzner
tofu init
tofu plan  -var-file=../../.deploy/prod/hetzner.tfvars
tofu apply -var-file=../../.deploy/prod/hetzner.tfvars
```

To manage an existing Hetzner deployment without recreating VMs, import each existing resource once (`tofu import -var-file=... <address> <id>`) and check that `tofu plan` reports no changes.
