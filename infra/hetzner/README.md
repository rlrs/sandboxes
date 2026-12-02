# Hetzner Cloud Permanent Infrastructure (OpenTofu)

Manages the permanent Hetzner Cloud resources for a sandboxes deployment:

- Private network, subnet, and default egress route via the gateway private IP
- Bootstrap SSH key and worker/gateway firewalls
- Protected Primary IPv4 addresses (`auto_delete = false`, `prevent_destroy = true`)
- Protected persistent chunk-store volume (`prevent_destroy = true`)
- Gateway VM and Store VM (default `cpx32`, 4 vCPU / 8 GiB / 160 GiB NVMe)

Ephemeral sandbox workers and builders remain managed by the gateway autoscaler.

## Usage

Keep environment files outside Git (for example under `.deploy/<env>/`, which is gitignored):

```bash
export HCLOUD_TOKEN="$HETZNER_API_KEY"
cd infra/hetzner
tofu init
tofu plan  -var-file=../../.deploy/prod/hetzner.tfvars
tofu apply -var-file=../../.deploy/prod/hetzner.tfvars
```

To adopt an existing Hetzner deployment with zero downtime, import each existing resource ID once (`tofu import -var-file=... <address> <id>`) and verify `tofu plan` reports `No changes`.
