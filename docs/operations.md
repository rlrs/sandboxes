# Deployment and Operations

This guide covers how to deploy, upgrade, back up, and recover the service. See [architecture.md](architecture.md) for how the components fit together and [api.md](api.md) for HTTP routes.

## Machines and stored data

| Machine | Created by | Runs | Data to back up |
|---|---|---|---|
| **Gateway VM** | OpenTofu (`infra/hetzner/`) or `sandboxes submit-vm` | `ucloud-gatewayd`, Python gateway API, placement worker, model relay, autoscaler, OCI registry, PostgreSQL 18, monitoring stack | `data_root`, PostgreSQL, `/etc/ucloud-sandboxes` |
| **Store VM** | OpenTofu or `submit-vm` + Ansible `store` role | `ucloud-stored` (caches image blocks from S3, build packages, and GitHub repos), optional `ucloud-chunk-index` | Chunk index DB and disk cache (S3 holds the permanent copy) |
| **Sandbox workers** | Autoscaler | `ucloud-noded` (Rust), `uvm-ublk-daemon`, `nydusd`, `runsc` | None |
| **Builders** | Autoscaler | `builder_agent.py`, Docker / BuildKit | None |

Always use **DNS hostnames** (not private IP addresses) for `gateway_private_host`, `builder.buildx_cache_ref`, `sandbox.network_relays`, `telemetry.endpoint`, and `chunk_store.store_node.url`. Private IPs can change when a VM restarts.

## Configuration

Generate a starter configuration file (`"schema": 5`). The service refuses to start if keys are missing or unknown. See [config.py](../sandboxes/config.py) for all fields and defaults.

```bash
uv run sandboxes sample-config > deployment.json
```

You must fill in: `deployment_id`, `provider`, `data_root`, `node_package_root`, `gateway_private_host`, `relay_postgres` (`dsn_file`, `schema`), `sandbox`, `builder`, `immutable_environments`, and `telemetry.endpoint` (set to `""` to disable). To run a separate dedicated-CPU worker pool (for performance benchmarking), add the optional `dedicated_sandbox` block with `"enabled": true`, a dedicated-CPU machine type (for example `ccx43` on Hetzner), `min_nodes`/`max_nodes`, and optional `max_sandboxes_per_node` (`0` packs whole physical cores; `1` gives each sandbox a whole VM). Do not put secrets in `deployment.json`. Pass S3 and cloud provider keys through environment variables; service tokens are stored as files in `data_root`.

## First deployment

**Before you start**, prepare:
- An S3-compatible bucket for image blocks and sandbox snapshots.
- DNS names for your gateway and store hosts.
- A release directory containing the Python wheel, `ucloud-gatewayd`, `ucloud-stored`, `ucloud-podworker`, and a SHA-256 checksum manifest:

```bash
uv run python scripts/release/build_release.py --out dist/releases/<tag>
```

Store environment-specific Terraform files, Ansible inventories, and `deployment.json` in `.deploy/<env>/` (this directory is gitignored).

### Hetzner Cloud

1. **Create the permanent VMs and network** (private network, firewalls, static IPv4 addresses, persistent store disk, Gateway VM, and Store VM) using OpenTofu ([infra/hetzner/README.md](../infra/hetzner/README.md)):

   ```bash
   export HCLOUD_TOKEN="$HETZNER_API_KEY"
   cd infra/hetzner && tofu init
   tofu apply -var-file=../../.deploy/<env>/hetzner.tfvars
   ```

2. **Create worker and builder VM snapshots** so new VMs boot with the exact Linux kernel expected by your node bundles. Boot a temporary VM, run `sudo scripts/ops/prepare_hetzner_snapshot.sh "$(hostname)" <docker-image-gib> sandbox|builder`, shut it down, take a snapshot in Hetzner, and put the snapshot IDs in `provider.sandbox_image` and `provider.builder_image`.
3. **Create an Ansible inventory** by copying `infra/ansible/inventories/hetzner.example/` to `.deploy/<env>/inventory/` and editing it alongside your `deployment.json`.
4. **Install and start services on Gateway and Store.** The playbook sets up PostgreSQL 18, `ucloud-gatewayd`, `ucloud-stored`, NAT routing for private workers, Nginx with Let's Encrypt TLS, monitoring, and backups:

   ```bash
   cd infra/ansible
   ansible-playbook -i ../../.deploy/<env>/inventory/hosts.yml site.yml \
     -e release_dir=../../dist/releases/<tag>
   ```

5. **Verify the deployment:**
   - Confirm `GET https://<gateway-url>/healthz` and `GET https://<relay-url>/healthz` return HTTP `200`.
   - Confirm `GET https://<gateway-url>/v1/sandboxes` returns `401` without a token and `200` with `sandbox-api-token`.
   - Create one sandbox and run one command to confirm end-to-end execution.

### SDU UCloud

1. **Create the Gateway VM.** Review the printed JSON, remove `timeAllocation` so the VM does not expire, then rerun with `--execute`:

   ```bash
   uv run sandboxes submit-vm --config deployment.json \
     --role gateway --mount <project-drive-path> --hostname <gateway-host> --output json
   ```

2. **Set up PostgreSQL 18** on the gateway (`createuser ucloud`, `createdb -O ucloud ucloud`, write a mode `0600` DSN file) and create the tables:

   ```bash
   python -m sandboxes.shared_control migrate --dsn-file <dsn-file> \
     --deployment-id <id> --routing-file <data_root>/routes.sqlite --routing-schema <schema>
   ```

3. **Install the gateway services and build node bundles.** Review the generated script, then rerun with `--execute`:

   ```bash
   uv run sandboxes deploy-all-in-one <gateway-job-id> \
     --config deployment.json \
     --wheel dist/releases/<tag>/sandboxes-<version>-py3-none-any.whl \
     --direct-runsc <path>/ucloud-direct-runsc \
     --managed-init <path>/managed-init \
     --storage-native-manifest <path>/storage-native-manifest.json \
     --output script
   ```

4. **Install backups and monitoring** with `infra/ansible/site.yml` using an inventory copied from `infra/ansible/inventories/ucloud.example/`. Then create the **Store VM** (`submit-vm --role node --label ucloud-sandboxes/store=true`, followed by `sandboxes init-vm <store-job-id> --role store --execute`).
5. **Verify** `/healthz`, `/v1/sandboxes`, and one sandbox create and `exec`.

After editing `deployment.json` or unit files on any gateway host, run this command to apply changes and wait until services are healthy:

```bash
sudo python -m sandboxes.systemd gateway-reconcile --config /etc/ucloud-sandboxes/deployment.json
```

## Upgrades

1. Build a new release directory (`uv run python scripts/release/build_release.py --out dist/releases/<tag>`).
2. If worker binaries or Python code changed, update the worker and builder tarballs (`sandbox-node-package.tar.gz`, `builder-node-package.tar.gz`) without rebuilding OS packages:

   ```bash
   python scripts/release/repack_node_bundle.py --source <old-bundle> --wheel <wheel> \
     --noded-build-dir <noded-dir> --output <new-sandbox-bundle>
   python scripts/release/derive_builder_bundle.py --source <new-sandbox-bundle> \
     --buildx-deb <deb> --nydus-image <nydus-image> --nydus-image-sha256 <sha> --output <new-builder-bundle>
   ```

3. Take a backup (`backup_gateway_state.py gateway`), stop `ucloud-sandbox-registry-prune.timer`, run `sandboxes.shared_control migrate` if the schema changed, and upgrade Gateway and Store:

   ```bash
   cd infra/ansible
   ansible-playbook -i ../../.deploy/<env>/inventory/hosts.yml upgrade.yml \
     -e release_dir=../../dist/releases/<tag>
   ```

The gateway and workers can run different versions because placement checks worker capabilities rather than version numbers. To move workers onto a new bundle right away, drain old workers (`POST /v1/nodes/<job>/drain`); otherwise, scale-down replaces them over time. To rerun setup on one VM manually, use `sandboxes init-vm <job-id> ... --execute`.

## Credentials

Random token files live in `data_root`. Do not expose port `8090`, the OCI registry port, or the private relay port to the public internet.

| File | Used by | Access |
|---|---|---|
| `sandbox-api-token` | Clients and SDK | Public sandbox and image routes |
| `gateway-token` | Operators, autoscaler, relay | All gateway routes |
| `heartbeat-token` | Workers | Heartbeat endpoint only |
| `node-control-token` | Gateway | Internal worker control routes |
| `relay-sandbox-token`, `relay-worker-token` | Sandboxes and model workers | Model relay |
| `ssh/gateway-init` | Autoscaler | SSH login when initializing new VMs |

## Backups and monitoring

- **Backups (`infra/ansible/roles/ops/`):** A systemd timer backs up the gateway every hour (`postgres.dump`, `state/`, `etc/`, and `manifest.json`) and the store node's chunk index every 6 hours using `backup_gateway_state.py`. Backups include secret tokens, so restrict access to backup storage.
- **Health checks:** `ucloud-sandbox-ops-watch.timer` checks systemd units, `/healthz`, PostgreSQL, free disk space, store health, and backup age every minute. It writes status to `/var/lib/ucloud-sandboxes/ops-watch.json`. Set `ALERT_WEBHOOK_URL` in `/etc/ucloud-sandboxes/alerts.env` to send alerts to a Slack-compatible webhook.
- **Metrics and traces (`infra/ansible/roles/observability/`):** Runs an OpenTelemetry collector on port `4318`, Tempo for traces, VictoriaMetrics (scraping `/v1/metrics/prometheus` every 15 seconds), and Grafana dashboards.

## Recovery

- **Worker or builder VM fails:** The autoscaler replaces it automatically. Parked sandboxes with snapshots in S3 wake on another worker. Sandboxes that were running on the lost worker cannot resume and return HTTP `410` (`node_lost`).
- **Store VM fails:** Create a replacement VM with the same hostname. Restore the newest `index.sqlite` backup to `/var/lib/ucloud-chunk-index/index.sqlite` (owner `ucloud`, mode `0600`), run `init-vm --role store` (or the Ansible `store` role), and check `/healthz`. The block cache refills from S3 on its own.
- **Gateway VM fails:** Create a replacement VM and restore `postgres.dump`, `state/`, and `etc/` from the latest hourly backup. If the gateway hostname changed, run `scripts/ops/rehome_registry_host.py` to update stored image URLs. Then run `ansible-playbook infra/ansible/site.yml`.

## Adding a cloud provider

Implement `sandboxes.providers.base.ComputeProvider` and register it under the `sandboxes.compute_providers` Python entry-point group. Target VMs must run Linux with these kernel modules available: `ublk_drv`, `erofs`, `nbd`, `nft_log`, `nfnetlink_log`, and `virtiofs`. You also need a private network between the gateway and workers, PostgreSQL 18 on the gateway, and an S3-compatible object store.

## GPU pools and air-gapped HPC clusters

Add named entries under `pools` in `deployment.json` to run GPU workers alongside the primary CPU pool:

- **NATted GPU containers (e.g. SDU UCloud B200/MIG):** Configure a pool with `provider.kind = "ucloud_gpu_container"`. Workers run `ucloud-podworker` (`--mode=sandbox` or `--mode=gpu-jobs`), dial outbound HTTPS `GET /v1/worker-tunnel` through Nginx (`Upgrade: ucloud-worker-tunnel-v1`), and are reached locally via `http://127.0.0.1:18091/tunnel/<node_id>`. Tokens are loaded from a mode `0600` file or env var (never passed in CLI args or UCloud `extraArgs`).
- **Offline HPC compute nodes (e.g. JSC JUPITER):** Compute nodes with no outbound internet run `ucloud-podworker --listen 0.0.0.0:8090` inside a Slurm allocation. On the gateway host, open a single multiplexed SOCKS5 forward tunnel (passphrase-protected key in local `ssh-agent` or a site-whitelisted `from=<gateway-ip>` key — never store private keys on HPC storage and never run daemons on login nodes):

  ```bash
  ssh -N -D 127.0.0.1:1080 \
    -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=3 \
    -o ForwardAgent=no -o ForwardX11=no \
    <user>@<hpc-login-host>
  ```

  Configure `gateway_forward_proxies` (e.g. `jupiter=socks5://127.0.0.1:1080|jpb*,jpc*,10.0.0.0/8`) on `ucloud-gatewayd` and register active `<host>:<port>` targets in `UCLOUD_PULL_TARGETS_MANIFEST` so the gateway polls `GET http://127.0.0.1:18091/forward/<site>/<host>:<port>/v1/heartbeat` inward.
