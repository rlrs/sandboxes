# Operations

Deployment, upgrades, backups, and recovery. See [architecture.md](architecture.md) for system design and [api.md](api.md) for endpoints.

## Machines & state

| Role | Provisioned by | Services | Durable state |
|---|---|---|---|
| **Gateway VM** | OpenTofu (`infra/hetzner/`) or `sandboxes submit-vm` | `ucloud-gatewayd`, Python gateway API, placement, relay, autoscaler, OCI registry, PostgreSQL 18, observability | `data_root`, PostgreSQL, `/etc/ucloud-sandboxes` |
| **Store node** | OpenTofu or `submit-vm` + Ansible `store` role | `ucloud-stored` (Go chunk cache, package cache, git proxy), optional `ucloud-chunk-index` | Chunk index DB & disk cache (S3 is authoritative) |
| **Sandbox workers** | Autoscaler | `ucloud-noded` (Rust), `uvm-ublk-daemon`, `nydusd` / env I/O | None |
| **Builders** | Autoscaler | `builder_agent.py`, Docker / BuildKit | None |

Always configure **DNS hostnames** (never private IPs) for `gateway_private_host`, `builder.buildx_cache_ref`, `sandbox.network_relays`, `telemetry.endpoint`, and `chunk_store.store_node.url`.

## Configuration

Generate a baseline `"schema": 5` config (unknown or missing keys fail load; full schema in [config.py](../sandboxes/config.py)):

```bash
uv run sandboxes sample-config > deployment.json
```

Required keys: `deployment_id`, `provider`, `data_root`, `node_package_root`, `gateway_private_host`, `relay_postgres` (`dsn_file`, `schema`), `sandbox`, `builder`, `immutable_environments`, and `telemetry.endpoint` (or empty). Keep secrets out of `deployment.json` (S3/provider keys come from env vars; service tokens live in `data_root`).

## Provisioning & convergence

Permanent hosts are managed declaratively under `infra/`:

- **Hetzner Cloud:** provision network, firewalls, Primary IPs, store volume, and Gateway/Store VMs with OpenTofu ([infra/hetzner/README.md](../infra/hetzner/README.md)), then converge with Ansible ([infra/ansible/README.md](../infra/ansible/README.md)). Boot worker snapshots via `scripts/ops/prepare_hetzner_snapshot.sh`.
- **UCloud:** provision permanent VMs with `sandboxes submit-vm`, initialize PostgreSQL (`python -m sandboxes.shared_control migrate ...`), bootstrap with `sandboxes deploy-all-in-one`, and converge ops/observability via Ansible (`infra/ansible/inventories/ucloud.example/`).

On any gateway host, `gateway-reconcile` converges systemd units and waits for health:

```bash
sudo python -m sandboxes.systemd gateway-reconcile --config /etc/ucloud-sandboxes/deployment.json
```

Verify with `curl -fsS https://<gateway-url>/healthz` and `curl -fsS https://<relay-url>/healthz`.

## Releases & upgrades

Build a digest-pinned release directory (wheel + `ucloud-gatewayd` + `ucloud-stored`):

```bash
uv run python scripts/release/build_release.py --out dist/releases/<tag>
```

For worker/builder bundles (`sandbox-node-package.tar.gz`, `builder-node-package.tar.gz`), repack unchanged OS layers instead of rebuilding from scratch:

```bash
python scripts/release/repack_node_bundle.py --source <old-bundle> --wheel <wheel> \
  --noded-build-dir <noded-dir> --output <new-sandbox-bundle>
python scripts/release/derive_builder_bundle.py --source <new-sandbox-bundle> \
  --buildx-deb <deb> --nydus-image <nydus-image> --nydus-image-sha256 <sha> --output <new-builder-bundle>
```

Roll out to Gateway and Store via Ansible (back up first, stop `ucloud-sandbox-registry-prune.timer` during upgrade, run DB migrations if needed, and restart):

```bash
cd infra/ansible
ansible-playbook -i ../../.deploy/<env>/inventory/hosts.yml upgrade.yml \
  -e release_dir=../../dist/releases/<tag>
```

Workers and gateway can run different versions (placement matches advertised capabilities). Drain workers (`POST /v1/nodes/<job>/drain`) to rotate the fleet immediately, or let scale-down replace them. Replay VM init manually with `sandboxes init-vm <job-id> ... --execute`.

## Credentials

Random per-channel tokens live in `data_root` (never expose port `8090`, registry, or private relay port publicly):

| File | Holder | Grants |
|---|---|---|
| `sandbox-api-token` | Clients / SDK | Public sandbox & image routes |
| `gateway-token` | Operators, autoscaler, relay | All gateway routes |
| `heartbeat-token` | Workers | Heartbeats only |
| `node-control-token` | Gateway | Worker control routes |
| `relay-sandbox-token`, `relay-worker-token` | Sandboxes, model workers | Model relay |
| `ssh/gateway-init` | Autoscaler | VM SSH bootstrap |

## Backups & observability

- **Backups (`infra/ansible/roles/ops/`):** Hourly gateway backup (`postgres.dump`, `state/`, `etc/`, `manifest.json`) and 6-hourly store chunk-index backup via `backup_gateway_state.py`. Backups contain credentials — protect backup storage accordingly.
- **Health watch:** `ucloud-sandbox-ops-watch.timer` checks units, `/healthz`, PostgreSQL, disk, store health, and backup age every minute (writes `/var/lib/ucloud-sandboxes/ops-watch.json`; set `ALERT_WEBHOOK_URL` in `/etc/ucloud-sandboxes/alerts.env` for webhook alerts).
- **Metrics & traces (`infra/ansible/roles/observability/`):** OTLP collector (`:4318`), Tempo, VictoriaMetrics (scrapes `/v1/metrics/prometheus` every 15 s), and Grafana.

## Recovery

- **Worker or builder lost:** Autoscaler replaces it. Published parks wake elsewhere; running sandboxes return `410 node_lost`.
- **Store node lost:** Provision a replacement VM with the same hostname, restore the latest `index.sqlite` backup to `/var/lib/ucloud-chunk-index/index.sqlite` (owner `ucloud`, `0600`), run `init-vm --role store` (or Ansible `store` role), and verify `/healthz`. Cache refills from S3 automatically.
- **Gateway lost:** Provision a replacement VM, restore `postgres.dump`, `state/`, and `etc/` from the latest hourly backup, run `scripts/ops/rehome_registry_host.py` if the hostname changed, and converge with `ansible-playbook infra/ansible/site.yml`.

## Adding a cloud provider

Implement `sandboxes.providers.base.ComputeProvider` and register it under the `sandboxes.compute_providers` entry-point group. Target VMs need Linux with `ublk_drv`, `erofs`, `nbd`, `nft_log`, `nfnetlink_log`, and `virtiofs` modules, private reachability from the gateway, PostgreSQL 18 on the gateway, and any S3-compatible object store.
