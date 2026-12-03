"""Invariants for the declarative permanent infrastructure under infra/."""

from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]
HETZNER_TF = ROOT / "infra" / "hetzner" / "main.tf"
ANSIBLE_ROOT = ROOT / "infra" / "ansible"


class DeclarativeInfraInvariantTests(unittest.TestCase):
    def test_hetzner_tofu_protects_stateful_resources_and_firewalls(self) -> None:
        tf = HETZNER_TF.read_text(encoding="utf-8")
        # Primary IPs and the persistent chunk-store volume must never be destroyed accidentally.
        self.assertGreaterEqual(tf.count("prevent_destroy = true"), 3)
        self.assertGreaterEqual(tf.count("auto_delete = false"), 2)
        # Gateway firewall exposes HTTP/HTTPS and gates SSH behind an explicit CIDR variable.
        self.assertIn('port        = "80"', tf)
        self.assertIn('port        = "443"', tf)
        self.assertIn('port        = "22"', tf)
        self.assertIn("var.gateway_ssh_source_cidrs", tf)
        # Worker firewall stays deny-inbound (no rules block).
        self.assertIn('resource "hcloud_firewall" "workers"', tf)

    def test_observability_role_is_pinned_bounded_private_and_local(self) -> None:
        role = ANSIBLE_ROOT / "roles" / "observability"
        combined = "\n".join(
            path.read_text(encoding="utf-8")
            for path in sorted(role.rglob("*"))
            if path.is_file()
        )
        for required in (
            "grafana/tempo:2.10.7",
            "victoriametrics/victoria-metrics:v1.148.0",
            "otel/opentelemetry-collector-contrib:0.153.0",
            "grafana/grafana:13.2.4",
            "yesoreyeram-infinity-datasource@4.1.1",
            "GF_PLUGINS_PREINSTALL_AUTO_UPDATE=false",
            "-promscrape.config=/etc/victoria/scrape.yaml",
            "metrics_path: /v1/metrics/prometheus",
            "-p 127.0.0.1:3200:3200",
            "-p 127.0.0.1:8428:8428",
            "-p 127.0.0.1:{{ gateway_grafana_port }}:3000",
            "block_retention: {{ observability_tempo_retention }}",
            "--cpu-shares 256",
            "GF_AUTH_ANONYMOUS_ENABLED=false",
            "/usr/local/bin/ucloud-observability-report",
        ):
            self.assertIn(required, combined)
        self.assertNotIn("-p 0.0.0.0:", combined)
        self.assertNotIn("GF_AUTH_ANONYMOUS_ENABLED=true", combined)
        # A store crash loop must not restart Grafana and the collector with it.
        self.assertNotIn("Requires=ucloud-telemetry-", combined)
        self.assertIn("/work/|/mnt/ucloud/", combined)

    def test_nginx_ingress_template_enforces_tls_and_grafana_ops_auth(self) -> None:
        site = (
            ANSIBLE_ROOT / "roles" / "gateway_ingress" / "templates" / "nginx-site.conf.j2"
        ).read_text(encoding="utf-8")
        for required in (
            "ssl_protocols TLSv1.2 TLSv1.3;",
            "server_tokens off;",
            "proxy_request_buffering off;",
            "proxy_buffering off;",
            "auth_request /_ucloud_grafana_session;",
            "if ($http_x_ucloud_ops != 1)",
            "include /etc/nginx/ucloud-sandboxes-ops-token.conf;",
            "proxy_set_header Proxy-Authorization \"\";",
        ):
            self.assertIn(required, site)

    def test_gateway_and_store_roles_wire_gatewayd_and_token_verification(self) -> None:
        gw_tasks = (ANSIBLE_ROOT / "roles" / "gateway" / "tasks" / "main.yml").read_text(encoding="utf-8")
        gw_handlers = (ANSIBLE_ROOT / "roles" / "gateway" / "handlers" / "main.yml").read_text(encoding="utf-8")
        store_tasks = (ANSIBLE_ROOT / "roles" / "store" / "tasks" / "main.yml").read_text(encoding="utf-8")
        self.assertIn("ucloud-sandbox-gatewayd.service", gw_tasks)
        self.assertIn("gateway-reconcile", gw_handlers)
        self.assertIn("ucloud-sandbox-registry-pressure.service", gw_tasks)
        self.assertIn("ucloud-sandbox-upstream-mirror@.service", gw_tasks)
        self.assertIn("ucloud-sandbox-upstream-mirror-trim.service", gw_tasks)
        self.assertIn("ucloud-stored.service", store_tasks)
        self.assertIn("store_use_unified_daemon", store_tasks)
        self.assertIn("store_item.stat.checksum == gw_item.stat.checksum", store_tasks)


if __name__ == "__main__":
    unittest.main()
