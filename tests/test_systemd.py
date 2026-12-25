from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from sandboxes.config import DeploymentConfig
from sandboxes.systemd import (
    REGISTRY_CONFIG_PATH,
    REGISTRY_IMAGE,
    registry_gc_command,
    registry_process_environment,
    registry_run_command,
    reconcile_gateway_services,
    require_registry_mount,
    run_registry_gc,
    main,
)


class SystemdHelperTests(unittest.TestCase):
    def test_automatic_maintenance_never_stops_registry_or_evicts(self):
        for command in ('registry-gc', 'registry-pressure'):
            with self.subTest(command=command), TemporaryDirectory() as raw:
                config = self._filesystem_config(Path(raw))
                with patch('sandboxes.systemd.DeploymentConfig.from_file', return_value=config), \
                     patch('sandboxes.systemd.require_registry_mount'), \
                     patch('sandboxes.systemd.registry_disk_usage', return_value=None), \
                     patch('sandboxes.systemd.run_registry_sweep') as sweep, \
                     patch('sandboxes.systemd.run_registry_pressure_cleanup') as pressure, \
                     patch('sandboxes.systemd.subprocess.run') as run, patch('builtins.print'):
                    self.assertEqual(main([command, '--config', '/config']), 0)
                    sweep.assert_not_called()
                    pressure.assert_not_called()
                    run.assert_not_called()

    def test_explicit_window_preserves_fenced_collection(self):
        for command in ('registry-gc', 'registry-pressure'):
            with self.subTest(command=command), TemporaryDirectory() as raw:
                config = self._filesystem_config(Path(raw))
                with patch('sandboxes.systemd.DeploymentConfig.from_file', return_value=config), \
                     patch('sandboxes.systemd.require_registry_mount'), \
                     patch('sandboxes.systemd.run_registry_sweep', return_value=None) as sweep, \
                     patch('sandboxes.systemd.run_registry_pressure_cleanup', return_value={}) as pressure, \
                     patch('builtins.print'):
                    self.assertEqual(main([command, '--config', '/config', '--allow-service-interruption']), 0)
                    (sweep if command == 'registry-gc' else pressure).assert_called_once()

    @staticmethod
    def _filesystem_config(root: Path) -> DeploymentConfig:
        raw = DeploymentConfig.default("project").to_dict()
        store = raw["registry_store"]
        assert isinstance(store, dict)
        store["mount_point"] = str(root)
        store["data_root"] = str(root / "registry")
        return DeploymentConfig.from_dict(raw)

    @staticmethod
    def _s3_config() -> DeploymentConfig:
        raw = DeploymentConfig.default("project").to_dict()
        raw["registry_store"] = {
            "kind": "s3",
            "mount_point": "",
            "data_root": "",
            "endpoint": "https://hel1.your-objectstorage.com",
            "bucket": "sandboxes",
            "region": "hel1",
            "prefix": "production/oci",
            "access_key_id_env": "REGISTRY_ACCESS_KEY",
            "secret_access_key_env": "REGISTRY_SECRET_KEY",
            "force_path_style": False,
        }
        return DeploymentConfig.from_dict(raw)

    def test_registry_uses_host_network_without_docker_port_publishing(self) -> None:
        config = DeploymentConfig.default("project")

        command = registry_run_command(config)

        self.assertIn("--network", command)
        self.assertIn("host", command)
        self.assertIn("REGISTRY_HTTP_ADDR", command)
        self.assertEqual(
            registry_process_environment(config)["REGISTRY_HTTP_ADDR"],
            f"0.0.0.0:{config.registry_port}",
        )
        self.assertNotIn("-p", command)
        self.assertEqual(command[-1], REGISTRY_IMAGE)

    def test_registry_mount_fails_closed(self) -> None:
        config = DeploymentConfig.default()
        with (
            patch.object(Path, "is_mount", return_value=False),
            patch.object(Path, "read_text", return_value="1 0 8:1 / / rw - ext4 /dev/sda1 rw\n"),
            self.assertRaisesRegex(
                RuntimeError,
                "registry storage is not mounted",
            ),
        ):
            require_registry_mount(config)

    def test_registry_mount_accepts_linux_bind_mount_via_mountinfo(self) -> None:
        config = DeploymentConfig.default()
        mount_path = str(Path(config.registry_mount_point).resolve())
        mountinfo = f"99 1 8:1 /var/lib/ucloud-registry-local {mount_path} rw - ext4 /dev/sda1 rw\n"
        with (
            patch.object(Path, "is_mount", return_value=False),
            patch.object(Path, "read_text", return_value=mountinfo),
        ):
            require_registry_mount(config)

    def test_registry_gc_restarts_registry_after_gc_failure(self) -> None:
        calls: list[list[str]] = []

        def runner(
            command: list[str],
            *,
            check: bool,
            text: bool,
            env: dict[str, str] | None = None,
            capture_output: bool = False,
        ) -> subprocess.CompletedProcess[str]:
            self.assertTrue(check)
            self.assertTrue(text)
            calls.append(command)
            if command[:2] == ["docker", "run"]:
                raise subprocess.CalledProcessError(1, command)
            return subprocess.CompletedProcess(command, 0, "", "")

        with (
            TemporaryDirectory() as raw_dir,
            self.assertRaises(subprocess.CalledProcessError),
        ):
            config = self._filesystem_config(Path(raw_dir))
            data_dir = config.registry_data_dir()
            (data_dir / "docker" / "registry" / "v2" / "repositories").mkdir(
                parents=True
            )
            run_registry_gc(
                config=config,
                lock_file=Path(raw_dir) / "maintenance",
                writer_lock=Path(raw_dir) / "writer",
                runner=runner,
            )

        self.assertEqual(
            calls[0],
            ["systemctl", "stop", "ucloud-sandbox-registry.service"],
        )
        self.assertEqual(calls[1][0], "docker")
        self.assertEqual(calls[2][-1], REGISTRY_CONFIG_PATH)
        self.assertEqual(
            calls[3],
            ["systemctl", "start", "ucloud-sandbox-registry.service"],
        )

    def test_s3_registry_forwards_secrets_without_process_arguments(self) -> None:
        config = self._s3_config()
        source = {
            "REGISTRY_ACCESS_KEY": "access-value",
            "REGISTRY_SECRET_KEY": "secret-value",
        }

        command = registry_run_command(config)
        environment = registry_process_environment(config, environ=source)

        self.assertNotIn("access-value", command)
        self.assertNotIn("secret-value", command)
        self.assertNotIn("-v", command)
        self.assertEqual(environment["REGISTRY_STORAGE"], "s3")
        self.assertEqual(environment["REGISTRY_STORAGE_S3_ACCESSKEY"], "access-value")
        self.assertEqual(environment["REGISTRY_STORAGE_S3_SECRETKEY"], "secret-value")
        self.assertEqual(
            environment["REGISTRY_STORAGE_S3_ROOTDIRECTORY"],
            "production/oci",
        )
        self.assertEqual(environment["REGISTRY_STORAGE_S3_FORCEPATHSTYLE"], "false")

    def test_s3_registry_gc_scans_remote_store_without_mount(self) -> None:
        config = self._s3_config()
        calls: list[tuple[list[str], dict[str, str] | None]] = []

        def runner(
            command: list[str],
            *,
            check: bool,
            text: bool,
            env: dict[str, str] | None = None,
            capture_output: bool = False,
        ) -> subprocess.CompletedProcess[str]:
            calls.append((command, env))
            return subprocess.CompletedProcess(command, 0, "", "")

        with TemporaryDirectory() as raw_dir:
            run_registry_gc(
                config=config,
                lock_file=Path(raw_dir) / "maintenance",
                writer_lock=Path(raw_dir) / "writer",
                runner=runner,
                environ={
                    "REGISTRY_ACCESS_KEY": "access-value",
                    "REGISTRY_SECRET_KEY": "secret-value",
                },
            )

        self.assertEqual(calls[0][0][0], "systemctl")
        self.assertEqual(calls[2][0], registry_gc_command(config))
        self.assertEqual(
            calls[2][1]["REGISTRY_STORAGE_S3_SECRETKEY"],
            "secret-value",
        )
        self.assertEqual(calls[3][0][0], "systemctl")

    def test_gateway_reconcile_starts_core_services_and_checks_health(self) -> None:
        commands: list[list[str]] = []
        health: list[str] = []

        def runner(command: list[str], *, check: bool, text: bool) -> subprocess.CompletedProcess[str]:
            self.assertTrue(text)
            commands.append(command)
            return subprocess.CompletedProcess(command, 0, "", "")

        reconcile_gateway_services(config=DeploymentConfig.default("project"), runner=runner,
                                   wait_for=lambda name, _url: health.append(name))
        self.assertIn(["systemctl", "enable", "ucloud-sandbox-gateway.service"], commands)
        self.assertEqual(health, ["registry", "gateway", "relay"])

    def test_gateway_is_ready_even_if_relay_restart_fails(self) -> None:
        running = set()
        healthy = set()

        def systemctl(command, *, check, text):
            _, action, *units = command
            if action in ("stop", "restart"):
                running.difference_update(units)
                if "ucloud-sandbox-relay.service" in units:
                    raise subprocess.CalledProcessError(1, command)
                if action == "restart":
                    running.update(units)
            return subprocess.CompletedProcess(command, 0)

        with self.assertRaises(subprocess.CalledProcessError):
            reconcile_gateway_services(
                config=DeploymentConfig.default("project"), runner=systemctl,
                wait_for=lambda name, url: healthy.add(name),
                gatewayd_binary=Path(__file__), gatewayd_unit=Path(__file__),
            )
        self.assertIn("gateway", healthy)
        for name in ("gateway", "gatewayd", "placement", "autoscaler"):
            self.assertIn(f"ucloud-sandbox-{name}.service", running)

    def test_gateway_reconcile_manages_gatewayd_when_installed(self) -> None:
        with TemporaryDirectory() as raw_dir:
            root = Path(raw_dir)
            binary = root / "ucloud-gatewayd"
            unit = root / "ucloud-sandbox-gatewayd.service"
            binary.write_text("#!/bin/sh\n", encoding="utf-8")
            unit.write_text("[Unit]\n", encoding="utf-8")

            commands: list[list[str]] = []
            reconcile_gateway_services(
                config=DeploymentConfig.default("project"),
                runner=lambda command, *, check, text: commands.append(command)
                or subprocess.CompletedProcess(command, 0, "", ""),
                wait_for=lambda _name, _url: None,
                gatewayd_binary=binary,
                gatewayd_unit=unit,
            )
            self.assertIn(["systemctl", "enable", "ucloud-sandbox-gatewayd.service"], commands)
            self.assertIn(["systemctl", "restart", "ucloud-sandbox-gatewayd.service"], commands)
            gw_idx = commands.index(["systemctl", "restart", "ucloud-sandbox-gateway.service"])
            gd_idx = commands.index(["systemctl", "restart", "ucloud-sandbox-gatewayd.service"])
            self.assertLess(gw_idx, gd_idx)

            commands_without: list[list[str]] = []
            reconcile_gateway_services(
                config=DeploymentConfig.default("project"),
                runner=lambda command, *, check, text: commands_without.append(command)
                or subprocess.CompletedProcess(command, 0, "", ""),
                wait_for=lambda _name, _url: None,
                gatewayd_binary=root / "missing-gatewayd",
                gatewayd_unit=unit,
            )
            self.assertNotIn(["systemctl", "restart", "ucloud-sandbox-gatewayd.service"], commands_without)


if __name__ == "__main__":
    unittest.main()
