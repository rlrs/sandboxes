from dataclasses import asdict, replace
import unittest

from sandboxes.config import SandboxPoolConfig
from sandboxes.gateway.placement import sandbox_required_capabilities
from sandboxes.network_policy import SandboxNetworkPolicy
from sandboxes.sandbox import (
    SandboxSpec,
    SandboxSshSpec,
    sandbox_spec_fingerprint,
)

TEST_TIER = "contract"


RELAY = SandboxNetworkPolicy.relay_only()


class NetworkPolicyContractTests(unittest.TestCase):
    def test_strict_contract_and_legacy_fingerprint(self):
        spec = SandboxSpec(id="test", image="image", memory_mb=128, cpus=1, disk_mb=128)
        self.assertNotIn("network_policy", spec.to_dict())
        restricted = replace(spec, network_policy=RELAY)
        restricted.validate()
        self.assertEqual(SandboxSpec.from_dict(restricted.to_dict()), restricted)
        self.assertNotEqual(
            sandbox_spec_fingerprint(spec), sandbox_spec_fingerprint(restricted)
        )
        self.assertEqual(
            sandbox_required_capabilities(restricted.to_dict()),
            ("network-policy-relay-v1:default",),
        )
        for invalid in (
            None,
            [],
            "relay",
            {"egress": "allow"},
            {"egress": "relay"},
            {"egress": "relay", "relay": "../bad"},
            {"relay": "default"},
            {"egress": "relay", "relay": "default", "allow": ["*"]},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                SandboxSpec.from_dict({**spec.to_dict(), "network_policy": invalid})
        for other in (
            replace(restricted, network="none"),
            replace(restricted, dns_servers=("8.8.8.8",)),
            replace(restricted, ssh=SandboxSshSpec(enabled=True)),
        ):
            with self.assertRaises(ValueError):
                other.validate()

    def test_trusted_configuration_is_validated(self):
        config = SandboxPoolConfig.from_dict(
            {
                **asdict(SandboxPoolConfig()),
                "direct_network_allow_tcp": [],
                "network_relays": {"default": "Relay.Example:443"},
            }
        )
        self.assertEqual(config.network_relays, {"default": "relay.example:443"})
        for raw in (
            [],
            {"default": "x:0"},
            {"a\naccept": "x:80"},
            {"default": "https://x"},
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                SandboxPoolConfig.from_dict(
                    {
                        **asdict(SandboxPoolConfig()),
                        "direct_network_allow_tcp": [],
                        "network_relays": raw,
                    }
                )


if __name__ == "__main__":
    unittest.main()
