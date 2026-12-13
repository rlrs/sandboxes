from dataclasses import replace
import unittest

from sandboxes.environment_manifest import EnvironmentManifest


class EnvironmentManifestTests(unittest.TestCase):
    def test_round_trip_preserves_component_order(self):
        manifest = EnvironmentManifest(
            base="sha256:" + "a" * 64,
            workspace="sha256:" + "b" * 64,
            toolkits=("sha256:" + "c" * 64, "sha256:" + "d" * 64),
        )
        self.assertEqual(EnvironmentManifest.from_dict(manifest.to_dict()), manifest)
        self.assertNotEqual(
            replace(manifest, toolkits=tuple(reversed(manifest.toolkits))).sha256,
            manifest.sha256,
        )
        self.assertNotEqual(replace(manifest, workspace=None).sha256, manifest.sha256)

    def test_decoder_rejects_unknown_and_mutable_identity(self):
        valid = EnvironmentManifest(base="sha256:" + "a" * 64).to_dict()
        for bad in (
            {**valid, "base": "image:latest"},
            {**valid, "schema": True},
            {**valid, "schema": 2},
            {**valid, "composition": "bind-mounts"},
            {**valid, "toolkits": "sha256:" + "b" * 64},
            {**valid, "unexpected": 1},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                EnvironmentManifest.from_dict(bad)
