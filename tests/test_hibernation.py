from dataclasses import replace
import unittest

from sandboxes.hibernation import (
    HibernationDiskReservation,
    HibernationRuntimeFingerprint,
    hibernation_disk_reservation_mb,
)


DIGEST_A = "a" * 64
DIGEST_B = "b" * 64
DIGEST_C = "c" * 64
RUNSC_COMMIT = "e" * 40


class HibernationTests(unittest.TestCase):
    def test_disk_guarantee_retains_allocator_growth_and_private_capture_overlap(self):
        below = HibernationDiskReservation.for_sandbox(memory_mb=1023, writable_disk_mb=4096)
        boundary = HibernationDiskReservation.for_sandbox(memory_mb=1024, writable_disk_mb=4096)
        self.assertEqual(below.memory_backing_mb, 1024)
        self.assertEqual(boundary.memory_backing_mb, 2048)
        self.assertEqual(boundary.private_checkpoint_mb, 1024)
        self.assertEqual(boundary.total_mb, 7232)
        self.assertEqual(
            hibernation_disk_reservation_mb(memory_mb=1024, writable_disk_mb=4096),
            boundary.total_mb,
        )
        with self.assertRaises(ValueError):
            HibernationDiskReservation(4096, 2048, -1, 64)

    def test_node_compatibility_excludes_only_sandbox_rootfs(self) -> None:
        runtime = HibernationRuntimeFingerprint(
            runsc_sha256=DIGEST_A,
            runsc_commit=RUNSC_COMMIT,
            platform="systrap",
            architecture="x86_64",
            page_size=4096,
            cpu_features_sha256=DIGEST_B,
            boot_config_sha256=DIGEST_C,
            rootfs_sha256=DIGEST_A,
        )
        self.assertEqual(
            replace(runtime, rootfs_sha256=DIGEST_C).node_compatibility_sha256,
            runtime.node_compatibility_sha256,
        )
        for field, value in (
            ("runsc_sha256", DIGEST_C),
            ("runsc_commit", "f" * 40),
            ("boot_config_sha256", DIGEST_A),
        ):
            with self.subTest(field=field):
                self.assertNotEqual(
                    replace(runtime, **{field: value}).node_compatibility_sha256,
                    runtime.node_compatibility_sha256,
                )


if __name__ == "__main__":
    unittest.main()
