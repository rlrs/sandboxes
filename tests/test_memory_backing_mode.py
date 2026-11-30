from concurrent.futures import ThreadPoolExecutor
from threading import Event
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from tests import test_split_memory_lifecycle as fixtures
from sandboxes.checkpoint_components import MemoryBackingRef
from sandboxes.memory_backing import MemoryBackingError, MemoryBackingStore


class MemoryBackingModeTests(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.ram = self.root / 'ram'
        self.ram.mkdir(mode=0o700)
        self.quota = fixtures.FakeQuota()
        self.ref = MemoryBackingRef('guest.sandbox-1', 4096)
        self.owner = dict(sandbox_id='guest', sandbox_generation=1)
        self.store = self.open_store()

    def open_store(self):
        with patch('sandboxes.memory_backing.subprocess.run',
                   return_value=SimpleNamespace(stdout='tmpfs rw,noswap\n')):
            return MemoryBackingStore(self.root / 'disk', self.root / 'memory.sqlite',
                                      hard_capacity_bytes=8192, quota=self.quota,
                                      active_root=self.ram)

    def test_cached_mode_read_does_not_wait_for_allocator_io(self):
        self.store.prepare(self.ref, **self.owner)
        entered, release = Event(), Event()
        validate = self.quota.validate_project
        def blocked_validate(*args, **kwargs):
            entered.set()
            if not release.wait(3):
                raise TimeoutError('test failed to release allocator I/O')
            return validate(*args, **kwargs)
        with patch.object(self.quota, 'validate_project', side_effect=blocked_validate), \
                ThreadPoolExecutor(max_workers=2) as pool:
            allocation = pool.submit(self.store.require, self.ref, **self.owner)
            try:
                self.assertTrue(entered.wait(1))
                read = pool.submit(self.store.active_mode, 'guest', 1)
                self.assertEqual(read.result(1), 'ram')
            finally:
                release.set()
            allocation.result(2)

    def test_limit_starts_small_and_moves_within_ceiling_and_capacity(self):
        ref = MemoryBackingRef('guest.sandbox-1', 6144)
        lease = self.store.prepare(ref, **self.owner, limit_bytes=1024)
        self.assertEqual(self.quota.limits[lease.project_id], 1024)
        self.assertEqual(self.store.metrics()['memory_backing_hard_reserved_bytes'], 1024)
        other = MemoryBackingRef('other.sandbox-1', 4096)
        self.store.prepare(other, sandbox_id='other', sandbox_generation=1, limit_bytes=4096)
        # 1024 + 4096 of 8192: raising to the ceiling would overcommit.
        with self.assertRaisesRegex(MemoryBackingError, 'capacity'):
            self.store.set_limit(ref, **self.owner, limit_bytes=6144)
        self.assertEqual(self.quota.limits[lease.project_id], 1024)
        self.assertEqual(self.store.set_limit(ref, **self.owner, limit_bytes=4096), 1024)
        self.assertEqual((self.quota.limits[lease.project_id], self.store.limit_bytes(ref)),
                         (4096, 4096))
        # Lowering changes the kernel limit before the journal charge.
        self.quota.fail = True
        with self.assertRaises(OSError):
            self.store.set_limit(ref, **self.owner, limit_bytes=512)
        self.assertEqual(self.store.limit_bytes(ref), 4096)
        self.quota.fail = False
        self.store.set_limit(ref, **self.owner, limit_bytes=512)
        self.assertEqual(self.store.metrics()['memory_backing_hard_reserved_bytes'], 4608)
        # A capture may exceed the identity ceiling; only capacity bounds it.
        with self.assertRaisesRegex(MemoryBackingError, 'capacity'):
            self.store.set_limit(ref, **self.owner, limit_bytes=8192)
        with self.assertRaisesRegex(MemoryBackingError, 'positive'):
            self.store.set_limit(ref, **self.owner, limit_bytes=0)
        with self.assertRaisesRegex(MemoryBackingError, 'retained'):
            self.store.set_limit(ref, sandbox_id='guest', sandbox_generation=2, limit_bytes=512)

    def test_allocated_bytes_counts_every_block_once(self):
        self.store.prepare(self.ref, **self.owner, limit_bytes=1024)
        generation = self.root / 'disk' / self.ref.allocation_id / 'hibernate-1'
        generation.mkdir()
        (generation / 'pages.img').write_bytes(b'x' * 10000)
        (generation / 'link.img').hardlink_to(generation / 'pages.img')
        allocated = self.store.allocated_bytes(self.ref)
        self.assertGreaterEqual(allocated, 10000)
        before = allocated
        (generation / 'more.img').write_bytes(b'y' * 5000)
        self.assertGreater(self.store.allocated_bytes(self.ref), before)

    def test_journal_from_before_version_3_is_refused_unchanged(self):
        # Versions before 3 were migrated in place up to 0.10.0.
        journal = self.root / 'memory.sqlite'
        with closing(sqlite3.connect(journal)) as conn, conn:
            conn.execute('DROP TABLE allocations')
            conn.execute('CREATE TABLE allocations (allocation_id TEXT PRIMARY KEY, '
                         'sandbox_id TEXT, generation INTEGER, project_id INTEGER, '
                         'quota_bytes INTEGER, state TEXT)')
            conn.execute('INSERT INTO allocations VALUES (?,?,?,?,?,?)',
                         ('guest.sandbox-1', 'guest', 1, 600000, 4096, 'ready'))
            conn.execute('PRAGMA user_version=2')
        with self.assertRaisesRegex(MemoryBackingError, 'version 2 is unsupported'):
            self.open_store()
        with closing(sqlite3.connect(journal)) as conn:
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], 2)
            self.assertEqual(len(conn.execute('PRAGMA table_info(allocations)').fetchall()), 6)
