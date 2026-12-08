import copy
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
from resource_guard import probe, mounts, containing_mount, checked_policy, ResourceMonitor
from packet_validation import PacketError
from storage_fixture import test_policy


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='mb-guard-')
        self.root = Path(self.tmp.name); self.policy = test_policy(self.root)
    def tearDown(self): self.tmp.cleanup()

    def test_uuid_matches_current_device_without_pinning_old_device_name(self):
        policy=copy.deepcopy(self.policy)
        devices=[]
        for entry in policy['filesystems']:
            devices.append(entry.pop('device'));entry.pop('source');entry['uuid']='TEST-UUID'
        with patch('resource_guard.uuid_device', side_effect=devices):
            self.assertEqual(probe(policy)['walBytes'],0)
        with patch('resource_guard.uuid_device', return_value='999:999'):
            with self.assertRaisesRegex(PacketError,'guard_mount'):probe(policy)

    def test_uuid_must_resolve_to_block_device_and_missing_identity_fails(self):
        from resource_guard import uuid_device
        from types import SimpleNamespace
        import os,stat
        with patch('resource_guard.os.stat',return_value=SimpleNamespace(st_mode=stat.S_IFBLK,st_rdev=os.makedev(8,113))):
            self.assertEqual(uuid_device('TEST-UUID'),'8:113')
        with patch('resource_guard.os.stat',return_value=SimpleNamespace(st_mode=stat.S_IFREG)):
            with self.assertRaisesRegex(PacketError,'guard_mount'):uuid_device('TEST-UUID')
        with patch('resource_guard.os.stat',side_effect=FileNotFoundError):
            with self.assertRaisesRegex(PacketError,'guard_mount'):uuid_device('TEST-UUID')

    def test_real_paths_and_free_space(self):
        before = sorted(p.name for p in self.root.iterdir())
        result = probe(self.policy)
        self.assertEqual(result['walBytes'], 0)
        self.assertEqual(len(result['filesystems']), 3)
        self.assertEqual(before, sorted(p.name for p in self.root.iterdir()))

    def test_wrong_device_mount_or_source_fails_closed(self):
        for field, value in [('device','999:999'), ('mountPoint','/missing'), ('source','different'), ('fsType','different')]:
            p = copy.deepcopy(self.policy);p['filesystems'][0][field] = value
            with self.assertRaisesRegex(PacketError,'guard_mount'): probe(p)

    def test_escaped_mount_points_and_longest_match(self):
        data = '1 0 8:1 / / rw - ext4 /dev/example rw\n2 1 8:2 / /media/with\\040space rw - ext4 /dev/other rw\n'
        table = mounts(data)
        self.assertEqual(containing_mount('/media/with space/data',table)['device'],'8:2')
        self.assertEqual(containing_mount('/media/with space-other/data',table)['device'],'8:1')

    def test_missing_directory_or_symlink_is_not_created_or_followed(self):
        p = copy.deepcopy(self.policy);p['filesystems'][0]['path'] = str(self.root/'missing')
        with self.assertRaisesRegex(PacketError,'guard_path'): probe(p)
        self.assertFalse((self.root/'missing').exists())
        (self.root/'alias').symlink_to(self.root/'test-data',target_is_directory=True)
        p['filesystems'][0]['path'] = str(self.root/'alias')
        with self.assertRaisesRegex(PacketError,'guard_path'): probe(p)

    def test_reserve_and_wal_growth_stop_without_deleting_anything(self):
        p = copy.deepcopy(self.policy);p['filesystems'][1]['minFreeBytes'] = 2**53-1
        with self.assertRaisesRegex(PacketError,'guard_free_space'): probe(p)
        wal = self.root/'test-wal'/'segment';wal.write_bytes(b'x'*100)
        p = copy.deepcopy(self.policy);p['walMaxBytes'] = 100
        with self.assertRaisesRegex(PacketError,'guard_wal_size'): probe(p)
        self.assertEqual(wal.stat().st_size,100)

    def test_wal_symlink_and_unexpected_directory_rejected(self):
        item = self.root/'test-wal'/'segment';item.symlink_to(self.root/'test-data')
        with self.assertRaisesRegex(PacketError,'guard_wal_layout'): probe(self.policy)
        item.unlink();item.mkdir()
        with self.assertRaisesRegex(PacketError,'guard_wal_layout'): probe(self.policy)

    def test_bad_configuration_and_unreadable_path_do_not_pass(self):
        for value in [None,{}, {**self.policy,'intervalMs':1}, {**self.policy,'walMaxBytes':False}]:
            with self.assertRaisesRegex(PacketError,'guard_configuration'):checked_policy(value)
        with patch('resource_guard.os.statvfs',side_effect=PermissionError('private path')):
            with self.assertRaisesRegex(PacketError,'guard_unreadable'):probe(self.policy)

    def test_background_monitor_cancels_only_its_callback_and_latches_failure(self):
        cancelled = threading.Event();monitor = ResourceMonitor(self.policy,cancelled.set).start()
        try:
            (self.root/'test-wal'/'segment').write_bytes(b'x'*self.policy['walMaxBytes'])
            self.assertTrue(cancelled.wait(2))
            (self.root/'test-wal'/'segment').unlink()
            with self.assertRaisesRegex(PacketError,'guard_wal_size'):monitor.check()
        finally:monitor.close()
        self.assertFalse(monitor.thread.is_alive())
