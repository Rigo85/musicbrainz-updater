"""Read-only Linux storage policy. No mount, cleanup or unrelated SQL actions."""
import os
from pathlib import Path
import re
import stat
import threading
from packet_validation import PacketError

CODES = frozenset({'guard_configuration', 'guard_mount', 'guard_path', 'guard_unreadable',
                   'guard_free_space', 'guard_wal_size', 'guard_wal_layout'})


def _path(value):
    if not isinstance(value, str) or not value.startswith('/') or os.path.normpath(value) != value or '\x00' in value:
        raise PacketError('guard_configuration')
    return value


def checked_policy(value):
    if not isinstance(value, dict) or set(value) != {'filesystems', 'walMaxBytes', 'intervalMs'}:
        raise PacketError('guard_configuration')
    if type(value['intervalMs']) is not int or not 100 <= value['intervalMs'] <= 5000 or \
            type(value['walMaxBytes']) is not int or not 0 < value['walMaxBytes'] <= 2**53-1:
        raise PacketError('guard_configuration')
    entries = value['filesystems']
    if not isinstance(entries, list) or len(entries) != 3 or {x.get('name') for x in entries if isinstance(x, dict)} != {'cache', 'database', 'wal'}:
        raise PacketError('guard_configuration')
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) not in ({'name', 'path', 'mountPoint', 'device', 'fsType', 'source', 'minFreeBytes'}, {'name', 'path', 'mountPoint', 'uuid', 'fsType', 'minFreeBytes'}):
            raise PacketError('guard_configuration')
        _path(entry['path']); _path(entry['mountPoint'])
        if 'uuid' in entry:
            if not isinstance(entry['uuid'], str) or not re.fullmatch(r'[A-Za-z0-9-]{4,64}', entry['uuid']):
                raise PacketError('guard_configuration')
        elif not isinstance(entry['device'], str) or not re.fullmatch(r'\d+:\d+', entry['device']) or not isinstance(entry['source'], str) or not entry['source'] or len(entry['source']) > 4096:
            raise PacketError('guard_configuration')
        if not isinstance(entry['fsType'], str) or not entry['fsType'] or len(entry['fsType']) > 64 or type(entry['minFreeBytes']) is not int or not 0 <= entry['minFreeBytes'] <= 2**53-1:
            raise PacketError('guard_configuration')
    return value


def _unescape(value):
    return re.sub(r'\\([0-7]{3})', lambda m: chr(int(m[1], 8)), value)


def mounts(text=None):
    if text is None:
        text = Path('/proc/self/mountinfo').read_text()
    result = []
    for line in text.splitlines():
        left, right = line.split(' - ', 1); a, b = left.split(), right.split()
        result.append({'device': a[2], 'mountPoint': _unescape(a[4]), 'fsType': b[0], 'source': _unescape(b[1])})
    return result


def containing_mount(path, entries):
    matches = [m for m in entries if path == m['mountPoint'] or path.startswith(m['mountPoint'].rstrip('/')+'/')]
    if not matches:
        raise PacketError('guard_mount')
    return max(matches, key=lambda m: len(m['mountPoint']))


def uuid_device(uuid):
    try:
        info = os.stat('/dev/disk/by-uuid/'+uuid)
        if not stat.S_ISBLK(info.st_mode):
            raise PacketError('guard_mount')
        return f'{os.major(info.st_rdev)}:{os.minor(info.st_rdev)}'
    except OSError:
        raise PacketError('guard_mount') from None


def probe(policy):
    checked_policy(policy)
    try:
        table = mounts(); result = []
        for entry in policy['filesystems']:
            path = entry['path']
            actual = containing_mount(path, table)
            if actual['mountPoint'] != entry['mountPoint'] or actual['fsType'] != entry['fsType']:
                raise PacketError('guard_mount')
            if 'uuid' in entry:
                if actual['device'] != uuid_device(entry['uuid']):
                    raise PacketError('guard_mount')
            elif actual['device'] != entry['device'] or actual['source'] != entry['source']:
                raise PacketError('guard_mount')
            if str(Path(path).resolve(strict=True)) != path or not Path(path).is_dir():
                raise PacketError('guard_path')
            device = os.stat(path).st_dev
            if f'{os.major(device)}:{os.minor(device)}' != actual['device']:
                raise PacketError('guard_mount')
            fs = os.statvfs(path); free = fs.f_bavail * fs.f_frsize
            if free < entry['minFreeBytes']:
                raise PacketError('guard_free_space')
            result.append({'name': entry['name'], 'freeBytes': free, 'device': actual['device']})
        wal = next(e['path'] for e in policy['filesystems'] if e['name'] == 'wal')
        total = 0; count = 0
        with os.scandir(wal) as files:
            for item in files:
                count += 1
                if count > 10000:
                    raise PacketError('guard_wal_layout')
                info = item.stat(follow_symlinks=False)
                if stat.S_ISREG(info.st_mode):
                    total += info.st_size
                elif stat.S_ISDIR(info.st_mode) and item.name == 'archive_status':
                    continue
                else:
                    raise PacketError('guard_wal_layout')
                if total >= policy['walMaxBytes']:
                    raise PacketError('guard_wal_size')
        # Detect a mount replaced while checking paths. No files are created.
        after = mounts()
        for entry in policy['filesystems']:
            if containing_mount(entry['path'], after) != containing_mount(entry['path'], table):
                raise PacketError('guard_mount')
        return {'filesystems': result, 'walBytes': total}
    except PacketError:
        raise
    except (FileNotFoundError, NotADirectoryError):
        raise PacketError('guard_path') from None
    except (OSError, ValueError, IndexError):
        raise PacketError('guard_unreadable') from None


class ResourceMonitor:
    """An applicator-owned watcher survives loss of its Node parent.

    cancel only targets this applicator's PostgreSQL connection. Synchronous
    checks at packet/commit boundaries cover cancellation during an idle moment.
    """
    def __init__(self, policy, cancel, checker=probe):
        self.policy = checked_policy(policy)
        self.cancel = cancel; self.checker = checker; self.failure = None
        self.stopped = threading.Event(); self.thread = None

    def check(self):
        if self.failure:
            raise PacketError(self.failure)
        try:
            return self.checker(self.policy)
        except PacketError as error:
            self.failure = str(error) if str(error) in CODES else 'guard_unreadable'
            raise PacketError(self.failure) from None

    def start(self):
        self.check()
        def watch():
            while not self.stopped.wait(self.policy['intervalMs']/1000):
                try:
                    self.check()
                except PacketError:
                    try: self.cancel()
                    except Exception: pass
                    return
        self.thread = threading.Thread(target=watch, daemon=True, name='own-storage-guard')
        self.thread.start()
        return self

    def close(self):
        self.stopped.set()
        if self.thread:
            self.thread.join(timeout=6)
