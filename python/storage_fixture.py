"""Synthetic local filesystem fixture; never production configuration discovery."""
from pathlib import Path
from resource_guard import mounts, containing_mount


def test_policy(cache):
    cache = Path(cache).resolve(strict=True)
    result = []
    for name, path in [('cache', cache), ('database', cache/'test-data'), ('wal', cache/'test-wal')]:
        path.mkdir(exist_ok=True)
        mount = containing_mount(str(path), mounts())
        result.append(dict(mount, name=name, path=str(path), minFreeBytes=0))
    return {'filesystems': result, 'walMaxBytes': 1048576, 'intervalMs': 100}
