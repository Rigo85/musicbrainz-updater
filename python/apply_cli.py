"""Private stdin protocol. No connection strings or tokens in argv/output."""
from target import CODES as TARGET_CODES
import contextlib
import json
import os
import signal
import stat
import sys
from uuid import UUID

from mirror_scope import CODES as SCOPE_CODES
from packet_signature import CODES as SIGNATURE_CODES
from resource_guard import CODES as GUARD_CODES, checked_policy
import psycopg2
from applicator import Applicator, PacketError, checked_scope, lab_dsn

SAFE_PACKET_CODES = frozenset({
    'writer_busy', 'paused', 'cancelled', 'invalid_scope', 'checkpoint_scope_required',
    'invalid_batch_range', 'incomplete_downloads', 'invalid_checkpoint',
    'checkpoint_not_applied', 'checkpoint_not_next', 'unexpected_rowcount',
    'upstream_pin_mismatch', 'receipt_checkpoint_mismatch', 'invalid_profile',
    'unknown_batch', 'missing_package', 'invalid_packet_path', 'invalid_packet_file',
    'packet_changed', 'packet_hash_mismatch', 'unknown_staged_table',
    'unknown_staged_column', 'invalid_staged_operation', 'invalid_staged_values',
    'missing_old_key', 'missing_new_values', 'batch_checkpoint_mismatch',
    'mutation_outside_scope', 'invalid_private_file', 'invalid_request',
    'lab_target_required', 'lab_server_required', 'cycle_request_mismatch',
}) | GUARD_CODES | SIGNATURE_CODES | SCOPE_CODES | TARGET_CODES


def read_connection(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd) as f:
        s = os.fstat(f.fileno())
        if not stat.S_ISREG(s.st_mode) or s.st_mode & 0o077 or s.st_uid != os.getuid() or s.st_size > 16384:
            raise PacketError('invalid_private_file')
        return lab_dsn(f.read(16385).strip())


def execute(request, factory=Applicator):
    if not isinstance(request, dict) or set(request) - {'storage','requireSignatures','requireMirrorScope'} != {'databaseFile', 'batch', 'schema', 'initial', 'target', 'scope', 'cache', 'upstream'}:
        raise PacketError('invalid_request')
    batch = str(UUID(request['batch']))
    if any(type(request[k]) is not int for k in ('schema', 'initial', 'target')):
        raise PacketError('invalid_request')
    scope = sorted(checked_scope(request['scope']))
    dsn = read_connection(request['databaseFile'])
    options = {'storage': checked_policy(request['storage'])} if 'storage' in request else {}
    if 'requireSignatures' in request:
        if type(request['requireSignatures']) is not bool: raise PacketError('invalid_request')
        options['require_signatures'] = request['requireSignatures']
    if 'requireMirrorScope' in request:
        if type(request['requireMirrorScope']) is not bool: raise PacketError('invalid_request')
        options['require_mirror_scope'] = request['requireMirrorScope']
    return factory(dsn, request['upstream'], request['cache'], **options).apply(batch,
        preparation=(request['schema'], request['initial'], request['target'], scope))


def main(factory=Applicator):
    def stop(_sig, _frame):
        # Further termination requests must not interrupt rollback/close.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        raise PacketError('cancelled')
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        raw = sys.stdin.buffer.read(65537)
        if len(raw) > 65536:
            raise PacketError('invalid_request')
        request = json.loads(raw)
        # Upstream progress is not our public protocol and may expose data.
        with open(os.devnull, 'w') as sink, contextlib.redirect_stdout(sink), contextlib.redirect_stderr(sink):
            result = execute(request, factory)
        print(json.dumps({'ok': True, 'result': result}), flush=True)
        return 0
    except BaseException as error:
        code = 'application_failed'
        if isinstance(error, PacketError) and str(error) in SAFE_PACKET_CODES:
            code = str(error)
        elif isinstance(error, psycopg2.Error) and error.pgcode:
            code = 'sql_' + error.pgcode
        print(json.dumps({'ok': False, 'code': code}), flush=True)
        return 1


if __name__ == '__main__':
    sys.exit(main())
