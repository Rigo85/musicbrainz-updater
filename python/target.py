"""Explicit private binding for a managed replica; no implicit live fallback."""
import json, os, re, stat
from urllib.parse import urlsplit, unquote
from packet_validation import PacketError

CODES=frozenset({'target_configuration','target_private_file','target_connection',
                 'target_server','target_schema','target_replication_disabled'})
def managed_target():
    path=os.environ.get('MB_UPDATER_TARGET_FILE')
    if not path:return None
    try:
        fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
        with os.fdopen(fd) as f:
            s=os.fstat(f.fileno())
            if not stat.S_ISREG(s.st_mode) or s.st_uid!=os.getuid() or s.st_mode&0o077 or s.st_size>16384:
                raise PacketError('target_private_file')
            c=json.load(f)
        if (not isinstance(c,dict) or set(c)!=set(('host','port','database','role','databaseOid','serverMajor','schemaSequence','replicationEnabled')) or
            c['host'] not in ('127.0.0.1','::1') or type(c['port']) is not int or not 1<=c['port']<=65535 or
            any(not isinstance(c[k],str) or not re.fullmatch(r'[a-z_][a-z0-9_]{0,62}',c[k]) for k in ('database','role')) or
            type(c['databaseOid']) is not int or c['databaseOid']<1 or c['serverMajor']!=16 or c['schemaSequence']!=31 or
            type(c['replicationEnabled']) is not bool):raise PacketError('target_configuration')
        return c
    except PacketError:raise
    except Exception:raise PacketError('target_private_file') from None

def target_dsn(value,inspection=False):
    c=managed_target()
    try:u=urlsplit(value);port=u.port or 5432
    except Exception:raise PacketError('target_connection') from None
    if u.scheme not in ('postgres','postgresql') or u.query or u.fragment:raise PacketError('target_connection')
    if c is None:
        if u.hostname not in ('localhost','127.0.0.1','::1') or not re.fullmatch(r'/musicbrainz_updater_test_[a-z0-9_]+',u.path):
            raise PacketError('lab_target_required')
    else:
        if (u.hostname!=c['host'] or port!=c['port'] or unquote(u.path[1:])!=c['database'] or
            unquote(u.username or '')!=c['role']):raise PacketError('target_connection')
        if not inspection and not c['replicationEnabled']:raise PacketError('target_replication_disabled')
    return value

def verify_target(db,inspection=False):
    c=managed_target()
    with db.cursor() as cur:
        cur.execute("""SELECT current_database(),current_user,session_user,
          (SELECT oid::int FROM pg_database WHERE datname=current_database()),current_setting('server_version_num')::int""")
        name,role,session_role,oid,version=cur.fetchone()
        if not 160000<=version<170000:raise PacketError('target_server')
        if c is None:
            if not re.fullmatch(r'musicbrainz_updater_test_[a-z0-9_]+',name):raise PacketError('lab_server_required')
            return
        p=db.get_dsn_parameters()
        if (name!=c['database'] or role!=c['role'] or session_role!=c['role'] or oid!=c['databaseOid'] or
            p.get('host')!=c['host'] or int(p.get('port',5432))!=c['port'] or p.get('dbname')!=c['database'] or p.get('user')!=c['role']):
            raise PacketError('target_server')
        cur.execute('SELECT current_schema_sequence FROM musicbrainz.replication_control')
        if cur.fetchall()!=[(c['schemaSequence'],)]:raise PacketError('target_schema')
        if not inspection and not c['replicationEnabled']:raise PacketError('target_replication_disabled')
