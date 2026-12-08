"""Explicit reviewed mirror scope; neither inference nor broad trigger disabling."""
import hashlib
import json
import re
from psycopg2 import sql
from psycopg2.extras import Json
from packet_validation import PacketError

REVISION='mb-mirror-scope-v2'
EXCLUDED_TABLES=frozenset('musicbrainz.'+n for n in (
    'artist_release','artist_release_nonva','artist_release_va','artist_release_pending_update',
    'artist_release_group','artist_release_group_nonva','artist_release_group_va',
    'artist_release_group_pending_update','release_first_release_date',
    'recording_first_release_date','area_containment',
    # Optional CD-stub dump was not imported; these are not core releases/tracks.
    'release_raw','track_raw','cdtoc_raw'))
CODES=frozenset({'mirror_scope_missing','mirror_scope_invalid','mirror_scope_changed',
    'mirror_scope_trigger_changed','mirror_scope_function_changed','mirror_scope_not_empty'})

def checked_manifest(value):
    if not isinstance(value,dict) or set(value)!={'revision','schema','scope','excluded','triggers','functions'}:
        raise PacketError('mirror_scope_invalid')
    if value['revision']!=REVISION or value['schema']!=31 or sorted(value['excluded'])!=sorted(EXCLUDED_TABLES):
        raise PacketError('mirror_scope_invalid')
    scope=value['scope']
    if (not isinstance(scope,list) or scope!=sorted(set(scope)) or 'musicbrainz.replication_control' not in scope or
        any(not isinstance(t,str) or not re.fullmatch(r'musicbrainz\.[a-z_][a-z0-9_]*',t) or t in EXCLUDED_TABLES for t in scope)):
        raise PacketError('mirror_scope_invalid')
    triggers=value['triggers'];functions=value['functions']
    if not isinstance(triggers,list) or not isinstance(functions,dict) or len(triggers)>1000 or len(functions)>1000:
        raise PacketError('mirror_scope_invalid')
    pairs=[]
    for t in triggers:
        if (not isinstance(t,dict) or set(t)!={'table','name','hash'} or
            not re.fullmatch(r'musicbrainz\.[a-z_][a-z0-9_]*',t['table']) or
            not re.fullmatch(r'[a-z_][a-z0-9_]*',t['name']) or not re.fullmatch(r'[a-f0-9]{32}',t['hash'])):
            raise PacketError('mirror_scope_invalid')
        pairs.append((t['table'],t['name']))
    if len(set(pairs))!=len(pairs):raise PacketError('mirror_scope_invalid')
    for name,digest in functions.items():
        if not isinstance(name,str) or not re.fullmatch(r'musicbrainz\.[a-z_][a-z0-9_]*\([a-z ,\[\]]*\)',name) or not isinstance(digest,str) or not re.fullmatch(r'[a-f0-9]{32}',digest):
            raise PacketError('mirror_scope_invalid')
    return value

def fingerprint(manifest):
    return hashlib.sha256(json.dumps(manifest,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def inspect_structure(db,manifest,expected_state):
    with db.cursor() as c:
        # pg_get_* qualifies names according to search_path. Fingerprints must
        # not change between the import owner and the dedicated writer.
        c.execute("SELECT set_config('search_path','pg_catalog',true)")
        c.execute('''SELECT n.nspname||'.'||cl.relname,t.tgname,t.tgenabled,md5(pg_get_triggerdef(t.oid,true))
            FROM pg_trigger t JOIN pg_class cl ON cl.oid=t.tgrelid
            JOIN pg_namespace n ON n.oid=cl.relnamespace
            WHERE n.nspname='musicbrainz' AND NOT t.tgisinternal''')
        actual={(table,name):(state,digest) for table,name,state,digest in c.fetchall()}
        expected={(t['table'],t['name']):(expected_state,t['hash']) for t in manifest['triggers']}
        if actual!=expected:raise PacketError('mirror_scope_trigger_changed')
        for name,digest in manifest['functions'].items():
            c.execute('SELECT md5(pg_get_functiondef(to_regprocedure(%s)))',(name,))
            if c.fetchone()!=(digest,):raise PacketError('mirror_scope_function_changed')
        c.execute('SELECT name,to_regclass(name) IS NOT NULL FROM unnest(%s::text[]) name',(manifest['scope'],))
        if any(not exists for _,exists in c.fetchall()):raise PacketError('mirror_scope_changed')

def verify_scope_policy(db,scope):
    with db.cursor() as c:
        c.execute("SELECT to_regclass('musicbrainz_updater.mirror_scope_policy')")
        if c.fetchone()==(None,):raise PacketError('mirror_scope_missing')
        c.execute('SELECT manifest,manifest_hash FROM musicbrainz_updater.mirror_scope_policy WHERE singleton')
        row=c.fetchone()
    if row is None:raise PacketError('mirror_scope_missing')
    manifest=checked_manifest(row[0])
    if sorted(scope)!=manifest['scope'] or fingerprint(manifest)!=row[1]:raise PacketError('mirror_scope_changed')
    inspect_structure(db,manifest,'D')

def install_scope_policy(db,manifest):
    """Caller supplies a reviewed private manifest, not a newly inferred baseline.
    All alterations and audit commit together; caller owns commit/rollback."""
    manifest=checked_manifest(manifest)
    with db.cursor() as c:
        c.execute('SELECT current_database(),current_setting(\'server_version_num\')::int')
        name,version=c.fetchone()
        if not re.fullmatch(r'musicbrainz_updater_test_[a-z0-9_]+',name) or not 160000<=version<170000:
            raise PacketError('lab_target_required')
        for key in ('musicbrainz-updater-coordinator-v1','hirmos-mb-sql-reader'):
            c.execute('SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0))',(key,))
            if c.fetchone()!=(True,):raise PacketError('writer_busy')
        c.execute('SELECT manifest_hash FROM musicbrainz_updater.mirror_scope_policy WHERE singleton FOR UPDATE')
        existing=c.fetchone()
        if existing:
            if existing!=(fingerprint(manifest),):raise PacketError('mirror_scope_changed')
            verify_scope_policy(db,manifest['scope'])
            return 'already_installed'
        inspect_structure(db,manifest,'O')
        for table in sorted(EXCLUDED_TABLES):
            c.execute(sql.SQL('SELECT EXISTS(SELECT 1 FROM {} LIMIT 1)').format(sql.Identifier(*table.split('.'))))
            if c.fetchone()!=(False,):raise PacketError('mirror_scope_not_empty')
        for t in sorted(manifest['triggers'],key=lambda t:(t['table'],t['name'])):
            c.execute(sql.SQL('ALTER TABLE {} DISABLE TRIGGER {}').format(sql.Identifier(*t['table'].split('.')),sql.Identifier(t['name'])))
        inspect_structure(db,manifest,'D')
        c.execute('INSERT INTO musicbrainz_updater.mirror_scope_policy(singleton,manifest,manifest_hash) VALUES(true,%s,%s)',
                  (Json(manifest),fingerprint(manifest)))
    return 'installed'
