"""Explicit owner-run grants for an unprivileged, disposable-lab writer.

No role creation, ownership transfer, default grants, or public ACL changes.
"""
import re
from psycopg2 import sql
from mirror_scope import verify_scope_policy
from packet_validation import PacketError

CODES=frozenset({'writer_role_invalid','writer_role_privileged','writer_role_missing',
    'writer_permissions_unexpected','writer_permissions_missing','writer_pause_required','writer_busy'})
MUTABLE=('runs','packages','apply_batches','cycles','checks')
APPEND_ONLY=('packet_receipts','recovery_events')
PRIVILEGES=('SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER')
PROFILE_COLUMNS=('ready','replication_sequence','generation')

def expected_privileges(scope):
    tables={name: {'SELECT','INSERT','UPDATE','DELETE'} for name in scope}
    tables['musicbrainz.replication_control']={'SELECT','UPDATE'}
    for name in ('pending_data','pending_keys'):tables['dbmirror2.'+name]={'SELECT','INSERT','TRUNCATE'}
    for name in MUTABLE:tables['musicbrainz_updater.'+name]={'SELECT','INSERT','UPDATE'}
    for name in APPEND_ONLY:tables['musicbrainz_updater.'+name]={'SELECT','INSERT'}
    tables['musicbrainz_updater.control']={'SELECT','UPDATE'}
    tables['musicbrainz_updater.mirror_scope_policy']={'SELECT'}
    tables['hirmos_mb_search.profile']={'SELECT'}
    return tables

def check_role(db,role):
    if not isinstance(role,str) or not re.fullmatch(r'[a-z_][a-z0-9_]{0,62}',role):raise PacketError('writer_role_invalid')
    with db.cursor() as c:
        c.execute('''SELECT oid,rolcanlogin,rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls,rolconnlimit
          FROM pg_roles WHERE rolname=%s''',(role,))
        row=c.fetchone()
        if row is None:raise PacketError('writer_role_missing')
        oid,login,*flags,limit=row
        if not login or any(flags) or limit!=3:raise PacketError('writer_role_privileged')
        c.execute('''SELECT EXISTS(SELECT 1 FROM pg_auth_members WHERE member=%s)
          OR EXISTS(SELECT 1 FROM pg_database WHERE datdba=%s)
          OR EXISTS(SELECT 1 FROM pg_namespace WHERE nspowner=%s)
          OR EXISTS(SELECT 1 FROM pg_class WHERE relowner=%s)
          OR EXISTS(SELECT 1 FROM pg_proc WHERE proowner=%s)''',(oid,oid,oid,oid,oid))
        if c.fetchone()!=(False,):raise PacketError('writer_role_privileged')

def verify_writer_privileges(db,role,scope):
    check_role(db,role)
    from applicator import EXCLUDED_SCHEMAS
    schemas=['musicbrainz','dbmirror2','hirmos_mb_search','musicbrainz_updater',*sorted(EXCLUDED_SCHEMAS)]
    expected=expected_privileges(scope)
    with db.cursor() as c:
        c.execute('''SELECT n.nspname||'.'||cl.relname FROM pg_class cl
          JOIN pg_namespace n ON n.oid=cl.relnamespace
          WHERE n.nspname=ANY(%s)
            AND cl.relkind IN ('r','p','v','m','f')''',(schemas,))
        all_tables={r[0] for r in c.fetchall()}
        if not set(expected)<=all_tables:raise PacketError('writer_permissions_missing')
        for table in sorted(all_tables):
            for privilege in PRIVILEGES:
                c.execute('SELECT has_table_privilege(%s,%s,%s)',(role,table,privilege))
                actual=c.fetchone()[0];wanted=privilege in expected.get(table,set())
                if actual!=wanted:raise PacketError('writer_permissions_unexpected' if actual else 'writer_permissions_missing')
        # Table ACL checks alone miss column-only grants on excluded tables.
        c.execute("""SELECT n.nspname||'.'||cl.relname,a.attname,
          has_column_privilege(%s,cl.oid,a.attnum,'SELECT'),
          has_column_privilege(%s,cl.oid,a.attnum,'INSERT'),
          has_column_privilege(%s,cl.oid,a.attnum,'UPDATE'),
          has_column_privilege(%s,cl.oid,a.attnum,'REFERENCES')
          FROM pg_attribute a JOIN pg_class cl ON cl.oid=a.attrelid
          JOIN pg_namespace n ON n.oid=cl.relnamespace
          WHERE n.nspname=ANY(%s) AND cl.relkind IN ('r','p','v','m','f')
            AND a.attnum>0 AND NOT a.attisdropped""",(role,role,role,role,schemas))
        for table,name,*actual in c.fetchall():
            for privilege,allowed in zip(('SELECT','INSERT','UPDATE','REFERENCES'),actual):
                wanted=privilege in expected.get(table,set()) or (table=='hirmos_mb_search.profile' and privilege=='UPDATE' and name in PROFILE_COLUMNS)
                if allowed!=wanted:raise PacketError('writer_permissions_unexpected' if allowed else 'writer_permissions_missing')
        for schema in ['public',*schemas]:
            c.execute('SELECT has_schema_privilege(%s,%s,\'CREATE\')',(role,schema))
            if c.fetchone()!=(False,):raise PacketError('writer_permissions_unexpected')
    return {'role':role,'tables':len(expected),'connectionLimit':3,'persistentDdl':False}

def grant_writer(db,role,scope):
    # The same production guard as the applicator, imported lazily to avoid a cycle.
    from applicator import verify_lab_connection,checked_scope,EXCLUDED_SCHEMAS
    verify_lab_connection(db);scope=sorted(checked_scope(scope));check_role(db,role)
    with db.cursor() as c:
        for key in ('musicbrainz-updater-coordinator-v1','hirmos-mb-sql-reader'):
            c.execute('SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0))',(key,))
            if c.fetchone()!=(True,):raise PacketError('writer_busy')
        c.execute('SELECT paused FROM musicbrainz_updater.control WHERE singleton FOR UPDATE')
        if c.fetchone()!=(True,):raise PacketError('writer_pause_required')
        verify_scope_policy(db,scope)
        c.execute('SELECT current_database()');name=c.fetchone()[0]
        c.execute(sql.SQL('GRANT CONNECT ON DATABASE {} TO {}').format(sql.Identifier(name),sql.Identifier(role)))
        # Real DBMirror staging uses regclass. COPY must resolve even the
        # explicitly ignored schema names; this grants no table access.
        for schema in ['musicbrainz','dbmirror2','hirmos_mb_search','musicbrainz_updater',*sorted(EXCLUDED_SCHEMAS)]:
            c.execute(sql.SQL('GRANT USAGE ON SCHEMA {} TO {}').format(sql.Identifier(schema),sql.Identifier(role)))
        for table,privileges in expected_privileges(scope).items():
            c.execute(sql.SQL('GRANT {} ON TABLE {} TO {}').format(
                sql.SQL(',').join(sql.SQL(p) for p in sorted(privileges)),sql.Identifier(*table.split('.')),sql.Identifier(role)))
        c.execute(sql.SQL('GRANT UPDATE (ready,replication_sequence,generation) ON hirmos_mb_search.profile TO {}').format(sql.Identifier(role)))
    return verify_writer_privileges(db,role,scope)
