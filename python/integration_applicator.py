"""Real pinned mbslave + PG16, synthetic packets. No active replica access."""
import bz2
import hashlib
import io
import json
import multiprocessing
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from urllib.parse import urlsplit,urlunsplit
from uuid import uuid4

import psycopg2
from psycopg2 import sql
from applicator import Applicator, prepare_batch, lab_dsn, PacketError, WRITER_LOCK, checked_scope

ROOT = Path(__file__).resolve().parents[2]
APP = Path(__file__).resolve().parents[1]
UPSTREAM = ROOT/'.runtime/mbslave/mbslave/replication.py'
SCOPE = ['musicbrainz.artist','musicbrainz.replication_control']


def encode(value):
    if value is None:
        return '\\N'
    text = json.dumps(value) if isinstance(value,dict) else str(value)
    return text.replace('\\','\\\\').replace('\t','\\t').replace('\n','\\n').replace('\r','\\r')


def make_packet(sequence, operations, schema=31, header_sequence=None):
    operations = operations+[('musicbrainz.replication_control','u',{'id':1},
                              {'current_replication_sequence':sequence})]
    rows, keys = [], {}
    for i,(table,op,old,new) in enumerate(operations,1):
        rows.append('\t'.join(encode(x) for x in [i,table,op,1,old,new,None,0])+'\n')
        keys[table] = '{id}'
    data = { 'SCHEMA_SEQUENCE':str(schema).encode(), 'REPLICATION_SEQUENCE':str(sequence if header_sequence is None else header_sequence).encode(), 'DBMIRROR_VERSION':b'2', 'TIMESTAMP':b'2026-12-07 12:00:00',
             'mbdump/pending_data':''.join(rows).encode(),
             'mbdump/pending_keys':''.join(encode(k)+'\t'+v+'\n' for k,v in keys.items()).encode() }
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw,mode='w',format=tarfile.USTAR_FORMAT) as tar:
        for name,value in data.items():
            item=tarfile.TarInfo(name);item.size=len(value);tar.addfile(item,io.BytesIO(value))
    return bz2.compress(raw.getvalue())


class ApplyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path=os.environ.get('MB_UPDATER_TEST_ADMIN_FILE')
        if not path:
            raise RuntimeError('MB_UPDATER_TEST_ADMIN_FILE required')
        cls.admin_dsn=Path(path).read_text().strip();u=urlsplit(cls.admin_dsn)
        assert u.hostname=='127.0.0.1' and u.port==55448 and u.path=='/postgres' and not u.query
        cls.admin=psycopg2.connect(cls.admin_dsn);cls.admin.autocommit=True

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()

    def setUp(self):
        self.name='musicbrainz_updater_test_'+uuid4().hex
        with self.admin.cursor() as c:c.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
        u=urlsplit(self.admin_dsn);self.dsn=urlunsplit((u.scheme,u.netloc,'/'+self.name,'',''))
        self.test_role=None
        self.db=psycopg2.connect(self.dsn)
        self.tmp=tempfile.TemporaryDirectory(prefix='apply-test-',dir=ROOT/'.runtime')
        self.cache=Path(self.tmp.name)
        with self.db.cursor() as c:
            c.execute((APP/'database/0001-coordinator.sql').read_text())
            c.execute((APP/'database/0002-packets.sql').read_text())
            c.execute('''CREATE SCHEMA musicbrainz; CREATE SCHEMA hirmos_mb_search; CREATE SCHEMA dbmirror2;
              CREATE TABLE musicbrainz.artist(id int PRIMARY KEY,name text NOT NULL);
              CREATE TABLE musicbrainz.replication_control(id int PRIMARY KEY,current_schema_sequence int,current_replication_sequence bigint);
              INSERT INTO musicbrainz.replication_control VALUES(1,31,100);
              CREATE TABLE hirmos_mb_search.profile(singleton bool PRIMARY KEY,ready bool);
              INSERT INTO hirmos_mb_search.profile VALUES(true,true);
              CREATE TABLE dbmirror2.pending_keys(tablename text PRIMARY KEY,keys text[] NOT NULL);
              CREATE TABLE dbmirror2.pending_data(seqid bigint PRIMARY KEY,tablename text NOT NULL,op "char" NOT NULL,
                xid bigint NOT NULL,olddata json,newdata json,oldctid tid,trgdepth int);
              UPDATE musicbrainz_updater.control SET paused=false;''')
        self.db.commit()

    def tearDown(self):
        self.db.close();self.tmp.cleanup()
        with self.admin.cursor() as c:
            c.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(self.name)))
            if self.test_role:c.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(self.test_role)))

    def add(self,seq,operations):
        content=make_packet(seq,operations);digest=hashlib.sha256(content).hexdigest()
        name=f'31-{seq}-{digest}.tar.bz2';(self.cache/name).write_bytes(content)
        with self.db.cursor() as c:
            c.execute('''INSERT INTO musicbrainz_updater.packages
              (schema_sequence,sequence,state,file_name,sha256,bytes,downloaded_at)
              VALUES(31,%s,'downloaded',%s,%s,%s,clock_timestamp())''',(seq,name,digest,len(content)))
        self.db.commit()
        return name

    def batch(self,target=101):
        batch=uuid4();prepare_batch(self.db,batch,31,100,target,SCOPE);return batch

    def apply(self,batch,**kwargs):
        return Applicator(self.dsn,UPSTREAM,self.cache,**kwargs).apply(batch)

    def one(self,query):
        self.db.rollback()
        with self.db.cursor() as c:c.execute(query);return c.fetchone()[0]

    def scope_fixture(self):
        from mirror_scope import EXCLUDED_TABLES,REVISION
        with self.db.cursor() as c:
            c.execute((APP/'database/0008-mirror-scope.sql').read_text())
            for table in EXCLUDED_TABLES:
                c.execute(sql.SQL('CREATE TABLE {}(id int)').format(sql.Identifier(*table.split('.'))))
            c.execute('''CREATE TABLE musicbrainz.test_child(id int REFERENCES musicbrainz.artist(id));
                CREATE FUNCTION musicbrainz.test_projection() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO musicbrainz.artist_release VALUES(NEW.id); RETURN NULL; END $$;
                CREATE TRIGGER test_projection AFTER INSERT ON musicbrainz.artist
                FOR EACH ROW EXECUTE FUNCTION musicbrainz.test_projection();''')
            c.execute("SELECT md5(pg_get_triggerdef(oid,true)) FROM pg_trigger WHERE tgname='test_projection'")
            trigger_hash=c.fetchone()[0]
            c.execute("SELECT md5(pg_get_functiondef('musicbrainz.test_projection()'::regprocedure))")
            function_hash=c.fetchone()[0]
        self.db.commit()
        return dict(revision=REVISION,schema=31,scope=sorted(SCOPE),excluded=sorted(EXCLUDED_TABLES),
            triggers=[dict(table='musicbrainz.artist',name='test_projection',hash=trigger_hash)],
            functions={'musicbrainz.test_projection()':function_hash})

    def test_scope_install_is_atomic_idempotent_and_preserves_internal_constraints(self):
        from mirror_scope import install_scope_policy,verify_scope_policy
        manifest=self.scope_fixture()
        internal=self.one('SELECT count(*) FROM pg_trigger WHERE tgisinternal')
        with self.db.cursor() as c:c.execute('SET LOCAL search_path=musicbrainz,public')
        self.assertEqual(install_scope_policy(self.db,manifest),'installed');self.db.commit()
        self.assertEqual(install_scope_policy(self.db,manifest),'already_installed');self.db.commit()
        verify_scope_policy(self.db,SCOPE)
        with self.db.cursor() as c:c.execute("INSERT INTO musicbrainz.artist VALUES(1,'Sample')")
        self.db.commit()
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist_release'),0)
        self.assertEqual(self.one('SELECT count(*) FROM pg_trigger WHERE tgisinternal'),internal)
        with self.assertRaises(psycopg2.Error):
            with self.db.cursor() as c:c.execute('INSERT INTO musicbrainz.test_child VALUES(99)')
        self.db.rollback()

    def test_scope_rollback_keeps_original_trigger(self):
        from mirror_scope import install_scope_policy
        manifest=self.scope_fixture();install_scope_policy(self.db,manifest);self.db.rollback()
        self.assertEqual(self.one("SELECT tgenabled FROM pg_trigger WHERE tgname='test_projection'"),'O')
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.mirror_scope_policy'),0)

    def test_scope_installer_cli_requires_private_reviewed_manifest(self):
        import subprocess,sys
        manifest=self.scope_fixture()
        connection=self.cache/'connection.secret';connection.write_text(self.dsn);connection.chmod(0o600)
        policy=self.cache/'scope.json';policy.write_text(json.dumps(manifest));policy.chmod(0o600)
        command=[sys.executable,'-B',str(APP/'python/install_mirror_scope_cli.py'),
            '--database-file',str(connection),'--manifest-file',str(policy),'--apply']
        result=subprocess.run(command,capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,0,result.stdout)
        self.assertEqual(json.loads(result.stdout),{'result':'installed'})
        policy.chmod(0o644)
        result=subprocess.run(command,capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,1)
        self.assertEqual(json.loads(result.stdout),{'error':'invalid_private_file'})
        self.assertNotIn(self.dsn,result.stdout+result.stderr)

    def test_unreviewed_trigger_blocks_scope_install(self):
        from mirror_scope import install_scope_policy
        manifest=self.scope_fixture()
        with self.db.cursor() as c:c.execute('CREATE TRIGGER extra AFTER UPDATE ON musicbrainz.artist FOR EACH ROW EXECUTE FUNCTION musicbrainz.test_projection()')
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'mirror_scope_trigger_changed'):install_scope_policy(self.db,manifest)
        self.db.rollback()
        self.assertEqual(self.one("SELECT tgenabled FROM pg_trigger WHERE tgname='test_projection'"),'O')

    def test_changed_function_blocks_scope_install(self):
        from mirror_scope import install_scope_policy
        manifest=self.scope_fixture()
        with self.db.cursor() as c:c.execute('CREATE OR REPLACE FUNCTION musicbrainz.test_projection() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NULL; END$$')
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'mirror_scope_function_changed'):install_scope_policy(self.db,manifest)
        self.db.rollback()

    def test_populated_projection_is_not_silently_discarded(self):
        from mirror_scope import install_scope_policy
        manifest=self.scope_fixture()
        with self.db.cursor() as c:c.execute('INSERT INTO musicbrainz.recording_first_release_date VALUES(1)')
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'mirror_scope_not_empty'):install_scope_policy(self.db,manifest)
        self.db.rollback()
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.recording_first_release_date'),1)

    def test_runtime_scope_drift_blocks_before_maintenance(self):
        from mirror_scope import install_scope_policy
        manifest=self.scope_fixture();install_scope_policy(self.db,manifest);self.db.commit()
        with self.db.cursor() as c:c.execute('ALTER TABLE musicbrainz.artist ENABLE TRIGGER test_projection')
        self.db.commit();self.add(101,[]);b=self.batch()
        with self.assertRaisesRegex(PacketError,'mirror_scope_trigger_changed'):self.apply(b,require_mirror_scope=True)
        self.assertEqual(self.one('SELECT ready FROM hirmos_mb_search.profile'),True)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)

    def test_scope_success_and_missing_policy_guard(self):
        from mirror_scope import install_scope_policy
        self.add(101,[]);b=self.batch()
        with self.assertRaisesRegex(PacketError,'mirror_scope_missing'):self.apply(b,require_mirror_scope=True)
        manifest=self.scope_fixture();install_scope_policy(self.db,manifest);self.db.commit()
        self.assertEqual(self.apply(b,require_mirror_scope=True)['state'],'applied')

    def test_additional_derived_tables_are_never_applied(self):
        self.add(101,[('musicbrainz.recording_first_release_date','i',None,{'id':1}),
                      ('musicbrainz.area_containment','i',None,{'id':2})])
        b=self.batch();self.assertEqual(self.apply(b)['state'],'applied')
        for table in ['musicbrainz.area_containment','musicbrainz.recording_first_release_date']:
            with self.assertRaises(PacketError):checked_scope(SCOPE+[table])

    def signature_schema(self):
        with self.db.cursor() as c:c.execute((APP/'database/0007-packet-signatures.sql').read_text())
        self.db.commit()

    def test_unsigned_packet_cannot_apply_in_signed_mode(self):
        self.signature_schema();self.add(101,[]);b=self.batch()
        with self.assertRaisesRegex(PacketError,'signature_missing'):self.apply(b,require_signatures=True)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),0)

    def test_bad_signature_cannot_apply_even_with_valid_packet_hash(self):
        from packet_signature import FINGERPRINT
        self.signature_schema();self.add(101,[]);b=self.batch()
        with self.db.cursor() as c:c.execute('UPDATE musicbrainz_updater.packages SET signature=%s,signature_sha256=%s,signer=%s',
            (b'bad signature',hashlib.sha256(b'bad signature').hexdigest(),FINGERPRINT))
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'signature_invalid'):self.apply(b,require_signatures=True)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),0)

    def test_signature_proof_receipt_atomic_with_checkpoint(self):
        # SQL atomicity fixture; real crypto has its own signed-byte tests.
        from packet_signature import FINGERPRINT
        from unittest.mock import patch
        self.signature_schema();self.add(101,[]);b=self.batch()
        digest=hashlib.sha256(b'fixture').hexdigest()
        with self.db.cursor() as c:c.execute('UPDATE musicbrainz_updater.packages SET signature=%s,signature_sha256=%s,signer=%s',(b'fixture',digest,FINGERPRINT))
        self.db.commit()
        proof={'signatureSha256':digest,'signer':FINGERPRINT}
        with patch('applicator.verify_signature',return_value=proof) as verify:
            self.assertEqual(self.apply(b,require_signatures=True)['state'],'applied')
            self.assertEqual(verify.call_count,1)
        self.assertEqual(self.one('SELECT signature_sha256 FROM musicbrainz_updater.packet_receipts'),digest)
        self.assertEqual(self.one('SELECT signer FROM musicbrainz_updater.packet_receipts'),FINGERPRINT)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),101)

    def test_signature_manifest_mismatch_rolls_back_before_apply(self):
        from packet_signature import FINGERPRINT
        from unittest.mock import patch
        self.signature_schema();self.add(101,[]);b=self.batch()
        with self.db.cursor() as c:c.execute('UPDATE musicbrainz_updater.packages SET signature=%s,signature_sha256=%s,signer=%s',(b'fixture','0'*64,FINGERPRINT))
        self.db.commit()
        with patch('applicator.verify_signature',return_value={'signatureSha256':'1'*64,'signer':FINGERPRINT}),self.assertRaisesRegex(PacketError,'signature_invalid'):
            self.apply(b,require_signatures=True)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),0)

    def test_storage_preflight_prevents_maintenance(self):
        from storage_fixture import test_policy
        policy=test_policy(self.cache);policy['filesystems'][1]['minFreeBytes']=2**53-1
        self.add(101,[]);b=self.batch()
        with self.assertRaisesRegex(PacketError,'guard_free_space'):self.apply(b,storage=policy)
        self.assertEqual(self.one('SELECT ready FROM hirmos_mb_search.profile'),True)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)

    def test_own_monitor_cancels_sql_without_node_and_rolls_back(self):
        import threading,time
        from storage_fixture import test_policy
        policy=test_policy(self.cache)
        self.add(101,[('musicbrainz.artist','i',None,{'id':1,'name':'Example'})]);b=self.batch()
        with self.db.cursor() as c:
            c.execute("CREATE FUNCTION musicbrainz.slow() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN PERFORM pg_sleep(5); RETURN NEW; END$$; CREATE TRIGGER slow BEFORE INSERT ON musicbrainz.artist FOR EACH ROW EXECUTE FUNCTION musicbrainz.slow();")
        self.db.commit()
        def grow():
            time.sleep(.5)
            (self.cache/'test-wal'/'segment').write_bytes(b'x'*policy['walMaxBytes'])
        grower=threading.Thread(target=grow);grower.start();started=time.monotonic()
        try:
            with self.assertRaisesRegex(PacketError,'guard_wal_size'):self.apply(b,storage=policy)
        finally:grower.join()
        self.assertLess(time.monotonic()-started,4)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),0)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),0)
        self.assertEqual(self.one('SELECT ready FROM hirmos_mb_search.profile'),False)

    def test_storage_failure_between_packets_preserves_first_atomic_receipt(self):
        from storage_fixture import test_policy
        policy=test_policy(self.cache)
        for seq in (101,102):self.add(seq,[('musicbrainz.artist','i',None,{'id':seq,'name':'Example'})])
        b=self.batch(target=102)
        def grow(seq):
            if seq==101:(self.cache/'test-wal'/'segment').write_bytes(b'x'*policy['walMaxBytes'])
        with self.assertRaisesRegex(PacketError,'guard_wal_size'):self.apply(b,storage=policy,after_commit=grow)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),101)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),1)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),1)
        (self.cache/'test-wal'/'segment').unlink()
        self.assertEqual(self.apply(b,storage=policy)['sequence'],102)

    def test_atomic_commit_and_replay(self):
        self.add(101,[('musicbrainz.artist','i',None,{'id':1,'name':'Example'})]);b=self.batch()
        self.assertEqual(self.apply(b)['sequence'],101)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),1)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),1)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),101)
        self.assertFalse(self.one('SELECT ready FROM hirmos_mb_search.profile'))
        self.assertEqual(self.apply(b)['state'],'already_applied')

    def test_failure_in_receipt_rolls_back_data_and_checkpoint(self):
        self.add(101,[('musicbrainz.artist','i',None,{'id':1,'name':'Example'})]);b=self.batch()
        with self.db.cursor() as c:c.execute("ALTER TABLE musicbrainz_updater.packet_receipts ADD CONSTRAINT injected_failure CHECK(sequence<101)")
        self.db.commit()
        with self.assertRaises(psycopg2.Error):self.apply(b)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),0)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)
        self.assertEqual(self.one('SELECT last_sequence FROM musicbrainz_updater.apply_batches'),100)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),0)

    def test_gap_before_application_is_rejected(self):
        self.add(101,[]);b=self.batch()
        with self.db.cursor() as c:c.execute('UPDATE musicbrainz.replication_control SET current_replication_sequence=99')
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'checkpoint_not_applied'):self.apply(b)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),0)

    def test_zero_row_update_is_divergence(self):
        self.add(101,[('musicbrainz.artist','u',{'id':999},{'name':'Missing'})]);b=self.batch()
        with self.assertRaisesRegex(PacketError,'unexpected_rowcount'):self.apply(b)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)

    def test_unknown_table_or_column_blocks_without_partial_data(self):
        for operation in [('musicbrainz.not_in_scope','i',None,{'id':1}),
                          ('musicbrainz.artist','i',None,{'id':1,'name':'OK','unknown_column':1})]:
            with self.db.cursor() as c:
                c.execute('TRUNCATE musicbrainz_updater.apply_batches CASCADE;TRUNCATE musicbrainz_updater.packages CASCADE')
            self.db.commit();self.add(101,[operation]);b=self.batch()
            with self.assertRaises(PacketError):self.apply(b)
            self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)

    def test_explicitly_excluded_schema_and_projection_are_not_applied(self):
        self.add(101,[('cover_art_archive.cover_art','i',None,{'id':1}),
                      ('musicbrainz.artist_release','i',None,{'id':1}),
                      ('musicbrainz.artist','i',None,{'id':1,'name':'Included'})]);b=self.batch()
        self.apply(b)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),1)

    def test_cdstubs_not_imported_are_explicitly_excluded(self):
        # Missing optional data must not disable rowcount checks for core data.
        operations=[('musicbrainz.release_raw','u',{'id':999},{'name':'Omitted'}),
                    ('musicbrainz.track_raw','d',{'id':999},None),
                    ('musicbrainz.cdtoc_raw','i',None,{'id':999}),
                    ('musicbrainz.artist','i',None,{'id':1,'name':'Included'})]
        self.add(101,operations);b=self.batch()
        self.assertEqual(self.apply(b)['sequence'],101)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),1)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),1)
        for table in ['release_raw','track_raw','cdtoc_raw']:
            with self.assertRaisesRegex(PacketError,'invalid_scope'):
                checked_scope(SCOPE+['musicbrainz.'+table])

    def test_tampered_cache_is_not_applied(self):
        name=self.add(101,[]);b=self.batch();p=self.cache/name
        data=p.read_bytes();p.write_bytes(b'x'+data[1:])
        with self.assertRaises(PacketError):self.apply(b)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)

    def test_partial_batch_resumes_from_last_atomic_receipt(self):
        for seq in (101,102):self.add(seq,[('musicbrainz.artist','i',None,{'id':seq,'name':str(seq)})])
        b=self.batch(102)
        with self.db.cursor() as c:c.execute('ALTER TABLE musicbrainz.artist ADD CONSTRAINT injected_failure CHECK(id<102)')
        self.db.commit()
        with self.assertRaises(psycopg2.Error):self.apply(b)
        self.assertEqual(self.one('SELECT last_sequence FROM musicbrainz_updater.apply_batches'),101)
        with self.db.cursor() as c:c.execute('ALTER TABLE musicbrainz.artist DROP CONSTRAINT injected_failure')
        self.db.commit();self.apply(b)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),2)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),2)

    def test_actual_process_death_after_commit_is_reconciled(self):
        self.add(101,[('musicbrainz.artist','i',None,{'id':1,'name':'Example'})]);b=self.batch()
        ctx=multiprocessing.get_context('fork')
        child=ctx.Process(target=lambda:self.apply(b,after_commit=lambda _:os._exit(72)))
        child.start();child.join(10)
        if child.is_alive():child.kill();child.join();self.fail('child timeout')
        self.assertEqual(child.exitcode,72)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz_updater.packet_receipts'),1)
        self.assertEqual(self.apply(b)['state'],'applied')
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),1)

    def test_writer_lock_remains_held_between_packet_commits(self):
        self.add(101,[]);b=self.batch()
        ctx=multiprocessing.get_context('fork');ready=ctx.Event();release=ctx.Event()
        def hook(_):ready.set();release.wait(10)
        child=ctx.Process(target=lambda:self.apply(b,after_commit=hook));child.start()
        try:
            self.assertTrue(ready.wait(10))
            with self.assertRaisesRegex(PacketError,'writer_busy'):self.apply(b)
            with self.db.cursor() as c:
                c.execute('SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0))',(WRITER_LOCK,))
                self.assertFalse(c.fetchone()[0])
            self.db.rollback()
        finally:
            release.set();child.join(10)
            if child.is_alive():child.kill();child.join()
        self.assertEqual(child.exitcode,0)

    def restricted_writer_fixture(self):
        from mirror_scope import install_scope_policy
        from writer_permissions import grant_writer
        role='mb_updater_test_'+uuid4().hex;self.test_role=role;password=uuid4().hex
        with self.admin.cursor() as c:
            c.execute(sql.SQL('CREATE ROLE {} LOGIN PASSWORD %s NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION CONNECTION LIMIT 3').format(sql.Identifier(role)),(password,))
        with self.db.cursor() as c:
            for file in ['0003-cycles.sql','0004-publication.sql','0005-scheduled-checks.sql','0006-storage-recovery.sql','0007-packet-signatures.sql']:
                c.execute((APP/'database'/file).read_text())
            c.execute('ALTER TABLE hirmos_mb_search.profile ADD COLUMN replication_sequence bigint, ADD COLUMN generation uuid')
            from applicator import EXCLUDED_SCHEMAS
            for schema in EXCLUDED_SCHEMAS:c.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            c.execute('CREATE TABLE cover_art_archive.cover_art(id int PRIMARY KEY)')
            c.execute('ALTER TABLE dbmirror2.pending_data ALTER COLUMN tablename TYPE regclass USING tablename::regclass')
            c.execute('ALTER TABLE dbmirror2.pending_keys ALTER COLUMN tablename TYPE regclass USING tablename::regclass')
        self.db.commit()
        manifest=self.scope_fixture()
        install_scope_policy(self.db,manifest)
        with self.db.cursor() as c:c.execute('UPDATE musicbrainz_updater.control SET paused=true')
        grant_writer(self.db,role,SCOPE);self.db.commit()
        u=urlsplit(self.dsn)
        return role,urlunsplit((u.scheme,f'{role}:{password}@{u.hostname}:{u.port}',u.path,'',''))

    def test_nonprivileged_writer_has_required_permissions(self):
        role,dsn=self.restricted_writer_fixture()
        with self.db.cursor() as c:c.execute('UPDATE musicbrainz_updater.control SET paused=false')
        self.db.commit()
        self.add(101,[('cover_art_archive.cover_art','i',None,{'id':1}),
                      ('musicbrainz.artist','i',None,{'id':1,'name':'Restricted'})]);b=self.batch()
        self.assertEqual(Applicator(dsn,UPSTREAM,self.cache,require_mirror_scope=True).apply(b)['state'],'applied')
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),1)

    def test_writer_cannot_rewrite_policy_receipts_profile_contract_or_ddl(self):
        role,dsn=self.restricted_writer_fixture()
        db=psycopg2.connect(dsn)
        try:
            for query in [
                'UPDATE musicbrainz_updater.mirror_scope_policy SET manifest_hash=manifest_hash',
                'DELETE FROM musicbrainz_updater.packet_receipts',
                'UPDATE musicbrainz_updater.packet_receipts SET sha256=sha256',
                'TRUNCATE musicbrainz.artist',
                'ALTER TABLE musicbrainz.artist ADD COLUMN forbidden int',
                'UPDATE hirmos_mb_search.profile SET singleton=singleton',
                'INSERT INTO musicbrainz.release_raw VALUES(1)',
                'CREATE TABLE public.forbidden(id int)',
                'SELECT * FROM cover_art_archive.cover_art',
                'INSERT INTO cover_art_archive.cover_art VALUES(1)',
            ]:
                with self.subTest(query=query):
                    with self.assertRaises(psycopg2.errors.InsufficientPrivilege):
                        with db.cursor() as c:c.execute(query)
                    db.rollback()
        finally:db.close()

    def test_writer_grants_are_idempotent_and_require_paused_restricted_role(self):
        from writer_permissions import grant_writer
        role,_=self.restricted_writer_fixture()
        self.assertEqual(grant_writer(self.db,role,SCOPE)['connectionLimit'],3);self.db.rollback()
        with self.db.cursor() as c:c.execute('UPDATE musicbrainz_updater.control SET paused=false')
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'writer_pause_required'):grant_writer(self.db,role,SCOPE)
        self.db.rollback()
        with self.admin.cursor() as c:c.execute(sql.SQL('ALTER ROLE {} CREATEDB').format(sql.Identifier(role)))
        with self.assertRaisesRegex(PacketError,'writer_role_privileged'):grant_writer(self.db,role,SCOPE)
        self.db.rollback()

    def test_writer_grants_cli_installs_only_with_private_owner_file(self):
        import subprocess,sys
        role,_=self.restricted_writer_fixture()
        private=self.cache/'owner.secret';private.write_text(self.dsn);private.chmod(0o600)
        command=[sys.executable,'-B',str(APP/'python/grant_writer_cli.py'),
                 '--database-file',str(private),'--role',role,'--apply']
        result=subprocess.run(command,capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,0,result.stdout)
        self.assertEqual(json.loads(result.stdout)['result'],'granted')
        private.chmod(0o644)
        result=subprocess.run(command,capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,1)
        self.assertNotIn(self.dsn,result.stdout+result.stderr)

    def test_writer_grants_reject_preexisting_extra_rights(self):
        from writer_permissions import grant_writer
        role,_=self.restricted_writer_fixture()
        with self.db.cursor() as c:
            c.execute(sql.SQL('GRANT UPDATE ON musicbrainz_updater.mirror_scope_policy TO {}').format(sql.Identifier(role)))
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'writer_permissions_unexpected'):grant_writer(self.db,role,SCOPE)
        self.db.rollback()
        with self.db.cursor() as c:
            c.execute(sql.SQL('REVOKE UPDATE ON musicbrainz_updater.mirror_scope_policy FROM {}').format(sql.Identifier(role)))
            c.execute(sql.SQL('GRANT SELECT (id) ON cover_art_archive.cover_art TO {}').format(sql.Identifier(role)))
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'writer_permissions_unexpected'):grant_writer(self.db,role,SCOPE)
        self.db.rollback()

    def test_wrong_final_sequence_rolls_back(self):
        # A packet requested as 101 must not silently apply the checkpoint for 102.
        content=make_packet(102,[('musicbrainz.artist','i',None,{'id':1,'name':'Wrong'})],header_sequence=101)
        digest=hashlib.sha256(content).hexdigest();name=f'31-101-{digest}.tar.bz2'
        (self.cache/name).write_bytes(content)
        with self.db.cursor() as c:c.execute("INSERT INTO musicbrainz_updater.packages(schema_sequence,sequence,state,file_name,sha256,bytes,downloaded_at) VALUES(31,101,'downloaded',%s,%s,%s,clock_timestamp())",(name,digest,len(content)))
        self.db.commit();b=self.batch()
        with self.assertRaisesRegex(PacketError,'checkpoint_not_applied'):self.apply(b)
        self.assertEqual(self.one('SELECT count(*) FROM musicbrainz.artist'),0)
        self.assertEqual(self.one('SELECT current_replication_sequence FROM musicbrainz.replication_control'),100)

    def test_receipt_conflict_prevents_reapplication(self):
        self.add(101,[]);b=self.batch();self.apply(b)
        with self.db.cursor() as c:c.execute("UPDATE musicbrainz_updater.packet_receipts SET sha256=repeat('0',64)")
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'receipt_checkpoint_mismatch'):self.apply(b)

    def test_missing_staging_key_is_rejected_before_upstream_join(self):
        from applicator import staged_checks
        with self.db.cursor() as c:
            c.execute("INSERT INTO dbmirror2.pending_data VALUES(1,'musicbrainz.artist','i',1,NULL,'{\"id\":1,\"name\":\"Missing key\"}',NULL,0)")
        with self.assertRaisesRegex(PacketError,'invalid_staged_operation'):staged_checks(self.db,set(SCOPE))
        self.db.rollback()

    def test_pause_and_live_target_rejected(self):
        self.add(101,[]);b=self.batch()
        with self.db.cursor() as c:c.execute('UPDATE musicbrainz_updater.control SET paused=true')
        self.db.commit()
        with self.assertRaisesRegex(PacketError,'paused'):self.apply(b)
        with self.assertRaisesRegex(PacketError,'lab_target_required'):lab_dsn('postgres://user@remote/live')
        with self.assertRaisesRegex(PacketError,'lab_target_required'):lab_dsn('postgres://user@localhost/hirmos')


if __name__=='__main__':unittest.main()
