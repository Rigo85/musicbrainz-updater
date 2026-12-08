import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile,writeFile,mkdtemp,rm,chmod} from 'node:fs/promises';
import {join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {randomUUID} from 'node:crypto';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import pg from 'pg';
import {ReplicationCycle,type CycleSettings} from '../src/replication-cycle.js';
import {pythonValidator} from '../src/packet-validator.js';
import {assertDatabaseTarget,verifyTargetConnection} from '../src/target.js';
import {Coordinator} from '../src/coordinator.js';

test('managed target binds Node and Python to one explicit replica, with fail-closed activation',async t=>{
  const adminUrl=new URL((await readFile(process.env.MB_UPDATER_TEST_ADMIN_FILE!,'utf8')).trim());
  assert.equal(adminUrl.hostname,'127.0.0.1');assert.equal(adminUrl.port,'55448');assert.equal(adminUrl.pathname,'/postgres');
  assert.equal(process.env.MB_UPDATER_TARGET_FILE,undefined);
  const root=resolve(fileURLToPath(new URL('../../..',import.meta.url))),python=join(root,'.runtime/python/bin/python');
  const tmp=await mkdtemp(join(root,'.runtime/managed-test-')),name='mb_updater_managed_test_'+randomUUID().replaceAll('-','');
  const admin=new pg.Client({connectionString:adminUrl.href});await admin.connect();await admin.query(`CREATE DATABASE ${name}`);
  const url=new URL(adminUrl);url.pathname='/'+name;
  const db=new pg.Client({connectionString:url.href});await db.connect();
  const secret=join(tmp,'database.secret'),binding=join(tmp,'target.json');await writeFile(secret,url.href,{mode:0o600});
  const config={host:'127.0.0.1',port:55448,database:name,role:decodeURIComponent(url.username),
    databaseOid:(await db.query('SELECT oid::int FROM pg_database WHERE datname=current_database()')).rows[0].oid,
    serverMajor:16,schemaSequence:31,replicationEnabled:false};
  const bind=async(extra={})=>writeFile(binding,JSON.stringify({...config,...extra}),{mode:0o600});
  const py=async(code:string)=>promisify(execFile)(python,['-B','-c',code,secret],{cwd:join(root,'app/python'),env:process.env});
  try{
    await db.query(`CREATE SCHEMA musicbrainz;CREATE SCHEMA hirmos_mb_search;CREATE SCHEMA dbmirror2;
      CREATE TABLE musicbrainz.artist(id int PRIMARY KEY,name text NOT NULL);
      CREATE TABLE musicbrainz.replication_control(id int PRIMARY KEY,current_schema_sequence int,current_replication_sequence bigint);
      INSERT INTO musicbrainz.replication_control VALUES(1,31,100);
      CREATE TABLE hirmos_mb_search.profile(singleton bool PRIMARY KEY,ready bool);
      CREATE TABLE dbmirror2.pending_keys(tablename text PRIMARY KEY,keys text[] NOT NULL);
      CREATE TABLE dbmirror2.pending_data(seqid bigint PRIMARY KEY,tablename text NOT NULL,op "char" NOT NULL,
        xid bigint NOT NULL,olddata json,newdata json,oldctid tid,trgdepth int);`);
    for(const f of ['0001-coordinator.sql','0002-packets.sql','0003-cycles.sql','0004-publication.sql'])await db.query(await readFile(join(root,'app/database',f),'utf8'));
    await db.query(await readFile(join(root,'app/test/reader-fixture.sql'),'utf8'));
    await t.test('unbound managed database is rejected',async()=>{
      assert.throws(()=>assertDatabaseTarget(url.href),/lab_target_required/);
      await assert.rejects(verifyTargetConnection(db),/lab_target_required/);
    });
    await bind();process.env.MB_UPDATER_TARGET_FILE=binding;
    await t.test('disabled target allows inspection but neither scheduler nor Python writer',async()=>{
      assertDatabaseTarget(url.href,true);await verifyTargetConnection(db,true);
      assert.throws(()=>new Coordinator(url.href),/target_replication_disabled/);
      await assert.rejects(py("from apply_cli import read_connection;import sys;read_connection(sys.argv[1])"),/target_replication_disabled/);
      assert.equal((await db.query('SELECT count(*)::int n FROM musicbrainz_updater.cycles')).rows[0].n,0);
    });
    await t.test('wrong role, database, OID, host and schema fail closed',async()=>{
      for(const extra of [{role:'wrong_role'},{database:'wrong_database'},{databaseOid:config.databaseOid+1},{host:'::1'}]){
        await bind({...extra,replicationEnabled:true});await assert.rejects(verifyTargetConnection(db),/target_server/);
        await assert.rejects(py("from pathlib import Path;import psycopg2,sys;from target import verify_target;db=psycopg2.connect(Path(sys.argv[1]).read_text());verify_target(db)"),/target_server/);
      }
      await bind({replicationEnabled:true});await db.query('UPDATE musicbrainz.replication_control SET current_schema_sequence=32');
      await assert.rejects(verifyTargetConnection(db),/target_schema/);await db.query('UPDATE musicbrainz.replication_control SET current_schema_sequence=31');
    });
    await t.test('binding must remain private and cannot widen the connection',async()=>{
      await chmod(binding,0o644);assert.throws(()=>assertDatabaseTarget(url.href),/target_private_file/);await chmod(binding,0o600);
      for(const dsn of [url.href+'?options=x',url.href.replace('127.0.0.1','localhost'),url.href.replace(':55448',':5432')])assert.throws(()=>assertDatabaseTarget(dsn),/target_connection/);
    });
    await t.test('enabled exact binding applies a real Python packet and publishes exactly once',async()=>{
      await bind({replicationEnabled:true});await db.query('UPDATE musicbrainz_updater.control SET paused=false');
      const {stdout}=await promisify(execFile)(python,['-B','-c',"import sys;from integration_applicator import make_packet;sys.stdout.buffer.write(make_packet(101,[('musicbrainz.artist','i',None,{'id':101,'name':'Example'})]))"],{cwd:join(root,'app/python'),encoding:'buffer'});
      const settings:CycleSettings={databaseFile:secret,python,applyScript:join(root,'app/python/apply_cli.py'),upstream:join(root,'.runtime/mbslave/mbslave/replication.py'),download:{directory:tmp,token:'FAKE_TOKEN',validate:pythonValidator(python,join(root,'app/python/validate_packet_cli.py')),reserveBytes:0,maxBytes:64000}};
      const cycle=new ReplicationCycle(settings,async()=>new Response(new Uint8Array(stdout)));
      const request={key:'managed-first',schema:31,target:101,scope:['musicbrainz.artist','musicbrainz.replication_control']};
      assert.equal(await cycle.run(request),'published');assert.equal(await cycle.run(request),'published');
      assert.equal((await db.query('SELECT count(*)::int n FROM musicbrainz.artist')).rows[0].n,1);
      assert.equal((await db.query('SELECT replication_sequence::text s,ready FROM hirmos_mb_search.profile')).rows[0].s,'101');
    });
    await t.test('disabling again blocks replay without changing the published generation',async()=>{
      const before=(await db.query('SELECT generation FROM hirmos_mb_search.profile')).rows[0].generation;
      await bind();await assert.rejects(verifyTargetConnection(db),/target_replication_disabled/);
      assert.equal((await db.query('SELECT generation FROM hirmos_mb_search.profile')).rows[0].generation,before);
    });
  }finally{delete process.env.MB_UPDATER_TARGET_FILE;await db.end();await admin.query(`DROP DATABASE ${name} WITH (FORCE)`);await admin.end();await rm(tmp,{recursive:true,force:true});}
});
