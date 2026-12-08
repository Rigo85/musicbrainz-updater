import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {randomUUID} from 'node:crypto';
import pg from 'pg';
import {Coordinator,coordinatorLock} from '../src/coordinator.js';
import {inspectReplica} from '../src/replica.js';

test('PostgreSQL coordinator: isolated database, scheduling, recovery and exclusion',async t=>{
  const path=process.env.MB_UPDATER_TEST_ADMIN_FILE;
  assert(path,'Set MB_UPDATER_TEST_ADMIN_FILE to a private test connection file');
  const adminUrl=new URL((await readFile(path,'utf8')).trim());
  // No arbitrary hosts, ports, database names or connection option overrides.
  assert.equal(adminUrl.hostname,'127.0.0.1');assert.equal(adminUrl.port,'55448');
  assert.equal(adminUrl.pathname,'/postgres');assert.equal(adminUrl.search,'');
  const name='musicbrainz_updater_test_'+randomUUID().replaceAll('-','');
  const admin=new pg.Client({connectionString:adminUrl.href});await admin.connect();
  assert.equal((await admin.query('SHOW server_version_num')).rows[0].server_version_num.slice(0,2),'16');
  await admin.query(`CREATE DATABASE ${name}`);
  const url=new URL(adminUrl);url.pathname='/'+name;
  const db=new pg.Client({connectionString:url.href});await db.connect();
  const now=new Date('2026-12-07T15:00:00Z');
  const c=()=>new Coordinator(url.href);
  const current=async()=>(await db.query('SELECT * FROM musicbrainz_updater.runs ORDER BY created_at DESC LIMIT 1')).rows[0];
  const reset=async()=>{await db.query('TRUNCATE musicbrainz_updater.runs');await c().pause(false);};
  try {
    await db.query(await readFile(new URL('../../database/0001-coordinator.sql',import.meta.url),'utf8'));
    await db.query(`CREATE SCHEMA musicbrainz;CREATE SCHEMA hirmos_mb_search;
      CREATE TABLE musicbrainz.replication_control(current_schema_sequence int,current_replication_sequence bigint);
      INSERT INTO musicbrainz.replication_control VALUES(31,190935);
      CREATE TABLE hirmos_mb_search.profile(singleton bool,ready bool,generation uuid,schema_sequence int,replication_sequence bigint);
      INSERT INTO hirmos_mb_search.profile VALUES(true,true,'11111111-1111-4111-8111-111111111111',31,190935);`);
    const baseline=(await db.query('SELECT row_to_json(r) data FROM musicbrainz.replication_control r')).rows;
    await t.test('initially paused; pause persists across process instances',async()=>{
      assert.equal(await c().run({now}),'paused');assert.equal((await c().status()).runs.length,0);
      await c().pause(false);assert.equal(await c().run({now}),'planned');
      await c().pause(true);assert.equal(await c().run({manualKey:'paused'}),'paused');
    });
    await t.test('cron, restart and same manual request do not duplicate runs',async()=>{
      await c().pause(false);assert.equal(await c().run({now}),'already_planned');
      assert.equal(await c().run({manualKey:'one'}),'planned');assert.equal(await c().run({manualKey:'one'}),'already_planned');
      assert.equal((await c().status()).runs.length,2);
    });
    await t.test('independent coordinator lock prevents double execution',async()=>{
      await db.query('SELECT pg_advisory_lock(hashtextextended($1,0))',[coordinatorLock]);
      try {assert.equal(await c().run({manualKey:'locked'}),'busy');}
      finally {await db.query('SELECT pg_advisory_unlock(hashtextextended($1,0))',[coordinatorLock]);}
    });
    await t.test('in-process and cross-process concurrency; pause during work stops next claim',async()=>{
      let release!:()=>void,entered!:()=>void;
      const gate=new Promise<void>(r=>{release=r;}),started=new Promise<void>(r=>{entered=r;});
      const first=new Coordinator(url.href,async(db,signal)=>{entered();await gate;return inspectReplica(db,signal);});
      const p=first.run({manualKey:'inflight'});await started;
      try {
        assert.equal(await first.run({manualKey:'same-process'}),'busy');
        assert.equal(await c().run({manualKey:'other-process'}),'busy');
        await c().pause(true);
      } finally {release();}
      assert.equal(await p,'planned');assert.equal(await c().run({manualKey:'after-pause'}),'paused');
    });
    await t.test('retry budget durable across restarts and ticks',async()=>{
      await reset();
      const broken=()=>new Coordinator(url.href,async()=>{throw Object.assign(Error('SECRET'),{code:'08006'});});
      for(let i=1;i<=4;i++){
        await assert.rejects(broken().run({now}));assert.equal((await current()).attempts,i);
        if(i<4){assert.equal(await broken().run({now}),'waiting');await db.query("UPDATE musicbrainz_updater.runs SET next_attempt_at=clock_timestamp()-interval '1 second'");}
      }
      assert.equal(await c().run({manualKey:'must-not-bypass'}),'blocked');
      await c().pause(true);await c().pause(false);assert.equal(await c().run({now}),'blocked');
      assert.equal((await current()).diagnostic,'sql_08006');
    });
    await t.test('nonrecoverable failure is blocked without retry',async()=>{
      await reset();const bad=new Coordinator(url.href,async()=>{throw Object.assign(Error('PASSWORD'),{code:'42501'});});
      await assert.rejects(bad.run({now}));assert.equal(await bad.run({now}),'blocked');
      assert.equal((await current()).attempts,1);assert.equal((await current()).diagnostic,'sql_42501');
    });
    await t.test('interrupted run resumes same occurrence rather than silently succeeding',async()=>{
      await reset();const abort=new AbortController();
      const interrupted=new Coordinator(url.href,async()=>{abort.abort();abort.signal.throwIfAborted();throw Error('unreachable');});
      await assert.rejects(interrupted.run({now,signal:abort.signal}));const old=await current();assert.equal(old.state,'running');
      assert.equal(await c().run({now:new Date('2026-12-12T15:00:00Z')}),'planned');
      assert.equal((await current()).id,old.id);assert.equal((await current()).attempts,2);
    });
    await t.test('lost database connection releases lock and cannot publish completion',async()=>{
      await reset();
      const broken=new Coordinator(url.href,async(client)=>{
        const pid=(await client.query('SELECT pg_backend_pid() pid')).rows[0].pid;
        await db.query('SELECT pg_terminate_backend($1)',[pid]);
        await new Promise(r=>setTimeout(r,30));
        throw Object.assign(Error('disconnected'),{code:'08006'});
      });
      await assert.rejects(broken.run({now}));assert.notEqual((await current()).state,'planned');
      assert.equal(await c().run({now}),'planned');
    });
    await t.test('repeated crashes cannot reset attempt count',async()=>{
      await reset();await c().run({now});
      await db.query("UPDATE musicbrainz_updater.runs SET state='running',plan=NULL,attempts=4");
      assert.equal(await c().run({now}),'blocked');assert.equal((await current()).attempts,4);
    });
    await t.test('mismatched profile is reported unavailable, never marked ready',async()=>{
      await reset();await db.query('UPDATE hirmos_mb_search.profile SET replication_sequence=190934');
      assert.equal(await c().run({now}),'planned');assert.equal((await current()).plan.checkpointMatchesProfile,false);assert.equal((await current()).plan.readinessVerified,false);
      await db.query('UPDATE hirmos_mb_search.profile SET replication_sequence=190935');
    });
    await t.test('no replica checkpoint or profile mutation occurred',async()=>{
      assert.deepEqual((await db.query('SELECT row_to_json(r) data FROM musicbrainz.replication_control r')).rows,baseline);
      assert.equal((await db.query('SELECT ready FROM hirmos_mb_search.profile')).rows[0].ready,true);
    });
  } finally {
    await db.end();await admin.query(`DROP DATABASE ${name}`);await admin.end();
  }
});
