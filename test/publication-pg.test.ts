import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises';
import {join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {randomUUID} from 'node:crypto';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import pg from 'pg';
import {ReplicationCycle,type CycleSettings} from '../src/replication-cycle.js';
import {publishCycle,publishLabCycle} from '../src/publication.js';
import {pythonValidator} from '../src/packet-validator.js';
import {canonical} from '../src/profile-validation.js';

test('atomic publication of validated lab replica generations',async t=>{
  const secret=process.env.MB_UPDATER_TEST_ADMIN_FILE;assert(secret);
  const adminUrl=new URL((await readFile(secret,'utf8')).trim());
  assert.equal(adminUrl.hostname,'127.0.0.1');assert.equal(adminUrl.port,'55448');assert.equal(adminUrl.pathname,'/postgres');assert.equal(adminUrl.search,'');
  const root=resolve(fileURLToPath(new URL('../../..',import.meta.url))),python=join(root,'.runtime/python/bin/python');
  const tmp=await mkdtemp(join(root,'.runtime/publication-test-'));
  const name='musicbrainz_updater_test_'+randomUUID().replaceAll('-','');
  const admin=new pg.Client({connectionString:adminUrl.href});await admin.connect();await admin.query(`CREATE DATABASE ${name}`);
  const url=new URL(adminUrl);url.pathname='/'+name;
  const db=new pg.Client({connectionString:url.href});await db.connect();
  const databaseFile=join(tmp,'connection.secret');await writeFile(databaseFile,url.href,{mode:0o600});
  const base:CycleSettings={databaseFile,python,applyScript:join(root,'app/python/apply_cli.py'),upstream:join(root,'.runtime/mbslave/mbslave/replication.py'),
    download:{directory:tmp,token:'FAKE_TEST_TOKEN',validate:pythonValidator(python,join(root,'app/python/validate_packet_cli.py')),reserveBytes:0,maxBytes:64000}};
  const request={key:'first',schema:31,target:101,scope:['musicbrainz.artist','musicbrainz.replication_control']};
  const payloads=new Map<number,Buffer>();
  for(const seq of [101,102]){
    const {stdout}=await promisify(execFile)(python,['-B','-c',`import sys;from integration_applicator import make_packet;sys.stdout.buffer.write(make_packet(${seq},[('musicbrainz.artist','i',None,{'id':${seq},'name':'Example'})]))`],{cwd:join(root,'app/python'),encoding:'buffer'});payloads.set(seq,stdout);
  }
  const transport=async(u:string)=>new Response(new Uint8Array(payloads.get(Number(/replication-(\d+)-/.exec(u)?.[1]))!));
  const profile=async()=>(await db.query('SELECT * FROM hirmos_mb_search.profile')).rows[0];
  const cycle=async()=>(await db.query('SELECT * FROM musicbrainz_updater.cycles ORDER BY created_at DESC LIMIT 1')).rows[0];
  const publish=async(id:string)=>(await publishLabCycle(databaseFile,id));
  let original:any,restrictedRole:string|undefined;
  const reset=async()=>{
    await db.query('TRUNCATE musicbrainz_updater.cycles,musicbrainz_updater.apply_batches,musicbrainz_updater.packages CASCADE;TRUNCATE musicbrainz.artist;UPDATE musicbrainz.replication_control SET current_replication_sequence=100;UPDATE musicbrainz_updater.control SET paused=false');
    await db.query(`UPDATE hirmos_mb_search.profile SET revision=$1,generation=$2,schema_sequence=31,replication_sequence=100,
      ready=true,function_hashes=$3,index_hashes=$4,collation_version=$5`,[original.revision,original.generation,JSON.stringify(original.function_hashes),JSON.stringify(original.index_hashes),original.collation_version]);
  };
  const stage=async()=>{assert.equal(await new ReplicationCycle({...base,publish:false},transport).run(request),'needs_verification');return (await cycle()).id as string;};
  const expectBlocked=async(id:string,reason:RegExp)=>{
    await assert.rejects(publish(id),reason);assert.equal((await profile()).ready,false);assert.equal((await profile()).generation,original.generation);
    assert.equal((await cycle()).state,'blocked');assert.equal((await cycle()).published_at,null);assert.equal((await cycle()).validation_receipt,null);
  };
  try {
    for(const f of ['0001-coordinator.sql','0002-packets.sql','0003-cycles.sql','0004-publication.sql'])await db.query(await readFile(join(root,'app/database',f),'utf8'));
    await db.query(`CREATE SCHEMA musicbrainz;CREATE SCHEMA hirmos_mb_search;CREATE SCHEMA dbmirror2;
      CREATE TABLE musicbrainz.artist(id int PRIMARY KEY,name text NOT NULL);
      CREATE TABLE musicbrainz.replication_control(id int PRIMARY KEY,current_schema_sequence int,current_replication_sequence bigint);
      INSERT INTO musicbrainz.replication_control VALUES(1,31,100);
      CREATE TABLE hirmos_mb_search.profile(singleton bool PRIMARY KEY,ready bool);
      CREATE TABLE dbmirror2.pending_keys(tablename text PRIMARY KEY,keys text[] NOT NULL);
      CREATE TABLE dbmirror2.pending_data(seqid bigint PRIMARY KEY,tablename text NOT NULL,op "char" NOT NULL,
        xid bigint NOT NULL,olddata json,newdata json,oldctid tid,trgdepth int);`);
    await db.query(await readFile(join(root,'app/test/reader-fixture.sql'),'utf8'));original=await profile();await reset();
    await t.test('default cycle publishes once and a second batch advances once more',async()=>{
      assert.equal(await new ReplicationCycle(base,transport).run(request),'published');
      const first=await cycle(),p=await profile();assert.equal(p.ready,true);assert.equal(p.replication_sequence,'101');assert.equal(p.generation,first.publication_generation);
      assert.notEqual(p.generation,original.generation);assert.equal(first.validation_receipt.packets,1);
      assert.equal(first.validation_receipt.functions,3);assert.equal(first.validation_receipt.indexes,4);
      assert.equal(canonical(p.function_hashes),canonical(original.function_hashes));assert.equal(p.installed_at.toISOString(),original.installed_at.toISOString());
      assert.equal(await publish(first.id),'published');assert.equal((await profile()).generation,p.generation);
      assert.equal(await new ReplicationCycle(base,transport).run({...request,key:'second',target:102}),'published');
      const second=await cycle();assert.notEqual(second.publication_generation,first.publication_generation);
      const current=await profile();assert.equal(current.replication_sequence,'102');
      assert.equal(await new ReplicationCycle(base,transport).run(request),'published');
      assert.equal(await publish(first.id),'published');assert.equal((await profile()).generation,current.generation);
      assert.equal((await db.query('SELECT count(*) n FROM musicbrainz_updater.cycles')).rows[0].n,'2');
    });
    await t.test('no-new-packets check validates readiness without replacing generation',async()=>{
      const before=(await profile()).generation;
      assert.equal(await new ReplicationCycle(base,transport).run({...request,key:'no-new',target:102}),'up_to_date');
      assert.equal((await profile()).generation,before);
      await db.query('UPDATE hirmos_mb_search.profile SET ready=false');
      try {await assert.rejects(new ReplicationCycle(base,transport).run({...request,key:'no-new',target:102}),/verification_initial_profile/);}
      finally {await db.query('UPDATE hirmos_mb_search.profile SET ready=true');}
      assert.equal((await db.query('SELECT count(*) n FROM musicbrainz_updater.cycles')).rows[0].n,'2');
    });
    await t.test('missing index blocks publication and never repairs or recreates it',async()=>{
      await reset();const id=await stage();const definition=(await db.query("SELECT pg_get_indexdef('musicbrainz.hirmos_artist_name_v1'::regclass) def")).rows[0].def;
      await db.query('DROP INDEX musicbrainz.hirmos_artist_name_v1');
      try {await expectBlocked(id,/verification_indexes/);assert.equal((await db.query("SELECT to_regclass('musicbrainz.hirmos_artist_name_v1') i")).rows[0].i,null);}
      finally {await db.query(definition);}
    });
    await t.test('changed function is not accepted by updating its baseline hash afterwards',async()=>{
      await reset();const id=await stage();const definition=(await db.query("SELECT pg_get_functiondef('hirmos_mb_search.key_v1(text)'::regprocedure) def")).rows[0].def;
      await db.query("CREATE OR REPLACE FUNCTION hirmos_mb_search.key_v1(value text) RETURNS text LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$ SELECT upper(value) $$");
      try {
        await expectBlocked(id,/verification_functions/);
        // Even changing the live profile hash cannot rewrite the pre-apply baseline.
        await db.query("UPDATE musicbrainz_updater.cycles SET state='needs_verification',diagnostic=NULL;UPDATE hirmos_mb_search.profile SET function_hashes=jsonb_set(function_hashes,'{hirmos_mb_search.key_v1(text)}',to_jsonb(md5(pg_get_functiondef('hirmos_mb_search.key_v1(text)'::regprocedure))))");
        await expectBlocked(id,/verification_profile_changed/);
      } finally {await db.query(definition);}
    });
    await t.test('invalid or unready index flag blocks final verification',async()=>{
      await reset();const id=await stage();
      // Fault injection only in a disposable superuser fixture, not implementation.
      await db.query("UPDATE pg_index SET indisvalid=false WHERE indexrelid='musicbrainz.hirmos_artist_alias_v1'::regclass");
      try {await expectBlocked(id,/verification_indexes/);}
      finally {await db.query("UPDATE pg_index SET indisvalid=true WHERE indexrelid='musicbrainz.hirmos_artist_alias_v1'::regclass");}
    });
    await t.test('collation mismatch is rejected before applying or publishing',async()=>{
      await reset();await db.query("UPDATE hirmos_mb_search.profile SET collation_version='fixture-outdated'");
      await assert.rejects(new ReplicationCycle(base,transport).run(request),/verification_collation/);
      assert.equal((await db.query('SELECT count(*) n FROM musicbrainz_updater.cycles')).rows[0].n,'0');
      await reset();const id=await stage();await db.query("UPDATE hirmos_mb_search.profile SET collation_version='fixture-outdated'");
      await expectBlocked(id,/verification_profile_changed/);
    });
    await t.test('tampered or missing packet receipt and wrong checkpoint block publication',async()=>{
      for(const mutation of ["UPDATE musicbrainz_updater.packet_receipts SET sha256=repeat('0',64)",
        'DELETE FROM musicbrainz_updater.packet_receipts','UPDATE musicbrainz.replication_control SET current_replication_sequence=102']){
        await reset();const id=await stage();await db.query(mutation);await expectBlocked(id,/verification_receipts/);
      }
    });
    await t.test('legacy cycle has no inferred baseline after application',async()=>{
      await reset();const id=await stage();await db.query('UPDATE musicbrainz_updater.cycles SET expected_profile=NULL');
      await expectBlocked(id,/verification_missing_baseline/);
    });
    await t.test('writer exclusion and durable pause block publication without burning a generation',async()=>{
      await reset();const id=await stage(),generation=(await cycle()).publication_generation;
      await db.query("SELECT pg_advisory_lock(hashtextextended('hirmos-mb-sql-reader',0))");
      try {assert.equal(await publish(id),'writer_busy');assert.equal((await profile()).ready,false);}
      finally {await db.query("SELECT pg_advisory_unlock(hashtextextended('hirmos-mb-sql-reader',0))");}
      await db.query('UPDATE musicbrainz_updater.control SET paused=true');assert.equal(await publish(id),'paused');
      await db.query('UPDATE musicbrainz_updater.control SET paused=false');assert.equal(await publish(id),'published');
      assert.equal((await profile()).generation,generation);
    });
    await t.test('failure closing cycle rolls back the profile update in the same transaction',async()=>{
      await reset();const id=await stage();
      await db.query("ALTER TABLE musicbrainz_updater.cycles ADD CONSTRAINT test_no_publication CHECK(state<>'published')");
      try {await expectBlocked(id,/test_no_publication/);assert.equal((await profile()).replication_sequence,'100');}
      finally {await db.query('ALTER TABLE musicbrainz_updater.cycles DROP CONSTRAINT test_no_publication');}
    });
    await t.test('lost COMMIT reply recovers the same durable generation, never another',async()=>{
      await reset();const id=await stage();const client=new pg.Client({connectionString:url.href});await client.connect();
      const query=client.query.bind(client);let injected=false,profileUpdated=false;
      // The database commits; only the caller's acknowledgement is lost.
      client.query=(async(...args:any[])=>{
        const result=await (query as any)(...args);
        if(typeof args[0]==='string'&&args[0].startsWith('UPDATE hirmos_mb_search.profile SET ready=true'))profileUpdated=true;
        if(args[0]==='COMMIT'&&profileUpdated&&!injected){injected=true;throw Object.assign(Error('lost_ack'),{code:'08006'});}return result;
      }) as typeof client.query;
      try {await assert.rejects(publishCycle(client,id,new AbortController().signal),/lost_ack/);}
      finally {await client.end();}
      const p=await profile();assert.equal(p.ready,true);assert.equal((await cycle()).state,'published');
      assert.equal(await publish(id),'published');assert.equal((await profile()).generation,p.generation);
    });
    await t.test('recoverable verification failure has a durable bounded retry budget',async()=>{
      await reset();const id=await stage();
      await db.query(`CREATE FUNCTION hirmos_mb_search.test_publication_failure() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.ready THEN RAISE EXCEPTION 'fixture serialization failure' USING ERRCODE='40001'; END IF; RETURN NEW; END $$;
        CREATE TRIGGER test_publication_failure BEFORE UPDATE ON hirmos_mb_search.profile FOR EACH ROW EXECUTE FUNCTION hirmos_mb_search.test_publication_failure();`);
      try {
        for(let n=1;n<=4;n++){
          await assert.rejects(publish(id),/fixture serialization failure/);
          assert.equal((await cycle()).verification_attempts,n);assert.equal((await profile()).ready,false);
          if(n<4){assert.equal(await publish(id),'waiting');await db.query("UPDATE musicbrainz_updater.cycles SET next_attempt_at=clock_timestamp()-interval '1 second'");}
        }
        assert.equal(await publish(id),'blocked');assert.equal((await cycle()).verification_attempts,4);
      } finally {await db.query('DROP TRIGGER test_publication_failure ON hirmos_mb_search.profile;DROP FUNCTION hirmos_mb_search.test_publication_failure()');}
    });
    await t.test('cancellation before commit rolls back all publication fields',async()=>{
      await reset();const id=await stage();const abort=new AbortController(),client=new pg.Client({connectionString:url.href});await client.connect();
      const query=client.query.bind(client);client.query=(async(...args:any[])=>{
        const result=await (query as any)(...args);
        if(typeof args[0]==='string'&&args[0].startsWith('UPDATE musicbrainz_updater.cycles SET state=\'published\''))abort.abort();
        return result;
      }) as typeof client.query;
      try {await assert.rejects(publishCycle(client,id,abort.signal));}finally{await client.end();}
      assert.equal((await profile()).ready,false);assert.equal((await cycle()).state,'needs_verification');assert.equal((await cycle()).validation_receipt,null);
      assert.equal(await publish(id),'published');
    });
    await t.test('independent concurrent publishers converge to one receipt and UUID',async()=>{
      await reset();const id=await stage();const outcomes=await Promise.all([publish(id),publish(id)]);
      assert(outcomes.includes('published'));assert(outcomes.every(x=>['published','busy'].includes(x)));
      assert.equal((await profile()).generation,(await cycle()).publication_generation);
      assert.equal((await cycle()).validation_receipt.generation,(await profile()).generation);
    });
    await t.test('publication needs no superuser, database creation or replication privilege',async()=>{
      await reset();const id=await stage();restrictedRole='mb_updater_test_'+randomUUID().replaceAll('-','');
      const password=randomUUID();
      // Generated identifiers/password contain only UUID alphabet, never user text.
      await admin.query(`CREATE ROLE ${restrictedRole} LOGIN PASSWORD '${password}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION`);
      await db.query(`GRANT USAGE ON SCHEMA musicbrainz,hirmos_mb_search,musicbrainz_updater TO ${restrictedRole};
        GRANT SELECT ON ALL TABLES IN SCHEMA musicbrainz,hirmos_mb_search,musicbrainz_updater TO ${restrictedRole};
        GRANT UPDATE ON musicbrainz_updater.cycles,musicbrainz_updater.control,musicbrainz_updater.apply_batches,hirmos_mb_search.profile TO ${restrictedRole};
        GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA musicbrainz,hirmos_mb_search TO ${restrictedRole};`);
      const restricted=new URL(url);restricted.username=restrictedRole;restricted.password=password;
      const file=join(tmp,'restricted.secret');await writeFile(file,restricted.href,{mode:0o600});
      assert.equal(await publishLabCycle(file,id),'published');assert.equal((await profile()).ready,true);
    });
    await t.test('published profile satisfies the actual Hirmos reader readiness query',async()=>{
      const p=await profile();
      // Private harness can supply the SQL extracted verbatim from the current reader.
      const readerFile=process.env.MB_UPDATER_READER_SQL_FILE;
      if(readerFile){const actual=(await db.query(await readFile(readerFile,'utf8'))).rows;assert.equal(actual.length,1);assert.equal(actual[0].valid,true);assert.equal(actual[0].generation,p.generation);}
      const check=(await db.query(`SELECT p.ready AND p.schema_sequence=r.current_schema_sequence
        AND p.replication_sequence=r.current_replication_sequence AND p.revision='mb-sql-v1' valid
        FROM hirmos_mb_search.profile p CROSS JOIN musicbrainz.replication_control r`)).rows[0];
      assert.equal(check.valid,true);assert.equal(p.generation,(await cycle()).publication_generation);
    });
  } finally {await db.end();await admin.query(`DROP DATABASE ${name}`);if(restrictedRole)await admin.query(`DROP ROLE ${restrictedRole}`);await admin.end();await rm(tmp,{recursive:true,force:true});}
});
