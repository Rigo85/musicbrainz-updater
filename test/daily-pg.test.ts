import {recoverStorage} from '../src/storage-recovery.js';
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
import {DailyCoordinator,type Discover} from '../src/daily-coordinator.js';
import {DiscoveryProblem} from '../src/discovery.js';
import {Coordinator,coordinatorLock} from '../src/coordinator.js';
import {serve} from '../src/service.js';
import {canonical} from '../src/profile-validation.js';

test('durable daily discovery and integrated execution',async t=>{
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
    await db.query('TRUNCATE musicbrainz_updater.recovery_events,musicbrainz_updater.checks,musicbrainz_updater.cycles,musicbrainz_updater.apply_batches,musicbrainz_updater.packages CASCADE;TRUNCATE musicbrainz.artist;UPDATE musicbrainz.replication_control SET current_replication_sequence=100;UPDATE musicbrainz_updater.control SET paused=false');
    await db.query(`UPDATE hirmos_mb_search.profile SET revision=$1,generation=$2,schema_sequence=31,replication_sequence=100,
      ready=true,function_hashes=$3,index_hashes=$4,collation_version=$5`,[original.revision,original.generation,JSON.stringify(original.function_hashes),JSON.stringify(original.index_hashes),original.collation_version]);
  };
  const stage=async()=>{assert.equal(await new ReplicationCycle({...base,publish:false},transport).run(request),'needs_verification');return (await cycle()).id as string;};
  const expectBlocked=async(id:string,reason:RegExp)=>{
    await assert.rejects(publish(id),reason);assert.equal((await profile()).ready,false);assert.equal((await profile()).generation,original.generation);
    assert.equal((await cycle()).state,'blocked');assert.equal((await cycle()).published_at,null);assert.equal((await cycle()).validation_receipt,null);
  };
  try {
    for(const f of ['0001-coordinator.sql','0002-packets.sql','0003-cycles.sql','0004-publication.sql','0005-scheduled-checks.sql','0006-storage-recovery.sql'])await db.query(await readFile(join(root,'app/database',f),'utf8'));
    await db.query(`CREATE SCHEMA musicbrainz;CREATE SCHEMA hirmos_mb_search;CREATE SCHEMA dbmirror2;
      CREATE TABLE musicbrainz.artist(id int PRIMARY KEY,name text NOT NULL);
      CREATE TABLE musicbrainz.replication_control(id int PRIMARY KEY,current_schema_sequence int,current_replication_sequence bigint);
      INSERT INTO musicbrainz.replication_control VALUES(1,31,100);
      CREATE TABLE hirmos_mb_search.profile(singleton bool PRIMARY KEY,ready bool);
      CREATE TABLE dbmirror2.pending_keys(tablename text PRIMARY KEY,keys text[] NOT NULL);
      CREATE TABLE dbmirror2.pending_data(seqid bigint PRIMARY KEY,tablename text NOT NULL,op "char" NOT NULL,
        xid bigint NOT NULL,olddata json,newdata json,oldctid tid,trgdepth int);`);
    await db.query(await readFile(join(root,'app/test/reader-fixture.sql'),'utf8'));original=await profile();await reset();
    let calls=0,target=100;
    const discover:Discover=async()=>{calls++;return {sequence:target,lastPacket:`replication-${target}.tar.bz2`,responseHash:'a'.repeat(64),observedAt:new Date().toISOString(),latencyMs:1};};
    const day1=new Date('2026-12-07T15:00:00Z'),day2=new Date('2026-12-08T15:00:00Z');
    const runner=(d:Discover=discover,c:Pick<ReplicationCycle,'run'>=new ReplicationCycle(base,transport))=>new DailyCoordinator(base,request.scope,undefined,d,c);
    const checks=async()=>(await db.query('SELECT * FROM musicbrainz_updater.checks ORDER BY created_at DESC')).rows;
    const due=async()=>{await db.query("UPDATE musicbrainz_updater.checks SET next_attempt_at=clock_timestamp()-interval '1 second';UPDATE musicbrainz_updater.packages SET next_attempt_at=clock_timestamp()-interval '1 second';UPDATE musicbrainz_updater.cycles SET next_attempt_at=clock_timestamp()-interval '1 second'");};
    await t.test('no-op receipt survives restart; next day queries again without a generation change',async()=>{
      calls=0;target=100;
      assert.equal(await runner().run({now:day1}),'up_to_date');assert.equal(await runner().run({now:day1}),'already_checked');assert.equal(calls,1);
      assert.equal(await runner().run({now:day2}),'up_to_date');assert.equal(calls,2);assert.equal((await profile()).generation,original.generation);
      assert.equal((await checks()).length,2);assert.equal((await checks())[0].receipt.sequence,'100');assert.equal(await cycle(),undefined);
      const status=await new Coordinator(url.href).status();assert.equal(status.checks.length,2);
    });
    await t.test('real parser/application/publication closes check; new daily occurrence advances again',async()=>{
      await reset();calls=0;target=101;
      assert.equal(await runner().run({now:day1}),'published');assert.equal(calls,1);const first=(await profile()).generation;
      assert.equal((await checks())[0].receipt.generation,first);assert.equal((await checks())[0].cycle_id,(await cycle()).id);
      assert.equal(await runner().run({now:day1}),'already_checked');target=102;
      assert.equal(await runner().run({now:day2}),'published');assert.equal(calls,2);assert.equal((await profile()).replication_sequence,'102');assert.notEqual((await profile()).generation,first);
    });
    await t.test('restart after packet failure retains old target even when remote advances',async()=>{
      await reset();calls=0;target=101;
      const broken=new ReplicationCycle(base,async()=>new Response('',{status:503}));
      assert.equal(await runner(discover,broken).run({now:day1}),'waiting');assert.equal(calls,1);assert.equal((await checks())[0].target_sequence,'101');
      target=102;await due();assert.equal(await runner().run({now:day2}),'published');assert.equal(calls,1);assert.equal((await profile()).replication_sequence,'101');
      assert.equal(await runner().run({now:day2}),'published');assert.equal(calls,2);assert.equal((await profile()).replication_sequence,'102');
    });
    await t.test('four discovery attempts persist across restarts and days; blocked budget never resets',async()=>{
      await reset();calls=0;
      const fail:Discover=async()=>{calls++;throw new DiscoveryProblem('discovery_http_503',true);};
      for(let i=1;i<=4;i++){
        assert.equal(await runner(fail).run({now:i===1?day1:day2}),i===4?'blocked':'waiting');assert.equal((await checks())[0].discovery_attempts,i);
        if(i<4){assert.equal(await runner(fail).run({now:day2}),'waiting');await due();}
      }
      assert.equal(await runner(fail).run({manualKey:'new'}),'blocked');assert.equal(calls,4);
    });
    await t.test('Retry-After wins over local backoff',async()=>{
      await reset();const retryAt=new Date(Date.now()+120000);
      assert.equal(await runner(async()=>{throw new DiscoveryProblem('discovery_http_429',true,retryAt);}).run({now:day1}),'waiting');
      assert((await checks())[0].next_attempt_at.getTime()>=retryAt.getTime());
    });
    await t.test('authorization failure blocks once without touching readiness',async()=>{
      await reset();calls=0;
      const fail:Discover=async()=>{calls++;throw new DiscoveryProblem('discovery_http_403');};
      assert.equal(await runner(fail).run({now:day1}),'blocked');assert.equal(await runner(fail).run({now:day2}),'blocked');assert.equal(calls,1);assert((await profile()).ready);
    });
    await t.test('paused startup does not discover; cancelled discovery requires explicit resume',async()=>{
      await reset();calls=0;await db.query('UPDATE musicbrainz_updater.control SET paused=true');
      assert.equal(await runner().run({now:day1}),'paused');assert.equal(calls,0);
      await db.query('UPDATE musicbrainz_updater.control SET paused=false');const abort=new AbortController();
      await assert.rejects(runner(async()=>{abort.abort();throw Error('cancelled');}).run({signal:abort.signal,now:day1}));
      assert.equal(await runner().run({now:day1}),'paused');assert.equal((await checks())[0].discovery_attempts,1);
      await db.query('UPDATE musicbrainz_updater.control SET paused=false');target=100;assert.equal(await runner().run({now:day1}),'up_to_date');
    });
    await t.test('manual and scheduled invocations share one coordinator lock',async()=>{
      await reset();calls=0;target=100;
      let started!:()=>void,release!:()=>void;const entered=new Promise<void>(r=>started=r),gate=new Promise<void>(r=>release=r);
      const running=runner(async(...args)=>{started();await gate;return discover(...args);}).run({now:day1});
      await entered;try{assert.equal(await runner().run({manualKey:'parallel'}),'busy');}finally{release();}
      assert.equal(await running,'up_to_date');assert.equal(calls,1);
      assert.equal(await runner().run({manualKey:'explicit'}),'up_to_date');assert.equal(await runner().run({manualKey:'explicit'}),'already_checked');assert.equal(calls,2);
    });
    await t.test('publication completed before lost response is reconciled without another packet or generation',async()=>{
      await reset();calls=0;target=101;const actual=new ReplicationCycle(base,transport);
      const wrapper={run:async(...args:Parameters<ReplicationCycle['run']>)=>{await actual.run(...args);throw Object.assign(Error('lost acknowledgement'),{code:'08006'});}};
      assert.equal(await runner(discover,wrapper).run({now:day1}),'published');assert.equal(calls,1);
      const generation=(await profile()).generation;assert.equal(await runner().run({now:day1}),'already_checked');assert.equal((await profile()).generation,generation);
    });
    await t.test('recoverable failure after persisted target retries without rediscovery',async()=>{
      await reset();calls=0;target=100;
      const fail={run:async()=>{throw Object.assign(Error('fixture'),{code:'40001'});}};
      await assert.rejects(runner(discover,fail).run({now:day1}));assert.equal((await checks())[0].state,'running');assert.equal((await checks())[0].execution_failures,1);
      assert.equal(await runner().run({now:day1}),'waiting');await due();assert.equal(await runner().run({now:day1}),'up_to_date');assert.equal(calls,1);
    });
    await t.test('unmanaged cycle and modified scope are never adopted silently',async()=>{
      await reset();calls=0;await stage();assert.equal(await runner().run({now:day1}),'unmanaged_cycle');assert.equal(calls,0);
      await reset();await runner(async()=>{throw new DiscoveryProblem('discovery_http_503',true);}).run({now:day1});
      await db.query(`UPDATE musicbrainz_updater.checks SET scope='["musicbrainz.replication_control"]'::jsonb`);
      assert.equal(await runner().run({now:day1}),'blocked');assert.equal((await checks())[0].diagnostic,'scope_changed');
    });
    await t.test('remote behind local or excessive catch-up blocks without changing replica',async()=>{
      for(target of [99,10101]){await reset();assert.equal(await runner().run({now:day1}),'blocked');assert.equal((await profile()).replication_sequence,'100');assert.equal(await cycle(),undefined);}
    });
    await t.test('invalid initial profile blocks even when there are no new packets',async()=>{
      await reset();target=100;await db.query('UPDATE hirmos_mb_search.profile SET ready=false');
      await assert.rejects(runner().run({now:day1}));assert.equal((await checks())[0].state,'blocked');assert.equal((await checks())[0].receipt,null);
    });
    const storagePolicy=async()=>JSON.parse((await promisify(execFile)(python,['-B','-c','import json,sys;from storage_fixture import test_policy;print(json.dumps(test_policy(sys.argv[1])))',tmp],{cwd:join(root,'app/python')})).stdout);
    const pause=async()=>db.query('UPDATE musicbrainz_updater.control SET paused=true');
    const unpause=async()=>db.query('UPDATE musicbrainz_updater.control SET paused=false');
    const blockedPreflight=async()=>{
      await reset();target=100;calls=0;const policy=await storagePolicy(),bad=structuredClone(policy);bad.filesystems[0].device='999:999';
      const settings={...base,storage:policy};
      await assert.rejects(runner(discover,new ReplicationCycle({...base,storage:bad},transport)).run({now:day1}),/guard_mount/);
      return {settings,id:(await checks())[0].id};
    };
    await t.test('storage recovery is paused, reviewable and audited without resetting attempts',async()=>{
      const {settings,id}=await blockedPreflight();
      await assert.rejects(recoverStorage(settings,request.scope,id),/recovery_pause_required/);await pause();
      const before=await checks();const plan:any=await recoverStorage(settings,request.scope,id);assert.equal(plan.result,'reviewable');assert.deepEqual(await checks(),before);
      const tokenFile=join(tmp,'recovery-token.secret'),configFile=join(tmp,'recovery-config.secret');
      await writeFile(tokenFile,'FAKE_TEST_TOKEN',{mode:0o600});
      await writeFile(configFile,JSON.stringify({scope:request.scope,python,upstream:base.upstream,cache:tmp,tokenFile,storage:settings.storage}),{mode:0o600});
      const options={cwd:join(root,'app'),env:{...process.env,MB_UPDATER_DATABASE_URL_FILE:databaseFile,MB_UPDATER_LAB_CONFIG_FILE:configFile},timeout:5000};
      const cliPlan=await promisify(execFile)(process.execPath,['dist/src/cli.js','recovery-plan',id],options);
      assert.equal(JSON.parse(cliPlan.stdout).result,'reviewable');assert.deepEqual(await checks(),before);

      const cliRecovery=await promisify(execFile)(process.execPath,['dist/src/cli.js','recover-storage',id,'review-preflight'],options);assert.equal(JSON.parse(cliRecovery.stdout).result,'recovered');
      assert.equal((await checks())[0].discovery_attempts,before[0].discovery_attempts);assert.equal((await checks())[0].execution_failures,before[0].execution_failures);
      assert.equal((await db.query('SELECT paused FROM musicbrainz_updater.control')).rows[0].paused,true);
      assert.equal((await db.query('SELECT count(*) n FROM musicbrainz_updater.recovery_events')).rows[0].n,'1');
      await unpause();assert.equal(await runner(discover,new ReplicationCycle(settings,transport)).run({now:day1}),'up_to_date');assert.equal(calls,1);
      assert.equal((await recoverStorage(settings,request.scope,id,{reviewKey:'review-preflight'}) as any).result,'already_recovered');
    });
    await t.test('interrupted storage transfer can resume the same packet and target',async()=>{
      await reset();target=101;calls=0;const settings={...base,storage:await storagePolicy()};
      const broken=new ReplicationCycle(settings,async(_url,init)=>{
        await writeFile(join(tmp,'test-wal','segment'),Buffer.alloc(settings.storage.walMaxBytes));
        return await new Promise<Response>((_resolve,reject)=>{init.signal!.addEventListener('abort',()=>reject(Error('cancelled')),{once:true});if(init.signal!.aborted)reject(Error('cancelled'));});
      });
      try{assert.equal(await runner(discover,broken).run({now:day1}),'blocked');}finally{await rm(join(tmp,'test-wal','segment'),{force:true});}
      const id=(await checks())[0].id;await pause();
      const before=(await db.query('SELECT attempts FROM musicbrainz_updater.packages')).rows[0].attempts;
      const plan:any=await recoverStorage(settings,request.scope,id);assert.deepEqual(plan.plan.resetPackages,['101']);
      await recoverStorage(settings,request.scope,id,{reviewKey:'review-transfer'});
      assert.equal((await db.query('SELECT attempts FROM musicbrainz_updater.packages')).rows[0].attempts,before);
      await unpause();assert.equal(await runner(discover,new ReplicationCycle(settings,transport)).run({now:day1}),'published');assert.equal(calls,1);
    });
    await t.test('partial application recovery preserves receipts and resumes at next packet',async()=>{
      await reset();target=102;calls=0;const settings={...base,storage:await storagePolicy()};
      await db.query(`CREATE FUNCTION musicbrainz.resource_slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.id=102 THEN PERFORM pg_sleep(4); END IF; RETURN NEW; END $$;
        CREATE TRIGGER resource_slow BEFORE INSERT ON musicbrainz.artist FOR EACH ROW EXECUTE FUNCTION musicbrainz.resource_slow();`);
      const running=runner(discover,new ReplicationCycle(settings,transport)).run({now:day1}).then(result=>({result}),error=>({error}));
      try{
        const end=Date.now()+6000;
        while((await db.query('SELECT current_replication_sequence n FROM musicbrainz.replication_control')).rows[0].n!=='101'){
          if(Date.now()>end)throw Error('partial_packet_timeout');await new Promise(r=>setTimeout(r,25));
        }
        await writeFile(join(tmp,'test-wal','segment'),Buffer.alloc(settings.storage.walMaxBytes));
        const outcome=await running;assert('error' in outcome||outcome.result==='blocked');
      }finally{
        await running;await rm(join(tmp,'test-wal','segment'),{force:true});
        await db.query('DROP TRIGGER resource_slow ON musicbrainz.artist;DROP FUNCTION musicbrainz.resource_slow()');
      }
      assert.equal((await db.query('SELECT count(*) n FROM musicbrainz_updater.packet_receipts')).rows[0].n,'1');
      await pause();const id=(await checks())[0].id,plan:any=await recoverStorage(settings,request.scope,id);assert.equal(plan.plan.sequence,'101');assert.equal(plan.plan.cycleState,'applying');assert.equal(plan.plan.ready,false);
      await recoverStorage(settings,request.scope,id,{reviewKey:'review-partial'});await unpause();
      assert.equal(await runner(discover,new ReplicationCycle(settings,transport)).run({now:day1}),'published');assert.equal(calls,1);
      assert.equal((await db.query('SELECT count(*) n FROM musicbrainz_updater.packet_receipts')).rows[0].n,'2');
    });
    await t.test('recovery refuses foreign causes, changed checkpoint and exhausted budgets',async()=>{
      for(const scenario of ['cause','checkpoint','budget']){
        const {settings,id}=await blockedPreflight();await pause();
        if(scenario==='cause')await db.query("UPDATE musicbrainz_updater.checks SET diagnostic='discovery_http_403'");
        if(scenario==='checkpoint')await db.query('UPDATE musicbrainz.replication_control SET current_replication_sequence=99');
        if(scenario==='budget')await db.query('UPDATE musicbrainz_updater.checks SET execution_failures=4');
        await assert.rejects(recoverStorage(settings,request.scope,id,{reviewKey:'not-allowed'}),/recovery_/);
        assert.equal((await checks())[0].state,'blocked');assert.equal((await db.query('SELECT count(*) n FROM musicbrainz_updater.recovery_events')).rows[0].n,'0');
      }
    });
    await t.test('recovery respects writer exclusion and rolls back when audit insertion fails',async()=>{
      const {settings,id}=await blockedPreflight();await pause();
      await db.query("SELECT pg_advisory_lock(hashtextextended('hirmos-mb-sql-reader',0))");
      try{await assert.rejects(recoverStorage(settings,request.scope,id),/recovery_busy/);}finally{await db.query("SELECT pg_advisory_unlock(hashtextextended('hirmos-mb-sql-reader',0))");}
      await db.query(`CREATE FUNCTION musicbrainz_updater.audit_failure() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture audit failure'; END$$;
        CREATE TRIGGER audit_failure BEFORE INSERT ON musicbrainz_updater.recovery_events FOR EACH ROW EXECUTE FUNCTION musicbrainz_updater.audit_failure();`);
      try{
        await assert.rejects(recoverStorage(settings,request.scope,id,{reviewKey:'audit-fails'}),/fixture audit failure/);assert.equal((await checks())[0].state,'blocked');
      }finally{await db.query('DROP TRIGGER audit_failure ON musicbrainz_updater.recovery_events;DROP FUNCTION musicbrainz_updater.audit_failure()');}
    });
    await t.test('CLI run-once and serve remain paused and stop cleanly without external access',async()=>{
      await reset();await db.query('UPDATE musicbrainz_updater.control SET paused=true');
      const tokenFile=join(tmp,'token.secret'),configFile=join(tmp,'config.secret');
      await writeFile(tokenFile,'FAKE_TEST_TOKEN',{mode:0o600});
      await writeFile(configFile,JSON.stringify({scope:request.scope,python,upstream:base.upstream,cache:tmp,tokenFile}),{mode:0o600});
      const options={cwd:join(root,'app'),env:{...process.env,MB_UPDATER_DATABASE_URL_FILE:databaseFile,MB_UPDATER_LAB_CONFIG_FILE:configFile},timeout:5000};
      const once=await promisify(execFile)(process.execPath,['dist/src/cli.js','run-once','cli-paused'],options);
      assert.deepEqual(JSON.parse(once.stdout),{key:'cli-paused',result:'paused'});
      const child=execFile(process.execPath,['dist/src/cli.js','serve','--replicate'],options);
      let output='',stderr='';child.stdout!.on('data',b=>{output+=b;if(output.includes('paused'))child.kill('SIGTERM');});child.stderr!.on('data',b=>stderr+=b);
      const exit=await new Promise<{code:number|null;signal:string|null}>((resolve,reject)=>{child.on('error',reject);child.on('exit',(code,signal)=>resolve({code,signal}));});
      assert.deepEqual(exit,{code:0,signal:null});assert.equal(stderr,'');assert.equal(JSON.parse(output).result,'paused');assert.equal((await checks()).length,0);
      await writeFile(configFile,JSON.stringify({scope:request.scope,python,upstream:base.upstream,cache:tmp,tokenFile,target:101}),{mode:0o600});
      await assert.rejects(promisify(execFile)(process.execPath,['dist/src/cli.js','run-once','invalid-target'],options));
      assert.equal((await checks()).length,0);
    });
    await t.test('real service startup runs complete daily operation and shuts down on abort',async()=>{
      await reset();target=100;calls=0;const abort=new AbortController(),events:object[]=[];
      await serve(runner(),abort.signal,event=>{events.push(event);abort.abort();},undefined,'replication');
      assert.deepEqual(events,[{event:'replication',result:'up_to_date'}]);assert.equal(calls,1);assert.equal((await checks())[0].state,'completed');
    });
  } finally {await db.end();await admin.query(`DROP DATABASE ${name}`);await admin.end();await rm(tmp,{recursive:true,force:true});}
});
