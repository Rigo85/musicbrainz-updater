import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile,writeFile,mkdtemp,rm,stat} from 'node:fs/promises';
import {join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {randomUUID} from 'node:crypto';
import {execFile,spawn} from 'node:child_process';
import {promisify} from 'node:util';
import {once} from 'node:events';
import pg from 'pg';
import {ReplicationCycle,type CycleSettings} from '../src/replication-cycle.js';
import {applyChild,ChildProblem} from '../src/applicator-child.js';
import {pythonValidator} from '../src/packet-validator.js';
import {Coordinator} from '../src/coordinator.js';

async function until(check:()=>Promise<boolean>,ms=8000){
  const end=Date.now()+ms;
  while(Date.now()<end){if(await check())return;await new Promise(r=>setTimeout(r,30));}
  throw Error('condition_timeout');
}
test('durable lab pipeline with real Python child and pinned mbslave',async t=>{
  const secret=process.env.MB_UPDATER_TEST_ADMIN_FILE;assert(secret);
  const adminUrl=new URL((await readFile(secret,'utf8')).trim());
  assert.equal(adminUrl.hostname,'127.0.0.1');assert.equal(adminUrl.port,'55448');assert.equal(adminUrl.pathname,'/postgres');assert.equal(adminUrl.search,'');
  const root=resolve(fileURLToPath(new URL('../../..',import.meta.url)));
  const python=join(root,'.runtime/python/bin/python');
  const tmp=await mkdtemp(join(root,'.runtime/cycle-test-'));
  const name='musicbrainz_updater_test_'+randomUUID().replaceAll('-','');
  const admin=new pg.Client({connectionString:adminUrl.href});await admin.connect();
  await admin.query(`CREATE DATABASE ${name}`);const url=new URL(adminUrl);url.pathname='/'+name;
  const db=new pg.Client({connectionString:url.href});await db.connect();
  const databaseFile=join(tmp,'connection.secret');await writeFile(databaseFile,url.href,{mode:0o600});
  const base:CycleSettings={databaseFile,python,publish:false,applyScript:join(root,'app/python/apply_cli.py'),
    upstream:join(root,'.runtime/mbslave/mbslave/replication.py'),
    download:{directory:tmp,token:'FAKE_TEST_TOKEN',validate:pythonValidator(python,join(root,'app/python/validate_packet_cli.py')),reserveBytes:0,maxBytes:64000}};
  const request={key:'test',schema:31,target:102,scope:['musicbrainz.artist','musicbrainz.replication_control']};
  const payloads=new Map<number,Buffer>();
  for(const seq of [101,102]){
    const {stdout}=await promisify(execFile)(python,['-B','-c',`import sys;from integration_applicator import make_packet;sys.stdout.buffer.write(make_packet(${seq},[('musicbrainz.artist','i',None,{'id':${seq},'name':'Example'})]))`],{cwd:join(root,'app/python'),encoding:'buffer'});
    payloads.set(seq,stdout);
  }
  let calls:number[]=[],fail102=false;
  const transport=async(u:string)=>{
    const seq=Number(/replication-(\d+)-/.exec(u)?.[1]);calls.push(seq);
    if(seq===102&&fail102)return new Response('temporary',{status:503});
    const payload=payloads.get(seq);assert(payload);return new Response(new Uint8Array(payload));
  };
  const cycle=()=>new ReplicationCycle(base,transport);
  const row=async()=>(await db.query('SELECT * FROM musicbrainz_updater.cycles')).rows[0];
  const checkpoint=async()=>Number((await db.query('SELECT current_replication_sequence n FROM musicbrainz.replication_control')).rows[0].n);
  const reset=async()=>{
    await db.query(`TRUNCATE musicbrainz_updater.cycles,musicbrainz_updater.packages,musicbrainz_updater.apply_batches CASCADE;
      TRUNCATE musicbrainz.artist;UPDATE musicbrainz.replication_control SET current_replication_sequence=100;
      UPDATE hirmos_mb_search.profile SET ready=true;UPDATE musicbrainz_updater.control SET paused=false;`);
    calls=[];fail102=false;
  };
  try {
    for(const f of ['0001-coordinator.sql','0002-packets.sql','0003-cycles.sql','0004-publication.sql'])await db.query(await readFile(join(root,'app/database',f),'utf8'));
    await db.query(`CREATE SCHEMA musicbrainz; CREATE SCHEMA hirmos_mb_search; CREATE SCHEMA dbmirror2;
      CREATE TABLE musicbrainz.artist(id int PRIMARY KEY,name text NOT NULL);
      CREATE TABLE musicbrainz.replication_control(id int PRIMARY KEY,current_schema_sequence int,current_replication_sequence bigint);
      INSERT INTO musicbrainz.replication_control VALUES(1,31,100);
      CREATE TABLE hirmos_mb_search.profile(singleton bool PRIMARY KEY,ready bool);
      INSERT INTO hirmos_mb_search.profile VALUES(true,true);
      CREATE TABLE dbmirror2.pending_keys(tablename text PRIMARY KEY,keys text[] NOT NULL);
      CREATE TABLE dbmirror2.pending_data(seqid bigint PRIMARY KEY,tablename text NOT NULL,op "char" NOT NULL,
        xid bigint NOT NULL,olddata json,newdata json,oldctid tid,trgdepth int);`);
    await db.query(await readFile(join(root,'app/test/reader-fixture.sql'),'utf8'));
    await reset();
    await t.test('resource guard fails before downloads or maintenance',async()=>{
      await reset();
      const policy=JSON.parse((await promisify(execFile)(python,['-B','-c','import json,sys;from storage_fixture import test_policy;print(json.dumps(test_policy(sys.argv[1])))',tmp],{cwd:join(root,'app/python')})).stdout);
      policy.filesystems[0].device='999:999';
      await assert.rejects(new ReplicationCycle({...base,storage:policy},transport).run(request),/guard_mount/);
      assert.equal(calls.length,0);assert.equal(await checkpoint(),100);assert.equal(await row(),undefined);
      assert.equal((await db.query('SELECT ready FROM hirmos_mb_search.profile')).rows[0].ready,true);
    });
    await t.test('supervisor detects resource loss during download and blocks same cycle',async()=>{
      await reset();
      const policy=JSON.parse((await promisify(execFile)(python,['-B','-c','import json,sys;from storage_fixture import test_policy;print(json.dumps(test_policy(sys.argv[1])))',tmp],{cwd:join(root,'app/python')})).stdout);
      const badTransport=async(_url:string,init:RequestInit)=>{
        await writeFile(join(tmp,'test-wal','segment'),Buffer.alloc(policy.walMaxBytes));
        return await new Promise<Response>((_resolve,reject)=>{const rejectAbort=()=>reject(Error('cancelled'));init.signal!.addEventListener('abort',rejectAbort,{once:true});if(init.signal!.aborted)rejectAbort();});
      };
      try{
        await assert.rejects(new ReplicationCycle({...base,storage:policy},badTransport).run(request),/guard_wal_size/);
        assert.equal((await row()).state,'blocked');assert.equal((await row()).diagnostic,'guard_wal_size');assert.equal(await checkpoint(),100);
        assert.equal((await db.query('SELECT ready FROM hirmos_mb_search.profile')).rows[0].ready,true);
        assert.equal((await db.query('SELECT paused FROM musicbrainz_updater.control')).rows[0].paused,false);
      }finally{await rm(join(tmp,'test-wal','segment'),{force:true});}
    });
    await t.test('all downloads precede maintenance; restart resumes retry and same target',async()=>{
      await reset();fail102=true;assert.equal(await cycle().run(request),'waiting');
      assert.equal(await checkpoint(),100);assert.equal((await db.query('SELECT ready FROM hirmos_mb_search.profile')).rows[0].ready,true);
      const id=(await row()).id;assert.equal((await row()).apply_attempts,0);
      assert.equal(await cycle().run(request),'waiting');assert.deepEqual(calls,[101,102]);
      await db.query("UPDATE musicbrainz_updater.packages SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE state='waiting'");
      fail102=false;assert.equal(await cycle().run(request),'needs_verification');
      assert.equal((await row()).id,id);assert.deepEqual(calls,[101,102,102]);
      assert.equal(await checkpoint(),102);assert.equal((await db.query('SELECT count(*) n FROM musicbrainz.artist')).rows[0].n,'2');
      assert.equal((await db.query('SELECT ready FROM hirmos_mb_search.profile')).rows[0].ready,false);
    });
    await t.test('completion is idempotent and prevents another unverified batch',async()=>{
      const before=calls.length;assert.equal(await cycle().run(request),'needs_verification');assert.equal(calls.length,before);
      await assert.rejects(cycle().run({...request,key:'new',target:103}),/cycle_request_mismatch/);
      assert.equal((await row()).target_sequence,'102');assert.equal(await checkpoint(),102);
    });
    await t.test('cancelled download pauses durably and requires explicit resume',async()=>{
      await reset();const abort=new AbortController();let entered!:()=>void;
      const started=new Promise<void>(r=>entered=r);
      const stopped=new ReplicationCycle(base,async(_u,init)=>{entered();return new Promise<Response>((_r,reject)=>{
        init.signal!.addEventListener('abort',()=>reject(Error('aborted')),{once:true});
      });});
      const checked=assert.rejects(stopped.run(request,abort.signal));await started;abort.abort();await checked;
      assert.equal(await cycle().run(request),'paused');assert.equal(await checkpoint(),100);
      await new Coordinator(url.href).pause(false);
      assert.equal(await cycle().run(request),'needs_verification');
      assert.equal((await db.query('SELECT attempts FROM musicbrainz_updater.packages WHERE sequence=101')).rows[0].attempts,2);
    });
    await t.test('lost child acknowledgement reconciles SQL without reapplying',async()=>{
      await reset();
      const lost=new ReplicationCycle(base,transport,async(r,signal)=>{await applyChild(python,base.applyScript,r,{signal});throw new ChildProblem('child_protocol');});
      assert.equal(await lost.run(request),'needs_verification');assert.equal((await row()).apply_attempts,1);
      assert.equal((await db.query('SELECT count(*) n FROM musicbrainz_updater.packet_receipts')).rows[0].n,'2');
    });
    await t.test('SIGKILL after first packet resumes at the next atomic receipt',async()=>{
      await reset();const fixture=join(tmp,'crash.py');
      await writeFile(fixture,`import sys,os,signal\nsys.path.insert(0,${JSON.stringify(join(root,'app/python'))})\nfrom apply_cli import main\nfrom applicator import Applicator\ndef hook(seq): os.kill(os.getpid(),signal.SIGKILL)\ndef factory(*a): return Applicator(*a,after_commit=hook)\nsys.exit(main(factory))\n`);
      assert.equal(await new ReplicationCycle({...base,applyScript:fixture},transport).run(request),'waiting');
      assert.equal(await checkpoint(),101);assert.equal((await row()).apply_attempts,1);
      await db.query("UPDATE musicbrainz_updater.cycles SET next_attempt_at=clock_timestamp()-interval '1 second'");
      assert.equal(await cycle().run(request),'needs_verification');assert.equal(await checkpoint(),102);
      assert.equal((await db.query('SELECT count(*) n FROM musicbrainz.artist')).rows[0].n,'2');
      assert.equal((await row()).apply_attempts,2);
    });
    await t.test('child success without receipts is never accepted',async()=>{
      await reset();const liar=new ReplicationCycle(base,transport,async()=>{});
      assert.equal(await liar.run(request),'blocked');assert.equal((await row()).diagnostic,'missing_completion_receipt');
      assert.equal(await checkpoint(),100);
    });
    await t.test('writer lock excludes orphan writer and does not spend attempts',async()=>{
      await reset();fail102=true;assert.equal(await cycle().run(request),'waiting');fail102=false;
      await db.query("UPDATE musicbrainz_updater.packages SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE state='waiting'");
      await db.query("SELECT pg_advisory_lock(hashtextextended('hirmos-mb-sql-reader',0))");
      try {assert.equal(await cycle().run(request),'writer_busy');assert.equal((await row()).apply_attempts,0);}
      finally {await db.query("SELECT pg_advisory_unlock(hashtextextended('hirmos-mb-sql-reader',0))");}
      assert.equal(await cycle().run(request),'needs_verification');
    });
    await t.test('SIGTERM during SQL rolls back packet; resume preserves occurrence',async()=>{
      await reset();
      await db.query(`CREATE FUNCTION musicbrainz.test_slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(3); RETURN NEW; END $$;
        CREATE TRIGGER test_slow BEFORE INSERT ON musicbrainz.artist FOR EACH ROW EXECUTE FUNCTION musicbrainz.test_slow();`);
      const abort=new AbortController();const running=cycle().run(request,abort.signal);const checked=assert.rejects(running);
      await until(async()=>(await db.query("SELECT count(*) n FROM pg_stat_activity WHERE datname=current_database() AND application_name='musicbrainz-updater-lab-applicator' AND wait_event='PgSleep'")).rows[0].n!=='0');
      const id=(await row()).id;abort.abort();await checked;
      assert.equal(await checkpoint(),100);assert.equal((await db.query('SELECT count(*) n FROM musicbrainz.artist')).rows[0].n,'0');
      assert.equal(await cycle().run(request),'paused');
      await db.query('DROP TRIGGER test_slow ON musicbrainz.artist;DROP FUNCTION musicbrainz.test_slow();UPDATE musicbrainz_updater.control SET paused=false');
      assert.equal(await cycle().run(request),'needs_verification');assert.equal((await row()).id,id);
    });
    await t.test('manual cycle and scheduled planner share exclusion',async()=>{
      await reset();let entered!:()=>void,release!:()=>void;
      const started=new Promise<void>(r=>entered=r),gate=new Promise<void>(r=>release=r);
      const held=new ReplicationCycle(base,transport,async(r,signal)=>{entered();await gate;await applyChild(python,base.applyScript,r,{signal});});
      const p=held.run(request);await started;
      try {assert.equal(await new Coordinator(url.href).run({manualKey:'scheduled'}),'busy');assert.equal(await cycle().run(request),'busy');}
      finally {release();}
      assert.equal(await p,'needs_verification');
    });
    await t.test('recoverable child failures have a durable four-attempt budget',async()=>{
      await reset();const broken=()=>new ReplicationCycle(base,transport,async()=>{throw new ChildProblem('sql_40001');});
      for(let n=1;n<=4;n++){
        assert.equal(await broken().run(request),n<4?'waiting':'blocked');assert.equal((await row()).apply_attempts,n);
        if(n<4){assert.equal(await broken().run(request),'waiting');await db.query("UPDATE musicbrainz_updater.cycles SET next_attempt_at=clock_timestamp()-interval '1 second'");}
      }
      assert.equal(await cycle().run(request),'blocked');assert.equal(await checkpoint(),100);
    });
    await t.test('forced child stop waits for close, drains output and redacts diagnostics',async()=>{
      const script=join(tmp,'stubborn.py');await writeFile(script,"import signal,time,sys\nsignal.signal(signal.SIGTERM,signal.SIG_IGN)\nsys.stderr.write('SECRET_CONNECTION\\n');sys.stderr.flush()\ntime.sleep(60)\n");
      const r={databaseFile,batch:randomUUID(),schema:31,initial:100,target:102,scope:request.scope,cache:tmp,upstream:base.upstream};
      const before=Date.now();await assert.rejects(applyChild(python,script,r,{signal:new AbortController().signal,timeoutMs:300,graceMs:100}),e=>e instanceof ChildProblem&&e.code==='child_timeout'&&!String(e).includes('SECRET'));
      assert(Date.now()-before<3000);
      await writeFile(script,"import sys\nsys.stdout.write('x'*9000);sys.stdout.flush()\n");
      await assert.rejects(applyChild(python,script,r,{signal:new AbortController().signal,graceMs:100}),/child_output_limit/);
    });
    await t.test('a valid child can complete after more than ten minutes of simulated elapsed time',async context=>{
      const script=join(tmp,'long-valid.py'),marker=join(tmp,'long-valid.ready'),release=join(tmp,'long-valid.release');
      await writeFile(script,`import sys,json,time\nfrom pathlib import Path\nr=json.load(sys.stdin)\nPath(${JSON.stringify(marker)}).write_text('ready')\nwhile not Path(${JSON.stringify(release)}).exists(): time.sleep(.01)\nprint(json.dumps({'ok':True,'result':{'published':False,'state':'applied','sequence':r['target']}}))\n`);
      const abort=new AbortController();
      const r={databaseFile,batch:randomUUID(),schema:31,initial:100,target:102,scope:request.scope,cache:tmp,upstream:base.upstream};
      context.mock.timers.enable({apis:['setTimeout']});
      const pending=applyChild(python,script,r,{signal:abort.signal});
      pending.catch(()=>{});
      try{
        const start=performance.now();
        while(!await stat(marker).then(()=>true,()=>false)){
          assert(performance.now()-start<5000);await new Promise<void>(resolve=>setImmediate(resolve));
        }
        context.mock.timers.tick(600001);
        await writeFile(release,'continue');
        await pending;
      }finally{abort.abort();context.mock.timers.reset();await pending.catch(()=>{});}
    });
    await t.test('a child without a batch deadline still stops on explicit cancellation',async()=>{
      const script=join(tmp,'cancel-no-deadline.py'),marker=join(tmp,'cancel-no-deadline.ready');
      await writeFile(script,`import signal,time,sys\nfrom pathlib import Path\nsignal.signal(signal.SIGTERM,signal.SIG_IGN)\nPath(${JSON.stringify(marker)}).write_text('ready')\ntime.sleep(60)\n`);
      const abort=new AbortController();
      const r={databaseFile,batch:randomUUID(),schema:31,initial:100,target:102,scope:request.scope,cache:tmp,upstream:base.upstream};
      const pending=applyChild(python,script,r,{signal:abort.signal,graceMs:100});pending.catch(()=>{});
      try{
        await until(async()=>stat(marker).then(()=>true,()=>false));
        const before=Date.now();abort.abort();
        await assert.rejects(pending,e=>e instanceof ChildProblem&&e.code==='cancelled');
        assert(Date.now()-before<3000);
      }finally{abort.abort();await pending.catch(()=>{});}
    });
    await t.test('actual Node parent death leaves fenced child; new parent reconciles committed work',async()=>{
      await reset();
      fail102=true;assert.equal(await cycle().run(request),'waiting');fail102=false;
      await db.query("UPDATE musicbrainz_updater.packages SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE state='waiting'");
      // Pre-download through the real cycle but hold writer lock to stop before launch.
      await db.query("SELECT pg_advisory_lock(hashtextextended('hirmos-mb-sql-reader',0))");
      try {assert.equal(await cycle().run(request),'writer_busy');}
      finally {await db.query("SELECT pg_advisory_unlock(hashtextextended('hirmos-mb-sql-reader',0))");}
      const marker=join(tmp,'child.pid'),release=join(tmp,'release'),fixture=join(tmp,'orphan.py');
      await writeFile(fixture,`import sys,os,time\nfrom pathlib import Path\nsys.path.insert(0,${JSON.stringify(join(root,'app/python'))})\nfrom apply_cli import main\nfrom applicator import Applicator\ndef hook(seq):\n if seq==101:\n  Path(${JSON.stringify(marker)}).write_text(str(os.getpid()))\n  end=time.monotonic()+12\n  while not Path(${JSON.stringify(release)}).exists() and time.monotonic()<end: time.sleep(.03)\ndef factory(*a): return Applicator(*a,after_commit=hook)\nsys.exit(main(factory))\n`);
      const entry=join(tmp,'parent.mjs');
      await writeFile(entry,`import {ReplicationCycle} from ${JSON.stringify(new URL('../src/replication-cycle.js',import.meta.url).href)};\nconst settings=${JSON.stringify({...base,applyScript:fixture,download:{...base.download,validate:undefined}})};\nsettings.download.validate=()=>{throw Error('not needed for validated cache')};\nawait new ReplicationCycle(settings,()=>{throw Error('no download expected')}).run(${JSON.stringify(request)});\n`,{mode:0o600});
      const parent=spawn(process.execPath,[entry],{stdio:'ignore'});let childPid:number|undefined;
      try {
        await until(async()=>stat(marker).then(()=>true,()=>false));childPid=Number(await readFile(marker,'utf8'));
        const exit=once(parent,'exit');parent.kill('SIGKILL');await exit;
        assert.equal(await checkpoint(),101);assert.equal(await cycle().run(request),'writer_busy');
        assert.equal((await row()).apply_attempts,1);
        await writeFile(release,'continue');
        await until(async()=>(await db.query("SELECT state FROM musicbrainz_updater.apply_batches")).rows[0]?.state==='applied');
        assert.equal(await cycle().run(request),'needs_verification');assert.equal(await checkpoint(),102);
        assert.equal((await db.query('SELECT count(*) n FROM musicbrainz.artist')).rows[0].n,'2');
      } finally {
        parent.kill('SIGKILL');await writeFile(release,'continue');
        // Child is test-owned. If assertion fails, do not strand its DB connection.
        if(childPid){try{process.kill(childPid,'SIGTERM');}catch{}}
        await until(async()=>(await db.query("SELECT count(*) n FROM pg_stat_activity WHERE datname=current_database() AND application_name='musicbrainz-updater-lab-applicator'")).rows[0].n==='0');
      }
    });
    await t.test('writer fencing also covers preparation before first packet commit',async()=>{
      await reset();
      await db.query(`CREATE FUNCTION musicbrainz_updater.test_prepare_slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
        CREATE TRIGGER test_prepare_slow BEFORE INSERT ON musicbrainz_updater.apply_batches FOR EACH ROW EXECUTE FUNCTION musicbrainz_updater.test_prepare_slow();`);
      const fixture=join(tmp,'prepare-parent.mjs');
      fail102=true;assert.equal(await cycle().run(request),'waiting');fail102=false;
      await db.query("UPDATE musicbrainz_updater.packages SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE state='waiting'");
      // Leave downloads ready; the orphan will be blocked inside batch preparation.
      await db.query("SELECT pg_advisory_lock(hashtextextended('hirmos-mb-sql-reader',0))");
      try {assert.equal(await cycle().run(request),'writer_busy');}
      finally {await db.query("SELECT pg_advisory_unlock(hashtextextended('hirmos-mb-sql-reader',0))");}
      await writeFile(fixture,`import {ReplicationCycle} from ${JSON.stringify(new URL('../src/replication-cycle.js',import.meta.url).href)};\nconst s=${JSON.stringify(base)};s.download.validate=()=>{};await new ReplicationCycle(s).run(${JSON.stringify(request)});\n`,{mode:0o600});
      const parent=spawn(process.execPath,[fixture],{stdio:'ignore'});
      try {
        await until(async()=>(await db.query("SELECT count(*) n FROM pg_stat_activity WHERE datname=current_database() AND application_name='musicbrainz-updater-lab-applicator' AND wait_event='PgSleep'")).rows[0].n!=='0');
        const exited=once(parent,'exit');parent.kill('SIGKILL');await exited;
        assert.equal(await cycle().run(request),'writer_busy');assert.equal(await checkpoint(),100);
        await until(async()=>(await db.query('SELECT state FROM musicbrainz_updater.apply_batches')).rows[0]?.state==='applied');
        assert.equal(await cycle().run(request),'needs_verification');assert.equal((await row()).apply_attempts,1);
      } finally {
        parent.kill('SIGKILL');
        await until(async()=>(await db.query("SELECT count(*) n FROM pg_stat_activity WHERE datname=current_database() AND application_name='musicbrainz-updater-lab-applicator'")).rows[0].n==='0');
        await db.query('DROP TRIGGER test_prepare_slow ON musicbrainz_updater.apply_batches;DROP FUNCTION musicbrainz_updater.test_prepare_slow()');
      }
    });
    await t.test('live targets remain rejected before connection',async()=>{
      const file=join(tmp,'live.secret');await writeFile(file,'postgres://user@localhost/hirmos',{mode:0o600});
      await assert.rejects(new ReplicationCycle({...base,databaseFile:file},transport).run(request),/lab_target_required/);
    });
    await t.test('public CLI resumes durable cycle and exposes no credentials',async()=>{
      const tokenFile=join(tmp,'token.secret'),configFile=join(tmp,'lab.json');
      await writeFile(tokenFile,'FAKE_TEST_TOKEN',{mode:0o600});
      await writeFile(configFile,JSON.stringify({...request,publish:false,python,upstream:base.upstream,cache:tmp,tokenFile}),{mode:0o600});
      const {stdout,stderr}=await promisify(execFile)(process.execPath,[join(root,'app/dist/src/cli.js'),'lab-cycle'],{
        env:{...process.env,MB_UPDATER_DATABASE_URL_FILE:databaseFile,MB_UPDATER_LAB_CONFIG_FILE:configFile}});
      assert.equal(JSON.parse(stdout).result,'needs_verification');assert.equal(stderr,'');
      assert(!stdout.includes(url.password));assert(!stdout.includes('FAKE_TEST_TOKEN'));
      const status=await new Coordinator(url.href).status();assert.equal(status.cycles[0].state,'needs_verification');
    });
  } finally {
    await db.end();await admin.query(`DROP DATABASE ${name}`);await admin.end();await rm(tmp,{recursive:true,force:true});
  }
});
