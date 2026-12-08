import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,writeFile,readFile,rm,chmod,symlink} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {fileURLToPath} from 'node:url';
import {runBootstrap,readConfig,validateConfig,verifyMount} from '../bootstrap/launcher.mjs';
const launcher=fileURLToPath(new URL('../bootstrap/launcher.mjs',import.meta.url));
const tick=ms=>new Promise(r=>setTimeout(r,ms));
async function until(check,ms=5000){const end=Date.now()+ms;while(!await check()){if(Date.now()>end)throw Error('test_timeout');await tick(20);}}
async function fixture(body){
  const root=await mkdtemp(join(tmpdir(),'mb-bootstrap-')),mountPoint=join(root,'volume'),codeRoot=join(mountPoint,'app');
  await mkdir(join(codeRoot,'dist/src'),{recursive:true});
  await writeFile(join(codeRoot,'package.json'),'{"type":"module"}');
  await writeFile(join(codeRoot,'dist/src/cli.js'),body);
  const c={mountPoint,codeRoot,uuid:'TEST-UUID',fsType:'ext4',databaseFile:join(root,'db.secret'),runtimeConfig:join(root,'runtime.secret'),pollMs:100,graceMs:300,maxStarts:2};
  await writeFile(c.databaseFile,'fixture',{mode:0o600});await writeFile(c.runtimeConfig,'{}',{mode:0o600});
  return {root,c,clean:()=>rm(root,{recursive:true,force:true})};
}
const idle="setInterval(()=>{},1000);process.on('SIGTERM',()=>process.exit(0));";
const alive=async pid=>{try{const state=await readFile(`/proc/${pid}/stat`,'utf8');return state.split(') ')[1][0]!=='Z';}catch(e){if(e.code==='ENOENT')return false;throw e;}};
test('config stays private, external to volume, and cannot choose arbitrary entry arguments',async()=>{
  const f=await fixture(idle),path=join(f.root,'bootstrap.json');
  try{
    await writeFile(path,JSON.stringify(f.c),{mode:0o600});assert.equal((await readConfig(path)).uuid,'TEST-UUID');
    await chmod(path,0o644);await assert.rejects(readConfig(path),/bootstrap_private_config/);
    await symlink(path,join(f.root,'link'));await assert.rejects(readConfig(join(f.root,'link')));
    for(const extra of [{databaseFile:join(f.c.mountPoint,'secret')},{codeRoot:f.root},{args:['unsafe']},{mountPoint:'/'}])assert.throws(()=>validateConfig({...f.c,...extra}),/bootstrap_configuration/);
  }finally{await f.clean();}
});
test('mount identity uses exact mountpoint UUID and filesystem, not changeable device name',()=>{
  const c={mountPoint:'/media/example',uuid:'EXAMPLE-1234',fsType:'fuseblk'};
  assert.deepEqual(verifyMount(c,{filesystems:[{target:c.mountPoint,uuid:'example-1234',fstype:'fuseblk',source:'/dev/changed'}]}),{ok:true});
  for(const row of [{target:'/',uuid:c.uuid,fstype:c.fsType},{target:c.mountPoint,uuid:'WRONG',fstype:c.fsType},{target:c.mountPoint,uuid:c.uuid,fstype:'ext4'}])assert.equal(verifyMount(c,{filesystems:[row]}).ok,false);
  assert.equal(verifyMount(c,{filesystems:[]}).ok,false);
});
test('missing volume never reads imports or creates files; cancellation stops waiting',async()=>{
  const f=await fixture("throw Error('MUST_NOT_IMPORT');"),abort=new AbortController(),events=[];
  await rm(f.c.mountPoint,{recursive:true});
  const running=runBootstrap(f.c,{signal:abort.signal,inspect:async()=>({ok:false,code:'bootstrap_mount_missing'}),report:e=>events.push(e)});
  try{await until(()=>events.length>0);await tick(150);assert.equal(events.filter(e=>e.state==='child_started').length,0);await assert.rejects(readFile(join(f.c.codeRoot,'dist/src/cli.js')));}
  finally{abort.abort();await running;await f.clean();}
  assert.equal(events.at(-1).state,'stopped');assert.equal(events.filter(e=>e.state==='bootstrap_mount_missing').length,1);
});
test('verified mount starts real child; operator stop waits for clean exit',async()=>{
  const f=await fixture("import {writeFileSync} from 'node:fs';writeFileSync('started',String(process.pid));"+idle),abort=new AbortController(),events=[];
  const running=runBootstrap(f.c,{signal:abort.signal,inspect:async()=>({ok:true}),report:e=>events.push(e)});
  let pid;
  try{await until(async()=>{try{pid=Number(await readFile(join(f.c.codeRoot,'started'),'utf8'));return true;}catch{return false;}});assert(await alive(pid));}
  finally{abort.abort();await running;if(pid)assert.equal(await alive(pid),false);await f.clean();}
  assert.equal(events.filter(e=>e.state==='child_started').length,1);
});
test('mount loss terminates stubborn descendants in its own process group',async()=>{
  const body="import {spawn} from 'node:child_process';import {writeFileSync} from 'node:fs';const sub=spawn(process.execPath,['-e',\"process.on('SIGTERM',()=>{});setInterval(()=>{},1000)\"],{stdio:'ignore'});writeFileSync('pids',JSON.stringify([process.pid,sub.pid]));"+idle;
  const f=await fixture(body),abort=new AbortController(),events=[];let mounted=true,pids=[];
  const running=runBootstrap(f.c,{signal:abort.signal,inspect:async()=>mounted?{ok:true}:{ok:false,code:'bootstrap_mount_missing'},report:e=>events.push(e)});
  try{
    await until(async()=>{try{pids=JSON.parse(await readFile(join(f.c.codeRoot,'pids'),'utf8'));return true;}catch{return false;}});await tick(100);mounted=false;
    await until(()=>events.some(e=>e.state==='bootstrap_mount_missing'));for(const pid of pids)assert.equal(await alive(pid),false);
    assert.equal(events.filter(e=>e.state==='child_started').length,1);
  }finally{abort.abort();await running;await f.clean();}
});
test('child failures are bounded without restart storm or disk state files',async()=>{
  const f=await fixture('process.exit(1);'),abort=new AbortController(),events=[];
  const running=runBootstrap(f.c,{signal:abort.signal,inspect:async()=>({ok:true}),report:e=>events.push(e)});
  try{await until(()=>events.some(e=>e.state==='bootstrap_restart_budget_exhausted'));await tick(250);assert.equal(events.filter(e=>e.state==='child_started').length,2);}
  finally{abort.abort();await running;await f.clean();}
});
test('symlinked code entry escaping deployment is rejected before execution',async()=>{
  const f=await fixture(idle),abort=new AbortController(),events=[];const entry=join(f.c.codeRoot,'dist/src/cli.js');await rm(entry);await writeFile(join(f.root,'foreign.js'),'throw Error("do not execute")');await symlink(join(f.root,'foreign.js'),entry);
  const running=runBootstrap(f.c,{signal:abort.signal,inspect:async()=>({ok:true}),report:e=>events.push(e)});
  try{await until(()=>events.some(e=>e.state==='bootstrap_artifact_unavailable'));assert.equal(events.filter(e=>e.state==='child_started').length,0);}
  finally{abort.abort();await running;await f.clean();}
});
test('standalone CLI uses real findmnt, waits on missing mount and handles SIGTERM',async()=>{
  const f=await fixture(idle),path=join(f.root,'bootstrap.json');await writeFile(path,JSON.stringify(f.c),{mode:0o600});
  const child=spawn(process.execPath,[launcher],{env:{PATH:'/usr/bin:/bin',MB_UPDATER_BOOTSTRAP_CONFIG:path},stdio:['ignore','pipe','pipe']});
  const exited=once(child,'exit');let output='',errors='';child.stdout.on('data',b=>output+=b);child.stderr.on('data',b=>errors+=b);
  try{await until(()=>output.includes('bootstrap_mount_unavailable'));child.kill('SIGTERM');assert.deepEqual(await exited,[0,null]);assert.equal(errors,'');assert(!output.includes('child_started'));}
  finally{child.kill('SIGKILL');await f.clean();}
});
test('private runtime files cannot be redirected into the data volume',async()=>{
  const f=await fixture(idle),abort=new AbortController(),events=[];
  await rm(f.c.databaseFile);const target=join(f.c.mountPoint,'private.secret');await writeFile(target,'fixture',{mode:0o600});await symlink(target,f.c.databaseFile);
  const running=runBootstrap(f.c,{signal:abort.signal,inspect:async()=>({ok:true}),report:e=>events.push(e)});
  try{await until(()=>events.some(e=>e.state==='bootstrap_artifact_unavailable'));assert.equal(events.filter(e=>e.state==='child_started').length,0);}
  finally{abort.abort();await running;await f.clean();}
});
test('mount identity is rechecked after resolving artifacts before spawn',async()=>{
  const f=await fixture("throw Error('must not run');"),abort=new AbortController(),events=[];let probes=0;
  const running=runBootstrap(f.c,{signal:abort.signal,inspect:async()=>++probes===1?{ok:true}:{ok:false,code:'bootstrap_mount_identity'},report:e=>events.push(e)});
  try{await until(()=>events.some(e=>e.state==='bootstrap_mount_identity'));assert.equal(events.filter(e=>e.state==='child_started').length,0);}
  finally{abort.abort();await running;await f.clean();}
});
test('parent exit fences and terminates remaining descendants before considering restart',async()=>{
  const body="import {spawn} from 'node:child_process';import {writeFileSync} from 'node:fs';const sub=spawn(process.execPath,['-e',\"process.on('SIGTERM',()=>{});setInterval(()=>{},1000)\"],{stdio:'ignore'});writeFileSync('descendant',String(sub.pid));setTimeout(()=>process.exit(1),100);";
  const f=await fixture(body),abort=new AbortController(),events=[];f.c.maxStarts=1;let pid;
  const running=runBootstrap(f.c,{signal:abort.signal,inspect:async()=>({ok:true}),report:e=>events.push(e)});
  try{
    await until(async()=>{try{pid=Number(await readFile(join(f.c.codeRoot,'descendant'),'utf8'));return true;}catch{return false;}});
    await until(()=>events.some(e=>e.state==='bootstrap_restart_budget_exhausted'));assert.equal(await alive(pid),false);
  }finally{abort.abort();await running;await f.clean();}
});

test('standby launches only fixed read-only command with private binding and own runtime',async()=>{
  const f=await fixture("import {writeFileSync} from 'node:fs';writeFileSync('started',JSON.stringify({args:process.argv.slice(2),target:process.env.MB_UPDATER_TARGET_FILE,node:process.execPath}));"+idle);
  const targetFile=join(f.root,'target.json');await writeFile(targetFile,'{}',{mode:0o600});
  const nodeBinary=join(f.c.mountPoint,'node');
  await writeFile(nodeBinary,'#!/bin/sh\nexec '+JSON.stringify(process.execPath)+' "$@"\n',{mode:0o700});
  const c={...f.c,mode:'standby',targetFile,nodeBinary},abort=new AbortController();
  const running=runBootstrap(c,{signal:abort.signal,inspect:async()=>({ok:true}),report:()=>{}});
  try{
    let result;await until(async()=>{try{result=JSON.parse(await readFile(join(f.c.codeRoot,'started'),'utf8'));return true;}catch{return false;}});
    assert.deepEqual(result.args,['serve','--standby']);assert.equal(result.target,targetFile);
    for(const extra of [{mode:'anything'},{nodeBinary:process.execPath},{targetFile:join(c.mountPoint,'target.json')}])assert.throws(()=>validateConfig({...c,...extra}),/bootstrap_configuration/);
  }finally{abort.abort();await running;await f.clean();}
});
