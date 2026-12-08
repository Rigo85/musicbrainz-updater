/** Standalone SSD launcher. Only Node built-ins: no imports from the data volume. */
import {open,realpath,stat} from 'node:fs/promises';
import {constants} from 'node:fs';
import {isAbsolute,normalize,resolve,join,relative} from 'node:path';
import {spawn,execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {fileURLToPath} from 'node:url';
import {setTimeout as sleep} from 'node:timers/promises';

export class BootstrapError extends Error {constructor(code){super(code);this.code=code;}}
const fail=code=>{throw new BootstrapError(code);};
export const inside=(path,root)=>{const r=relative(root,path);return r===''||(!r.startsWith('../')&&r!=='..'&&!isAbsolute(r));};
export function validateConfig(c){
  if(!c||typeof c!=='object'||Object.keys(c).some(k=>!['mountPoint','uuid','fsType','codeRoot','databaseFile','runtimeConfig','pollMs','graceMs','maxStarts','mode','nodeBinary','targetFile'].includes(k)))fail('bootstrap_configuration');
  for(const k of ['mountPoint','codeRoot','databaseFile','runtimeConfig'])if(typeof c[k]!=='string'||!isAbsolute(c[k])||normalize(c[k])!==c[k]||c[k].includes('\0'))fail('bootstrap_configuration');
  if(c.mountPoint==='/'||!inside(c.codeRoot,c.mountPoint)||c.codeRoot===c.mountPoint||inside(c.databaseFile,c.mountPoint)||inside(c.runtimeConfig,c.mountPoint)||
    typeof c.uuid!=='string'||!/^[A-Za-z0-9-]{4,64}$/.test(c.uuid)||typeof c.fsType!=='string'||!/^[a-zA-Z0-9_.-]{1,32}$/.test(c.fsType))fail('bootstrap_configuration');
  const value={pollMs:60000,graceMs:40000,maxStarts:4,mode:'replicate',...c};
  if(!['replicate','standby'].includes(value.mode))fail('bootstrap_configuration');
  if(c.nodeBinary!==undefined&&(typeof c.nodeBinary!=='string'||!isAbsolute(c.nodeBinary)||normalize(c.nodeBinary)!==c.nodeBinary||!inside(c.nodeBinary,c.mountPoint)))fail('bootstrap_configuration');
  if(c.targetFile!==undefined&&(typeof c.targetFile!=='string'||!isAbsolute(c.targetFile)||normalize(c.targetFile)!==c.targetFile||inside(c.targetFile,c.mountPoint)))fail('bootstrap_configuration');
  if(value.mode==='standby'&&!c.targetFile)fail('bootstrap_configuration');
  if(!Number.isInteger(value.pollMs)||value.pollMs<100||value.pollMs>300000||!Number.isInteger(value.graceMs)||value.graceMs<100||value.graceMs>45000||!Number.isInteger(value.maxStarts)||value.maxStarts<1||value.maxStarts>10)fail('bootstrap_configuration');
  return value;
}
export async function readConfig(path){
  const fd=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW);
  try{
    const s=await fd.stat();if(!s.isFile()||s.size>16384||s.uid!==process.getuid()||(s.mode&0o077)!==0)fail('bootstrap_private_config');
    return validateConfig(JSON.parse(await fd.readFile('utf8')));
  }finally{await fd.close();}
}
export function verifyMount(c,raw){
  const rows=raw?.filesystems;
  if(!Array.isArray(rows)||rows.length!==1)return {ok:false,code:'bootstrap_mount_missing'};
  const m=rows[0];
  if(m.target!==c.mountPoint||typeof m.uuid!=='string'||m.uuid.toLowerCase()!==c.uuid.toLowerCase()||m.fstype!==c.fsType)return {ok:false,code:'bootstrap_mount_identity'};
  return {ok:true};
}
export async function inspectMount(c){
  try{
    const {stdout}=await promisify(execFile)('/usr/bin/findmnt',['--json','--mountpoint',c.mountPoint,'--output','TARGET,SOURCE,FSTYPE,UUID,MAJ:MIN'],
      {timeout:5000,maxBuffer:16384,env:{PATH:'/usr/bin:/bin',LANG:'C'}});
    return verifyMount(c,JSON.parse(stdout));
  }catch{return {ok:false,code:'bootstrap_mount_unavailable'};}
}
async function artifacts(c){
  for(const path of [c.databaseFile,c.runtimeConfig,...(c.targetFile?[c.targetFile]:[])]){
    if(inside(await realpath(path),c.mountPoint))fail('bootstrap_private_config');
    const fd=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW);
    try{const s=await fd.stat();if(!s.isFile()||s.uid!==process.getuid()||(s.mode&0o077)!==0)fail('bootstrap_private_config');}
    finally{await fd.close();}
  }
  const root=await realpath(c.codeRoot),entry=join(root,'dist/src/cli.js');
  if(root!==c.codeRoot||await realpath(entry)!==entry||!inside(entry,root)||!(await stat(entry)).isFile())fail('bootstrap_artifact');
  if(c.nodeBinary&&(await realpath(c.nodeBinary)!==c.nodeBinary||!(await stat(c.nodeBinary)).isFile()||!((await stat(c.nodeBinary)).mode&0o111)))fail('bootstrap_artifact');
  return entry;
}
const groupAlive=pid=>{try{process.kill(-pid,0);return true;}catch(e){if(e.code==='ESRCH')return false;throw e;}};
const signalGroup=(pid,signal)=>{try{process.kill(-pid,signal);}catch(e){if(e.code!=='ESRCH')throw e;}};
/** Signals only the process group created by this launcher. No PM2 global action. */
async function stopChild(child,graceMs){
  if(!child.pid)return;
  signalGroup(child.pid,'SIGTERM');
  const deadline=Date.now()+graceMs;
  while(Date.now()<deadline&&groupAlive(child.pid))await sleep(25);
  if(groupAlive(child.pid))signalGroup(child.pid,'SIGKILL');
  // The exit promise is installed before any signal and can already be settled.
  await child.exited;
}
export async function runBootstrap(config,{signal,inspect=inspectMount,report=event=>process.stdout.write(JSON.stringify(event)+'\n')}={}){
  const c=validateConfig(config);if(!signal)fail('bootstrap_signal_required');
  const node=await realpath(process.execPath),self=await realpath(fileURLToPath(import.meta.url));
  if(inside(node,c.mountPoint)||inside(self,c.mountPoint))fail('bootstrap_must_be_outside_mount');
  let child,starts=0,last='',nextStart=0;
  const state=code=>{if(code!==last){last=code;report({event:'bootstrap',state:code,starts});}};
  try{
    while(!signal.aborted){
      const mount=await inspect(c);
      if(signal.aborted)break;
      if(!mount.ok){
        if(child){state('stopping_volume_unavailable');await stopChild(child,c.graceMs);child=undefined;}
        state(mount.code);
      }else if(child?.done){
        // A parent can exit while its Python descendant is still applying.
        await stopChild(child,c.graceMs);child=undefined;nextStart=Date.now()+c.pollMs;state('child_exited');
      }else if(!child&&starts>=c.maxStarts){state('bootstrap_restart_budget_exhausted');}
      else if(!child&&Date.now()>=nextStart){
        let entry;
        try{entry=await artifacts(c);}catch{state('bootstrap_artifact_unavailable');}
        if(entry&&!signal.aborted){
          // Verify the mount again after resolving artifacts, before executing any code.
          const again=await inspect(c);
          if(!again.ok){state(again.code);}
          else if(!signal.aborted){
            starts++;
            const proc=spawn(c.nodeBinary??node,[entry,'serve',c.mode==='standby'?'--standby':'--replicate'],{cwd:c.codeRoot,detached:true,stdio:['ignore','inherit','inherit'],
              env:{PATH:'/usr/bin:/bin',LANG:'C.UTF-8',MB_UPDATER_DATABASE_URL_FILE:c.databaseFile,MB_UPDATER_LAB_CONFIG_FILE:c.runtimeConfig,...(c.targetFile?{MB_UPDATER_TARGET_FILE:c.targetFile}:{})}});
            proc.done=false;proc.exited=new Promise(resolve=>{proc.once('exit',()=>{proc.done=true;resolve();});proc.once('error',()=>{proc.done=true;resolve();});});
            child=proc;state('child_started');
          }
        }
      }
      try{await sleep(c.pollMs,undefined,{signal});}catch(e){if(!signal.aborted)throw e;}
    }
  }finally{if(child){state('stopping');await stopChild(child,c.graceMs);}state('stopped');}
}
async function main(){
  const path=process.env.MB_UPDATER_BOOTSTRAP_CONFIG;
  if(!path)fail('bootstrap_configuration');
  const c=await readConfig(path);
  if(inside(await realpath(path),c.mountPoint))fail('bootstrap_must_be_outside_mount');
  const abort=new AbortController(),stop=()=>abort.abort();process.once('SIGTERM',stop);process.once('SIGINT',stop);
  try{await runBootstrap(c,{signal:abort.signal});}finally{process.removeListener('SIGTERM',stop);process.removeListener('SIGINT',stop);}
}
if(process.argv[1]&&resolve(process.argv[1])===fileURLToPath(import.meta.url))main().catch(error=>{
  const code=error instanceof BootstrapError?error.code:'bootstrap_start_failed';
  process.stderr.write(JSON.stringify({event:'bootstrap',state:code})+'\n');process.exitCode=78;
});
