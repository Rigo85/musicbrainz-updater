import {spawn} from 'node:child_process';
import {fileURLToPath} from 'node:url';
export interface StoragePolicy {
  filesystems:Array<{name:'cache'|'database'|'wal';path:string;mountPoint:string;device?:string;uuid?:string;fsType:string;source?:string;minFreeBytes:number}>;
  walMaxBytes:number;intervalMs:number;
}
const codes=new Set(['guard_configuration','guard_mount','guard_path','guard_unreadable','guard_free_space','guard_wal_size','guard_wal_layout']);
export class StorageProblem extends Error {constructor(readonly code:string){super(code);}}
export interface StorageWatch {signal:AbortSignal;check():void;close():Promise<void>}
/** Watchdog is read-only, no shell or credentials. A missing heartbeat fails closed. */
export async function watchStorage(python:string,policy:StoragePolicy,parent:AbortSignal):Promise<StorageWatch>{
  parent.throwIfAborted();
  const input=JSON.stringify(policy);if(Buffer.byteLength(input)>16384)throw new StorageProblem('guard_configuration');
  const controller=new AbortController();let reason:StorageProblem|undefined,closing=false,ready=false,pending='',timer:NodeJS.Timeout;
  let resolveReady!:()=>void,rejectReady!:(e:Error)=>void;
  const initial=new Promise<void>((yes,no)=>{resolveReady=yes;rejectReady=no;});
  const child=spawn(python,['-E','-s','-B',fileURLToPath(new URL('../../python/resource_guard_cli.py',import.meta.url))],
    {stdio:['pipe','pipe','pipe'],env:{PATH:process.env.PATH??'/usr/bin:/bin',LANG:'C.UTF-8'}});
  const closed=new Promise<void>(resolve=>child.once('close',()=>resolve()));
  const fail=(code:string)=>{if(reason||closing)return;reason=new StorageProblem(code);controller.abort(reason);rejectReady(reason);child.kill('SIGTERM');};
  const heartbeat=()=>{clearTimeout(timer);timer=setTimeout(()=>fail('guard_unresponsive'),10000);};heartbeat();
  const cancel=()=>fail('guard_cancelled');parent.addEventListener('abort',cancel,{once:true});if(parent.aborted)cancel();
  child.stdin.on('error',()=>{});child.stderr.on('data',()=>{});
  child.on('error',()=>fail('guard_unavailable'));
  child.stdout.on('data',(chunk:Buffer)=>{
    if(closing||reason)return;pending+=chunk.toString('utf8');if(Buffer.byteLength(pending)>16384){fail('guard_protocol');return;}
    for(;;){const end=pending.indexOf('\n');if(end<0)break;const line=pending.slice(0,end);pending=pending.slice(end+1);
      try{const value=JSON.parse(line);if(value.ok===false&&codes.has(value.code)){fail(value.code);return;}
        if(value.ok!==true||!value.snapshot||!Array.isArray(value.snapshot.filesystems)||value.snapshot.filesystems.length!==3||!Number.isSafeInteger(value.snapshot.walBytes))throw Error();
        heartbeat();if(!ready){ready=true;resolveReady();}
      }catch{fail('guard_protocol');}
    }
  });
  child.once('close',()=>{if(!closing)fail('guard_unavailable');});
  child.stdin.end(input);
  const close=async()=>{closing=true;clearTimeout(timer);parent.removeEventListener('abort',cancel);child.kill('SIGTERM');
    const kill=setTimeout(()=>child.kill('SIGKILL'),1000);try{await closed;}finally{clearTimeout(kill);}};
  try{await initial;}catch(error){await close();throw error;}
  return {signal:controller.signal,check(){if(reason)throw reason;},close};
}
