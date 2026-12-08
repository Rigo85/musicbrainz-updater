import type {StoragePolicy} from './resource-guard.js';
import {spawn} from 'node:child_process';

export interface ApplyRequest {
  databaseFile:string;batch:string;schema:number;initial:number;target:number;
  scope:string[];cache:string;upstream:string;storage?:StoragePolicy;requireSignatures?:boolean;requireMirrorScope?:boolean;
}
export class ChildProblem extends Error {
  constructor(readonly code:string){super(code);}
}
const known=new Set(['target_configuration','target_private_file','target_connection','target_server','target_schema','target_replication_disabled','mirror_scope_missing','mirror_scope_invalid','mirror_scope_changed','mirror_scope_trigger_changed','mirror_scope_function_changed','mirror_scope_not_empty','signature_missing','signature_invalid','signature_keyring','signature_timeout','signature_unavailable','signature_packet','guard_configuration','guard_mount','guard_path','guard_unreadable','guard_free_space','guard_wal_size','guard_wal_layout','writer_busy','paused','cancelled','invalid_scope','checkpoint_scope_required',
  'invalid_batch_range','incomplete_downloads','invalid_checkpoint','checkpoint_not_applied',
  'checkpoint_not_next','unexpected_rowcount','upstream_pin_mismatch','receipt_checkpoint_mismatch',
  'invalid_profile','unknown_batch','missing_package','invalid_packet_path','invalid_packet_file',
  'packet_changed','packet_hash_mismatch','unknown_staged_table','unknown_staged_column',
  'invalid_staged_operation','invalid_staged_values','missing_old_key','missing_new_values',
  'batch_checkpoint_mismatch','mutation_outside_scope','invalid_private_file','invalid_request',
  'lab_target_required','lab_server_required','cycle_request_mismatch','application_failed']);
export function safeChildCode(code:unknown):string {
  return typeof code==='string'&&(known.has(code)||/^sql_[0-9A-Z]{5}$/.test(code))?code:'child_protocol';
}
export interface ChildOptions {signal:AbortSignal;timeoutMs?:number;graceMs?:number}
/** Completion means the child closed, including after cancellation. SQL is the
 * authority; stdout is only a bounded, sanitized diagnostic channel. */
export async function applyChild(python:string,script:string,request:ApplyRequest,options:ChildOptions):Promise<void> {
  options.signal.throwIfAborted();
  const timeout=options.timeoutMs,grace=options.graceMs??35000;
  if(timeout!==undefined&&(!Number.isSafeInteger(timeout)||timeout<1)||!Number.isSafeInteger(grace)||grace<1)throw new ChildProblem('invalid_request');
  const input=JSON.stringify(request);if(Buffer.byteLength(input)>65536)throw new ChildProblem('invalid_request');
  return new Promise<void>((resolve,reject)=>{
    const child=spawn(python,['-E','-s','-B',script],{stdio:['pipe','pipe','pipe'],
      env:{PATH:process.env.PATH??'/usr/bin:/bin',LANG:'C.UTF-8',...(process.env.MB_UPDATER_TARGET_FILE?{MB_UPDATER_TARGET_FILE:process.env.MB_UPDATER_TARGET_FILE}:{})}});
    let output='',bytes=0,stopping:string|undefined,killTimer:NodeJS.Timeout|undefined,spawnFailed=false;
    const stop=(code:string)=>{
      if(stopping)return;
      stopping=code;child.kill('SIGTERM');
      killTimer=setTimeout(()=>{child.kill('SIGKILL');},grace);
    };
    const cancel=()=>stop('cancelled');
    // Valid work may span many packets. Bound network/SQL operations, not batch age.
    // An explicit deadline remains available for controlled callers and tests.
    const timer=timeout===undefined?undefined:setTimeout(()=>stop('child_timeout'),timeout);
    options.signal.addEventListener('abort',cancel,{once:true});
    if(options.signal.aborted)cancel();
    child.on('error',()=>{spawnFailed=true;});
    child.stdin.on('error',()=>{}); // Early exit is classified on close, never raw EPIPE.
    child.stdout.on('data',(chunk:Buffer)=>{bytes+=chunk.length;if(bytes>8192)stop('child_output_limit');else output+=chunk.toString('utf8');});
    child.stderr.on('data',()=>{}); // Drain; never expose upstream tracebacks/credentials.
    child.once('close',(code,signal)=>{
      clearTimeout(timer);if(killTimer)clearTimeout(killTimer);
      options.signal.removeEventListener('abort',cancel);
      if(stopping){reject(new ChildProblem(stopping));return;}
      if(spawnFailed){reject(new ChildProblem('child_start_failed'));return;}
      if(signal){reject(new ChildProblem('child_interrupted'));return;}
      try {
        const value=JSON.parse(output);
        if(code===0&&value?.ok===true&&value.result?.published===false&&
          ['applied','already_applied'].includes(value.result.state)&&value.result.sequence===request.target){resolve();return;}
        if(code===1&&value?.ok===false)throw new ChildProblem(safeChildCode(value.code));
      } catch(error){if(error instanceof ChildProblem){reject(error);return;}}
      reject(new ChildProblem('child_protocol'));
    });
    child.stdin.end(input);
  });
}
