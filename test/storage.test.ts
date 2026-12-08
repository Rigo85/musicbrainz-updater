import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,rm,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {watchStorage,type StoragePolicy} from '../src/resource-guard.js';
const root=resolve(fileURLToPath(new URL('../../..',import.meta.url))),python=join(root,'.runtime/python/bin/python');
const fixture=async(path:string)=>JSON.parse((await promisify(execFile)(python,['-B','-c','import json,sys;from storage_fixture import test_policy;print(json.dumps(test_policy(sys.argv[1])))',path],{cwd:join(root,'app/python')})).stdout) as StoragePolicy;
test('real guard watcher starts, detects WAL growth, latches and closes',async()=>{
  const tmp=await mkdtemp(join(tmpdir(),'mb-watch-'));let watch:Awaited<ReturnType<typeof watchStorage>>|undefined;
  try{
    const policy=await fixture(tmp);watch=await watchStorage(python,policy,new AbortController().signal);watch.check();
    await writeFile(join(tmp,'test-wal','segment'),Buffer.alloc(policy.walMaxBytes));
    await new Promise<void>((resolve,reject)=>{const timeout=setTimeout(()=>reject(Error('no_guard_abort')),3000);watch!.signal.addEventListener('abort',()=>{clearTimeout(timeout);resolve();},{once:true});if(watch!.signal.aborted){clearTimeout(timeout);resolve();}});
    assert.throws(()=>watch!.check(),/guard_wal_size/);
  }finally{await watch?.close();await rm(tmp,{recursive:true,force:true});}
});
test('preflight rejects incorrect mount before returning a running watcher',async()=>{
  const tmp=await mkdtemp(join(tmpdir(),'mb-watch-'));
  try{const policy=await fixture(tmp);policy.filesystems[0]!.device='999:999';await assert.rejects(watchStorage(python,policy,new AbortController().signal),/guard_mount/);}
  finally{await rm(tmp,{recursive:true,force:true});}
});
test('external cancellation and missing executable close without leaking a child',async()=>{
  const tmp=await mkdtemp(join(tmpdir(),'mb-watch-'));let watch:Awaited<ReturnType<typeof watchStorage>>|undefined;
  try{
    const policy=await fixture(tmp),abort=new AbortController();watch=await watchStorage(python,policy,abort.signal);abort.abort();
    assert.throws(()=>watch!.check(),/guard_cancelled/);await watch.close();watch=undefined;
    await assert.rejects(watchStorage('/does-not-exist/python',policy,new AbortController().signal),/guard_unavailable/);
  }finally{await watch?.close();await rm(tmp,{recursive:true,force:true});}
});
