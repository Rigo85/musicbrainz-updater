import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,writeFile,rm,readFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {pythonSignatureVerifier,musicbrainzSigner} from '../src/packet-signature.js';

test('signature subprocess protocol and cancellation',async t=>{
  const dir=await mkdtemp(join(tmpdir(),'mb-signature-node-')),script=join(dir,'verify.py');
  const verify=pythonSignatureVerifier('/usr/bin/python3',script),signal=new AbortController().signal;
  try{
    await t.test('valid bounded proof is returned',async()=>{
      await writeFile(script,`import json,sys\njson.load(sys.stdin)\nprint(json.dumps({'signer':'${musicbrainzSigner}','signatureSha256':'${'a'.repeat(64)}'}))\n`);
      assert.equal((await verify('fixture',Buffer.from('fixture'),signal)).signer,musicbrainzSigner);
    });
    await t.test('wrong fingerprint and malformed stdout fail closed',async()=>{
      for(const body of [`print('{"signer":"wrong","signatureSha256":"${'a'.repeat(64)}"}')`,`print('not json')`,`print('x'*9000)`]){
        await writeFile(script,body+'\n');await assert.rejects(verify('fixture',Buffer.from('fixture'),signal),/signature_invalid/);
      }
    });
    await t.test('missing executable is sanitized',async()=>{
      await assert.rejects(pythonSignatureVerifier(join(dir,'absent'),script)('fixture',Buffer.from('fixture'),signal),/signature_unavailable/);
    });
    await t.test('cancellation waits until owned verifier has exited',async()=>{
      const pidFile=join(dir,'pid');
      await writeFile(script,`import os,time\nopen(${JSON.stringify(pidFile)},'w').write(str(os.getpid()))\ntime.sleep(30)\n`);
      const abort=new AbortController(),promise=verify('fixture',Buffer.from('fixture'),abort.signal);
      const rejected=assert.rejects(promise,/cancelled/);
      let pid:number|undefined;
      for(let i=0;i<100;i++){try{pid=Number(await readFile(pidFile,'utf8'));break;}catch{await new Promise(r=>setTimeout(r,10));}}
      abort.abort();await rejected;assert(pid);assert.throws(()=>process.kill(pid,0),{code:'ESRCH'});
    });
  }finally{await rm(dir,{recursive:true,force:true});}
});
