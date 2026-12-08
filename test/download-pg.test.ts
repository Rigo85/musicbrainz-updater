import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile,mkdtemp,rm,writeFile} from 'node:fs/promises';
import {createHash,randomUUID} from 'node:crypto';
import {join,resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {createServer,type RequestListener} from 'node:http';
import pg from 'pg';
import {downloadPacket,retryAfter,type DownloadRequest} from '../src/downloader.js';
import {musicbrainzSigner,type SignatureVerifier} from '../src/packet-signature.js';
import {pythonValidator} from '../src/packet-validator.js';

test('retry-after parsing',()=>{
  assert.equal(retryAfter('120',0)?.getTime(),120000);
  assert.equal(retryAfter('Wed, 07 Dec 2022 10:00:00 GMT',0)?.toISOString(),'2022-12-07T10:00:00.000Z');
  assert.equal(retryAfter('bad',0),null);assert.equal(retryAfter('-3',Date.now()),null);
});

test('download, validation and durable retry budget on isolated PG16',async t=>{
  const path=process.env.MB_UPDATER_TEST_ADMIN_FILE;assert(path);
  const adminUrl=new URL((await readFile(path,'utf8')).trim());
  assert.equal(adminUrl.hostname,'127.0.0.1');assert.equal(adminUrl.port,'55448');assert.equal(adminUrl.pathname,'/postgres');assert.equal(adminUrl.search,'');
  const root=resolve(fileURLToPath(new URL('../../..',import.meta.url)));
  const python=join(root,'.runtime/python/bin/python');
  const {stdout:payload}=await promisify(execFile)(python,['-B','-c',"import sys;from integration_applicator import make_packet;sys.stdout.buffer.write(make_packet(101,[]))"],{cwd:join(root,'app/python'),encoding:'buffer'});
  let handler:RequestListener=(_req,res)=>{res.writeHead(200,{'Content-Length':payload.length});res.end(payload);};
  let requests=0;const server=createServer((req,res)=>{requests++;handler(req,res);});
  await new Promise<void>(r=>server.listen(0,'127.0.0.1',r));
  const address=server.address();assert(address&&typeof address!=='string');
  const transport=(_url:string,init:RequestInit)=>fetch(`http://127.0.0.1:${address.port}/`,init);
  const name='musicbrainz_updater_test_'+randomUUID().replaceAll('-','');
  const admin=new pg.Client({connectionString:adminUrl.href});await admin.connect();
  await admin.query(`CREATE DATABASE ${name}`);const url=new URL(adminUrl);url.pathname='/'+name;
  const db=new pg.Client({connectionString:url.href});await db.connect();
  const directory=await mkdtemp(join(root,'.runtime/download-test-'));
  const validate=pythonValidator(python,join(root,'app/python/validate_packet_cli.py'));
  const base:DownloadRequest={schema:31,sequence:101,directory,token:'FAKE_TEST_TOKEN_123',validate,maxBytes:64000,reserveBytes:0,timeoutMs:3000};
  const row=async(seq=101)=>(await db.query('SELECT * FROM musicbrainz_updater.packages WHERE sequence=$1',[seq])).rows[0];
  try {
    for(const file of ['0001-coordinator.sql','0002-packets.sql','0007-packet-signatures.sql'])await db.query(await readFile(join(root,'app/database',file),'utf8'));
    await db.query('UPDATE musicbrainz_updater.control SET paused=false');
    await t.test('validated packet persisted and reused without network',async()=>{
      const result=await downloadPacket(db,base,transport);assert.equal(result.state,'downloaded');assert(result.file);
      assert.deepEqual(await readFile(join(directory,result.file)),payload);
      const before=requests;await downloadPacket(db,base,transport);assert.equal(requests,before);
      assert.equal((await row()).attempts,1);assert.equal((await row()).partial_name,null);
    });
    await t.test('four failed attempts stay blocked across calls',async()=>{
      handler=(_q,res)=>{res.writeHead(503);res.end('unavailable');};
      for(let n=1;n<=4;n++){
        await assert.rejects(downloadPacket(db,{...base,sequence:102},transport),/http_503/);
        assert.equal((await row(102)).attempts,n);
        if(n<4){const before=requests;assert.equal((await downloadPacket(db,{...base,sequence:102},transport)).state,'waiting');assert.equal(requests,before);await db.query("UPDATE musicbrainz_updater.packages SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE sequence=102");}
      }
      assert.equal((await downloadPacket(db,{...base,sequence:102},transport)).state,'blocked');
    });
    await t.test('429 respects retry-after without sleeping or consuming another attempt',async()=>{
      handler=(_q,res)=>{res.writeHead(429,{'Retry-After':'120'});res.end();};
      await assert.rejects(downloadPacket(db,{...base,sequence:103},transport),/http_429/);
      assert((await row(103)).next_attempt_at.getTime()>Date.now()+110000);
      assert.equal((await downloadPacket(db,{...base,sequence:103},transport)).state,'waiting');
    });
    await t.test('authorization failure and redirects never retry or follow',async()=>{
      for(const [seq,status] of [[104,403],[105,302]] as const){
        handler=(_q,res)=>{res.writeHead(status,{Location:'https://should-never-be-requested.invalid/'});res.end();};
        await assert.rejects(downloadPacket(db,{...base,sequence:seq},transport),new RegExp('http_'+status));
        assert.equal((await row(seq)).state,'blocked');assert.equal((await row(seq)).attempts,1);
      }
    });
    await t.test('HTML 200 and excessive body cannot become cached packet',async()=>{
      handler=(_q,res)=>res.end('<html>challenge</html>');
      await assert.rejects(downloadPacket(db,{...base,sequence:106},transport),/invalid_packet/);
      handler=(_q,res)=>res.end(payload);
      await assert.rejects(downloadPacket(db,{...base,sequence:107,maxBytes:10},transport),/content_length_limit|body_size_limit/);
      for(const seq of [106,107])assert.equal((await row(seq)).file_name,null);
    });
    await t.test('timeout and truncated stream are retryable and leave no manifest',async()=>{
      handler=(_q,_res)=>{};
      await assert.rejects(downloadPacket(db,{...base,sequence:108,timeoutMs:30},transport),/timeout/);
      assert.equal((await row(108)).state,'waiting');
      handler=(_q,res)=>{res.writeHead(200,{'Content-Length':payload.length});res.write(payload.subarray(0,20));setTimeout(()=>res.destroy(),10);};
      await assert.rejects(downloadPacket(db,{...base,sequence:109},transport),/network|incomplete_body/);
      assert.equal((await row(109)).state,'waiting');assert.equal((await row(109)).file_name,null);
    });
    await t.test('caller cancellation is not retried and secret is absent from errors',async()=>{
      handler=(_q,_res)=>{};const abort=new AbortController();const timer=setTimeout(()=>abort.abort(),30);
      try {await assert.rejects(downloadPacket(db,{...base,sequence:110,signal:abort.signal},transport),e=>{
        assert(!String(e).includes(base.token));return /cancelled/.test(String(e));
      });}finally{clearTimeout(timer);}
      assert.equal((await row(110)).state,'blocked');
    });
    await t.test('cache corruption is reported, never silently reused',async()=>{
      const old=await row();await writeFile(join(directory,old.file_name),'corruption');
      await assert.rejects(downloadPacket(db,base,transport),/cache_hash_mismatch/);
      assert.equal((await row()).state,'blocked');
    });
    await t.test('crashed partial download is cleaned under lock before recovery',async()=>{
      const partial='31-111-00000000-0000-4000-8000-000000000000.part';await writeFile(join(directory,partial),'old');
      await db.query("INSERT INTO musicbrainz_updater.packages(schema_sequence,sequence,state,attempts,partial_name) VALUES(31,111,'transferring',1,$1)",[partial]);
      const {stdout:recovered}=await promisify(execFile)(python,['-B','-c',"import sys;from integration_applicator import make_packet;sys.stdout.buffer.write(make_packet(111,[]))"],{cwd:join(root,'app/python'),encoding:'buffer'});
      handler=(_q,res)=>res.end(recovered);
      assert.equal((await downloadPacket(db,{...base,sequence:111},transport)).state,'downloaded');
      assert.equal((await row(111)).attempts,2);await assert.rejects(readFile(join(directory,partial)));
    });
    // State-machine fixtures; cryptography itself is exercised with real gpgv
    // in test_packet_signature.py and the real upstream packet probe.
    const signature=Buffer.from('signed fixture');
    const verifySignature:SignatureVerifier=async(_path,bytes)=>{
      if(!bytes.equals(signature))throw Error('signature_invalid');
      return {signer:musicbrainzSigner,signatureSha256:createHash('sha256').update(bytes).digest('hex')};
    };
    const signedBase={...base,sequence:114,verifySignature};
    const signedPayload=(await promisify(execFile)(python,['-B','-c',"import sys;from integration_applicator import make_packet;sys.stdout.buffer.write(make_packet(114,[]))"],{cwd:join(root,'app/python'),encoding:'buffer'})).stdout;
    let signedRequests=0;
    const signedTransport=async(url:string)=>{signedRequests++;return new Response(url.includes('.asc?')?signature:signedPayload);};
    await t.test('signed packet and proof persist atomically and cache is reverified',async()=>{
      const result=await downloadPacket(db,signedBase,signedTransport);assert.equal(result.state,'downloaded');
      assert.equal(signedRequests,2);assert.equal((await row(114)).signer,musicbrainzSigner);
      assert.deepEqual((await row(114)).signature,signature);
      await downloadPacket(db,signedBase,signedTransport);assert.equal(signedRequests,2);
      assert.equal((await row(114)).attempts,1);
    });
    await t.test('tampered cached signature is blocked without network',async()=>{
      await db.query("UPDATE musicbrainz_updater.packages SET signature=$1 WHERE sequence=114",[Buffer.from('tampered')]);
      await assert.rejects(downloadPacket(db,signedBase,signedTransport),/signature_invalid/);
      assert.equal((await row(114)).state,'blocked');assert.equal(signedRequests,2);
    });
    await t.test('legacy unsigned cache cannot bypass verification',async()=>{
      await assert.rejects(downloadPacket(db,{...base,sequence:111,verifySignature},signedTransport),/signature_missing/);
      assert.equal((await row(111)).state,'blocked');assert.equal(signedRequests,2);
    });
    await t.test('invalid, absent, oversized and redirected signature never publish manifest',async()=>{
      for(const [seq,reply,code] of [
        [115,()=>new Response('invalid'),'signature_invalid'],
        [116,()=>new Response('',{status:404}),'signature_http_404'],
        [117,()=>new Response(Buffer.alloc(65537)),'signature_size_limit'],
        [118,()=>new Response('',{status:302,headers:{location:'https://example.invalid/'}}),'signature_http_302'],
      ] as const){
        await assert.rejects(downloadPacket(db,{...signedBase,sequence:seq},async(url,init)=>{
          assert.equal(init.redirect,'manual');return url.includes('.asc?')?reply():new Response(signedPayload);
        }),new RegExp(code));
        const value=await row(seq);assert.equal(value.state,'blocked');assert.equal(value.file_name,null);assert.equal(value.signature,null);assert.equal(value.attempts,1);
      }
    });
    await t.test('signature transient failures share the four-attempt durable budget',async()=>{
      const request={...signedBase,sequence:119};
      const transport=async(url:string)=>url.includes('.asc?')?new Response('',{status:503,headers:{'Retry-After':'120'}}):new Response(signedPayload);
      for(let i=1;i<=4;i++){
        await assert.rejects(downloadPacket(db,request,transport),/signature_http_503/);
        const value=await row(119);assert.equal(value.attempts,i);assert.equal(value.file_name,null);
        if(i<4){assert.equal(value.state,'waiting');assert(value.next_attempt_at.getTime()>Date.now()+110000);
          await db.query("UPDATE musicbrainz_updater.packages SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE sequence=119");}
      }
      assert.equal((await row(119)).state,'blocked');
    });
    await t.test('pause and disk reserve avoid network',async()=>{
      const before=requests;
      assert.equal((await downloadPacket(db,{...base,sequence:112,reserveBytes:Number.MAX_SAFE_INTEGER},transport)).state,'insufficient_space');
      await db.query('UPDATE musicbrainz_updater.control SET paused=true');
      assert.equal((await downloadPacket(db,{...base,sequence:113},transport)).state,'paused');assert.equal(requests,before);
    });
  } finally {
    server.closeAllConnections();await new Promise<void>((r,e)=>server.close(err=>err?e(err):r()));
    await db.end();await admin.query(`DROP DATABASE ${name}`);await admin.end();await rm(directory,{recursive:true,force:true});
  }
});
