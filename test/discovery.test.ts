import test from 'node:test';
import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {discoverTarget,DiscoveryProblem} from '../src/discovery.js';
const signal=()=>new AbortController().signal;
const json=(value:unknown)=>new Response(JSON.stringify(value),{headers:{'Content-Type':'application/json'}});
test('discovery accepts real packet format and fixes the endpoint without redirects',async()=>{
  for(const packet of ['replication-191078.tar.bz2','replication-191078-v2.tar.bz2']){
    const result=await discoverTarget('TEST_SECRET',signal(),async(url,init)=>{
      assert.equal(new URL(url).origin,'https://metabrainz.org');assert.equal(new URL(url).pathname,'/api/musicbrainz/replication-info');
      assert.equal(init.redirect,'manual');return json({last_packet:packet});
    });
    assert.equal(result.sequence,191078);assert.match(result.responseHash,/^[a-f0-9]{64}$/);assert(!JSON.stringify(result).includes('TEST_SECRET'));
  }
});
test('invalid JSON, HTML, names and overflow never become a valid target',async()=>{
  for(const response of [new Response('<html>',{headers:{'content-type':'text/html'}}),new Response('{',{headers:{'content-type':'application/json'}}),
    ...[null,{}, {last_packet:'https://evil/replication-101.tar.bz2'}, {last_packet:'replication-9007199254740992.tar.bz2'}, {last_packet:'replication-0.tar.bz2'}].map(json)]){
    await assert.rejects(discoverTarget('TEST',signal(),async()=>response),(e:unknown)=>e instanceof DiscoveryProblem&&!e.retryable);
  }
});
test('bounded body and complete length required',async()=>{
  await assert.rejects(discoverTarget('TEST',signal(),async()=>new Response(' '.repeat(16385),{headers:{'content-type':'application/json'}})),/discovery_size_limit/);
  await assert.rejects(discoverTarget('TEST',signal(),async()=>new Response('{}',{headers:{'content-type':'application/json','content-length':'8'}})),/discovery_incomplete/);
});
test('only recoverable statuses retry and Retry-After is preserved',async()=>{
  for(const status of [302,400,401,403,404,408,425,429,500,503]){
    await assert.rejects(discoverTarget('TEST',signal(),async()=>new Response('',{status,headers:{'Retry-After':'120'}})),(e:unknown)=>{
      assert(e instanceof DiscoveryProblem);assert.equal(e.retryable,[408,425,429,500,503].includes(status));assert(e.retryAt!.getTime()>Date.now()+110000);return true;
    });
  }
});
test('network errors redact secret URLs',async()=>{
  await assert.rejects(discoverTarget('TEST_SECRET',signal(),async()=>{throw Error('https://private?token=TEST_SECRET');}), (e:unknown)=>{
    assert(e instanceof DiscoveryProblem);assert.equal(e.code,'discovery_network');assert(e.retryable);assert(!String(e).includes('TEST_SECRET'));return true;
  });
});
test('real HTTP timeout and cancellation settle without a retry loop',async()=>{
  const server=createServer((_q,res)=>{res.writeHead(200,{'content-type':'application/json'});res.write('{');});
  await new Promise<void>(r=>server.listen(0,'127.0.0.1',r));
  const port=(server.address() as {port:number}).port;let requests=0;
  const transport=async(_url:string,init:RequestInit)=>{requests++;return fetch(`http://127.0.0.1:${port}`,init);};
  try {
    await assert.rejects(discoverTarget('TEST',signal(),transport,100),/discovery_timeout/);
    const abort=new AbortController(),timer=setTimeout(()=>abort.abort(),100);
    try{await assert.rejects(discoverTarget('TEST',abort.signal,transport,1000),/discovery_cancelled/);}finally{clearTimeout(timer);}
    assert.equal(requests,2);
  }finally{server.closeAllConnections();await new Promise<void>(r=>server.close(()=>r()));}
});
