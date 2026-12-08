import {createHash} from 'node:crypto';
import {retryAfter,type Transport} from './downloader.js';

export interface RemoteTarget {
  sequence:number;lastPacket:string;responseHash:string;observedAt:string;latencyMs:number;
}
export class DiscoveryProblem extends Error {
  constructor(readonly code:string,readonly retryable=false,readonly retryAt:Date|null=null){super(code);}
}
/** One bounded attempt; retry budget and Retry-After belong to the durable caller.
 * replication-info advertises only a sequence, not a schema or a signature. */
export async function discoverTarget(token:string,signal:AbortSignal,transport:Transport=fetch,timeoutMs=20000):Promise<RemoteTarget>{
  if(!/^[A-Za-z0-9_-]{1,200}$/.test(token)||!Number.isSafeInteger(timeoutMs)||timeoutMs<1)throw new DiscoveryProblem('discovery_configuration');
  signal.throwIfAborted();const started=Date.now(),timeout=AbortSignal.timeout(timeoutMs),combined=AbortSignal.any([signal,timeout]);
  let reader:ReadableStreamDefaultReader<Uint8Array>|undefined;
  try {
    const url=new URL('https://metabrainz.org/api/musicbrainz/replication-info');url.searchParams.set('token',token);
    const response=await transport(url.href,{signal:combined,redirect:'manual',headers:{Accept:'application/json','User-Agent':'MusicBrainz-Updater/0.1 (personal mirror)'}});
    if(response.status!==200){await response.body?.cancel();throw new DiscoveryProblem(`discovery_http_${response.status}`,
      [408,425,429].includes(response.status)||response.status>=500&&response.status<=599,retryAfter(response.headers.get('retry-after')));}
    if(!/^application\/json(?:\s*;|$)/i.test(response.headers.get('content-type')??'')){await response.body?.cancel();throw new DiscoveryProblem('discovery_content_type');}
    const length=response.headers.get('content-length');
    if(length!==null&&(!/^\d+$/.test(length)||Number(length)>16384)){await response.body?.cancel();throw new DiscoveryProblem('discovery_size_limit');}
    reader=response.body?.getReader();if(!reader)throw new DiscoveryProblem('discovery_empty');
    const chunks:Uint8Array[]=[];let size=0;
    for(;;){const item=await reader.read();combined.throwIfAborted();if(item.done)break;
      size+=item.value.length;if(size>16384)throw new DiscoveryProblem('discovery_size_limit');chunks.push(item.value);}
    if(length!==null&&size!==Number(length))throw new DiscoveryProblem('discovery_incomplete',true);
    const body=Buffer.concat(chunks);let value:unknown;
    try{value=JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(body));}catch{throw new DiscoveryProblem('discovery_invalid_json');}
    const packet=(value as {last_packet?:unknown}|null)?.last_packet;
    const match=typeof packet==='string'?/^replication-([1-9]\d*)(?:-v2)?\.tar\.bz2$/.exec(packet):null;
    const sequence=Number(match?.[1]);
    if(!match||!Number.isSafeInteger(sequence)||sequence<1)throw new DiscoveryProblem('discovery_invalid_sequence');
    return {sequence,lastPacket:packet as string,responseHash:createHash('sha256').update(body).digest('hex'),
      observedAt:new Date().toISOString(),latencyMs:Date.now()-started};
  } catch(error){
    if(signal.aborted)throw new DiscoveryProblem('discovery_cancelled');
    if(timeout.aborted)throw new DiscoveryProblem('discovery_timeout',true);
    if(error instanceof DiscoveryProblem)throw error;
    throw new DiscoveryProblem('discovery_network',true);
  } finally {await reader?.cancel().catch(()=>{});}
}
