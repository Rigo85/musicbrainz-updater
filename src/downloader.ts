import {musicbrainzSigner,type SignatureVerifier,type SignatureProof} from './packet-signature.js';
import {randomUUID,createHash} from 'node:crypto';
import {constants} from 'node:fs';
import {open,rename,unlink,statfs,realpath,lstat} from 'node:fs/promises';
import {join} from 'node:path';
import type {Client} from 'pg';

export interface PacketManifest {schema:number;sequence:number;sha256:string;compressedBytes:number}
export type Validator=(path:string,schema:number,sequence:number,signal:AbortSignal)=>Promise<PacketManifest>;
export type Transport=(url:string,init:RequestInit)=>Promise<Response>;
export interface DownloadRequest {
  schema:number;sequence:number;directory:string;token:string;validate:Validator;
  verifySignature?:SignatureVerifier;
  signal?:AbortSignal;maxBytes?:number;timeoutMs?:number;reserveBytes?:number;
}
class TransferProblem extends Error {
  constructor(readonly code:string,readonly retryable=false,readonly retryAt:Date|null=null){super(code);}
}
const active=new WeakSet<Client>();
const terminal=(code:string)=>new TransferProblem(code);
export function retryAfter(value:string|null,now=Date.now()):Date|null {
  if(value===null)return null;
  const milliseconds=/^\d+$/.test(value.trim())?now+Number(value)*1000:Date.parse(value);
  return Number.isFinite(milliseconds)&&milliseconds>now&&milliseconds<8640000000000000?new Date(milliseconds):null;
}
async function hashFile(path:string,max:number){
  const fd=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW);
  try {
    const stat=await fd.stat();if(!stat.isFile()||stat.size>max)throw terminal('invalid_cache');
    let bytes=0;const hash=createHash('sha256');
    for await(const chunk of fd.createReadStream({autoClose:false})){bytes+=chunk.length;if(bytes>max)throw terminal('invalid_cache');hash.update(chunk);}
    return {bytes,sha256:hash.digest('hex')};
  } finally {await fd.close();}
}
/** One attempt per call. Retry time and four-attempt budget survive restarts in PG.
 * The transport endpoint is fixed; tests inject a transport, never a live token. */
export async function downloadPacket(db:Client,r:DownloadRequest,transport:Transport=fetch):Promise<{state:string;diagnostic?:string;file?:string}> {
  const max=r.maxBytes??256*1024*1024,timeout=r.timeoutMs??45000,reserve=r.reserveBytes??1024*1024*1024;
  if(!Number.isSafeInteger(r.schema)||r.schema<1||!Number.isSafeInteger(r.sequence)||r.sequence<1||
    !Number.isSafeInteger(max)||max<1||!Number.isSafeInteger(timeout)||timeout<1||
    !Number.isSafeInteger(reserve)||reserve<0||!/^[A-Za-z0-9_-]{1,200}$/.test(r.token))throw terminal('invalid_request');
  if(active.has(db))return {state:'busy'};
  r.signal?.throwIfAborted();active.add(db);
  let locked=false,claimed=false,partial:string|undefined,timeoutSignal:AbortSignal|undefined;
  const disconnected=new AbortController();const onError=()=>disconnected.abort();db.on('error',onError);
  const key=`musicbrainz-updater-download:${r.schema}:${r.sequence}`;
  try {
    const name=(await db.query('SELECT current_database() name')).rows[0]?.name;
    if(!/^musicbrainz_updater_test_[a-z0-9_]+$/.test(name??''))throw terminal('lab_target_required');
    if((await db.query('SELECT paused FROM musicbrainz_updater.control WHERE singleton')).rows[0]?.paused!==false)return {state:'paused'};
    const dir=await realpath(r.directory);
    if(!(await lstat(r.directory)).isDirectory())throw terminal('invalid_cache_directory');
    locked=(await db.query('SELECT pg_try_advisory_lock(hashtextextended($1,0)) locked',[key])).rows[0].locked;
    if(!locked)return {state:'busy'};
    await db.query(`INSERT INTO musicbrainz_updater.packages(schema_sequence,sequence) VALUES($1,$2) ON CONFLICT DO NOTHING`,[r.schema,r.sequence]);
    const row=(await db.query(`SELECT *,next_attempt_at IS NULL OR next_attempt_at<=clock_timestamp() due
      FROM musicbrainz_updater.packages WHERE schema_sequence=$1 AND sequence=$2`,[r.schema,r.sequence])).rows[0];
    if(row.state==='downloaded'){
      const file=`${r.schema}-${r.sequence}-${row.sha256}.tar.bz2`;
      if(row.file_name!==file)throw terminal('invalid_cache_manifest');
      const cached=await hashFile(join(dir,file),max);
      if(cached.sha256!==row.sha256||cached.bytes!==Number(row.bytes))throw terminal('cache_hash_mismatch');
      if(r.verifySignature){
        const signature:Buffer=row.signature;
        if(!Buffer.isBuffer(signature)||!signature.length||signature.length>65536)throw terminal('signature_missing');
        const proof=await verify(r.verifySignature,join(dir,file),signature,r.signal??new AbortController().signal);
        if(proof.signer!==row.signer||proof.signatureSha256!==row.signature_sha256)throw terminal('signature_invalid');
      }
      return {state:'downloaded',file};
    }
    if(row.state==='blocked')return {state:'blocked',diagnostic:row.diagnostic};
    if(!row.due)return {state:'waiting'};
    if(row.attempts>=4){
      await db.query("UPDATE musicbrainz_updater.packages SET state='blocked',next_attempt_at=NULL,diagnostic='attempt_budget_exhausted' WHERE schema_sequence=$1 AND sequence=$2",[r.schema,r.sequence]);
      return {state:'blocked',diagnostic:'attempt_budget_exhausted'};
    }
    if(row.partial_name){
      if(!new RegExp(`^${r.schema}-${r.sequence}-[a-f0-9-]{36}\\.part$`).test(row.partial_name))throw terminal('invalid_partial_manifest');
      await unlink(join(dir,row.partial_name)).catch(e=>{if(e.code!=='ENOENT')throw e;});
    }
    const space=await statfs(dir,{bigint:true});
    if(space.bavail*space.bsize<BigInt(reserve)+BigInt(max))return {state:'insufficient_space'};
    const partialName=`${r.schema}-${r.sequence}-${randomUUID()}.part`;partial=join(dir,partialName);
    await db.query(`UPDATE musicbrainz_updater.packages SET state='transferring',attempts=attempts+1,
      next_attempt_at=NULL,diagnostic=NULL,partial_name=$3 WHERE schema_sequence=$1 AND sequence=$2`,[r.schema,r.sequence,partialName]);
    claimed=true;
    const timed=AbortSignal.timeout(timeout);timeoutSignal=timed;
    const signal=AbortSignal.any([timed,disconnected.signal,...(r.signal?[r.signal]:[])]);
    const url=new URL(`https://metabrainz.org/api/musicbrainz/replication-${r.sequence}-v2.tar.bz2`);url.searchParams.set('token',r.token);
    let response:Response;
    try {response=await transport(url.href,{signal,redirect:'manual',headers:{'User-Agent':'MusicBrainz-Updater/0.1 (personal mirror)'}});}
    catch {throw new TransferProblem(r.signal?.aborted?'cancelled':timed.aborted?'timeout':'network',!r.signal?.aborted);}
    if(response.status!==200){
      await response.body?.cancel();
      throw new TransferProblem(`http_${response.status}`,[408,425,429].includes(response.status)||response.status>=500&&response.status<=599,retryAfter(response.headers.get('retry-after')));
    }
    const length=response.headers.get('content-length');
    if(length!==null&&(!/^\d+$/.test(length)||Number(length)>max)){await response.body?.cancel();throw terminal('content_length_limit');}
    const fd=await open(partial,'wx',0o600);let bytes=0;const hash=createHash('sha256');
    const reader=response.body?.getReader();
    try {
      if(!reader)throw terminal('empty_body');
      for(;;){
        let item:ReadableStreamReadResult<Uint8Array>;
        try {item=await reader.read();}catch {throw new TransferProblem(r.signal?.aborted?'cancelled':timed.aborted?'timeout':'network',!r.signal?.aborted);}
        signal.throwIfAborted();if(item.done)break;
        bytes+=item.value.length;if(bytes>max)throw terminal('body_size_limit');
        await fd.writeFile(item.value);hash.update(item.value);
      }
      if(bytes===0)throw terminal('empty_body');
      if(length!==null&&bytes!==Number(length))throw new TransferProblem('incomplete_body',true);
      await fd.sync();
    } finally {await reader?.cancel().catch(()=>{});await fd.close();}
    let signature:Buffer|undefined,proof:SignatureProof|undefined;
    if(r.verifySignature){
      // Both transfers share the same durable attempt and total timeout.
      url.pathname += '.asc';
      let signed:Response;
      try {signed=await transport(url.href,{signal,redirect:'manual',headers:{'User-Agent':'MusicBrainz-Updater/0.1 (personal mirror)'}});}
      catch {throw new TransferProblem(r.signal?.aborted?'cancelled':timed.aborted?'timeout':'network',!r.signal?.aborted);}
      if(signed.status!==200){
        await signed.body?.cancel();
        throw new TransferProblem(`signature_http_${signed.status}`,[408,425,429].includes(signed.status)||signed.status>=500&&signed.status<=599,retryAfter(signed.headers.get('retry-after')));
      }
      const expected=signed.headers.get('content-length');
      if(expected!==null&&(!/^\d+$/.test(expected)||Number(expected)>65536)){await signed.body?.cancel();throw terminal('signature_size_limit');}
      const sr=signed.body?.getReader();if(!sr)throw terminal('signature_missing');
      let size=0;const chunks:Uint8Array[]=[];
      try {for(;;){
        let item:ReadableStreamReadResult<Uint8Array>;
        try{item=await sr.read();}catch{throw new TransferProblem(r.signal?.aborted?'cancelled':timed.aborted?'timeout':'network',!r.signal?.aborted);}
        signal.throwIfAborted();if(item.done)break;
        size+=item.value.length;if(size>65536)throw terminal('signature_size_limit');chunks.push(item.value);
      }}finally{await sr.cancel().catch(()=>{});}
      if(!size)throw terminal('signature_missing');
      if(expected!==null&&size!==Number(expected))throw new TransferProblem('incomplete_body',true);
      signature=Buffer.concat(chunks);proof=await verify(r.verifySignature,partial,signature,signal);
    }
    let validated:PacketManifest;
    try {validated=await r.validate(partial,r.schema,r.sequence,signal);}catch(error) {
      const detail=error instanceof Error&&/^invalid_packet_[a-z_]{1,60}$/.test(error.message)?error.message:'invalid_packet';
      throw new TransferProblem(r.signal?.aborted?'cancelled':timed.aborted?'timeout':detail,timed.aborted&&!r.signal?.aborted);
    }
    signal.throwIfAborted();
    const digest=hash.digest('hex');
    if(validated.schema!==r.schema||validated.sequence!==r.sequence||validated.sha256!==digest||validated.compressedBytes!==bytes)throw terminal('validation_manifest_mismatch');
    const filename=`${r.schema}-${r.sequence}-${digest}.tar.bz2`;
    await rename(partial,join(dir,filename));partial=undefined;
    const directory=await open(dir,'r');try {await directory.sync();}finally{await directory.close();}
    if(proof&&signature){
      // State and proof become durable together; a lost reply cannot strip proof.
      await db.query(`UPDATE musicbrainz_updater.packages SET state='downloaded',partial_name=NULL,
        file_name=$3,sha256=$4,bytes=$5,downloaded_at=clock_timestamp(),diagnostic=NULL,
        signature=$6,signature_sha256=$7,signer=$8 WHERE schema_sequence=$1 AND sequence=$2`,
        [r.schema,r.sequence,filename,digest,bytes,signature,proof.signatureSha256,proof.signer]);
    }else await db.query(`UPDATE musicbrainz_updater.packages SET state='downloaded',partial_name=NULL,
      file_name=$3,sha256=$4,bytes=$5,downloaded_at=clock_timestamp(),diagnostic=NULL
      WHERE schema_sequence=$1 AND sequence=$2`,[r.schema,r.sequence,filename,digest,bytes]);
    return {state:'downloaded',file:filename};
  } catch(error) {
    const reason=disconnected.signal.aborted?terminal('database_connection_lost'):r.signal?.aborted?terminal('cancelled'):
      timeoutSignal?.aborted?new TransferProblem('timeout',true):error instanceof TransferProblem?error:terminal('transfer_failed');
    if(claimed){
      // If the final UPDATE committed but its reply was lost, do not overwrite it.
      await db.query(`UPDATE musicbrainz_updater.packages SET state=CASE WHEN $3 AND attempts<4 THEN 'waiting' ELSE 'blocked' END,
        diagnostic=$4,partial_name=NULL,next_attempt_at=CASE WHEN $3 AND attempts<4 THEN
          GREATEST(clock_timestamp()+make_interval(secs => (power(2,attempts-1)*(0.5+random()*0.5))::double precision),$5::timestamptz)
          ELSE NULL END WHERE schema_sequence=$1 AND sequence=$2 AND state='transferring'`,
        [r.schema,r.sequence,reason.retryable,reason.code,reason.retryAt]).catch(()=>{});
    }
    if(!claimed&&locked&&['cache_hash_mismatch','invalid_cache','invalid_cache_manifest','signature_missing','signature_invalid','signature_keyring','signature_timeout','signature_unavailable','signature_packet'].includes(reason.code)){
      await db.query("UPDATE musicbrainz_updater.packages SET state='blocked',diagnostic=$3 WHERE schema_sequence=$1 AND sequence=$2 AND state='downloaded'",[r.schema,r.sequence,reason.code]).catch(()=>{});
    }
    throw reason; // sanitized error only: no request URL, token or raw response
  } finally {
    if(partial)await unlink(partial).catch(()=>{});
    if(locked)await db.query('SELECT pg_advisory_unlock(hashtextextended($1,0))',[key]).catch(()=>{});
    db.off('error',onError);active.delete(db);
  }
}

async function verify(verifier:SignatureVerifier,path:string,signature:Buffer,signal:AbortSignal):Promise<SignatureProof>{
  try {
    const proof=await verifier(path,signature,signal);
    if(proof.signer!==musicbrainzSigner||proof.signatureSha256!==createHash('sha256').update(signature).digest('hex'))throw terminal('signature_invalid');
    return proof;
  }catch(error){
    const code=error instanceof Error&&/^signature_(missing|invalid|keyring|timeout|unavailable|packet)$/.test(error.message)?error.message:'signature_invalid';
    throw terminal(code);
  }
}
