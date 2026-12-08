import {verifyTargetConnection} from './target.js';
import {excludedMirrorTables} from './mirror-scope.js';
import {watchStorage,type StoragePolicy,type StorageWatch} from './resource-guard.js';
import pg,{type Client} from 'pg';
import {randomUUID} from 'node:crypto';
import {readConnectionFile} from './config.js';
import {coordinatorLock} from './coordinator.js';
import {downloadPacket,type DownloadRequest,type Transport} from './downloader.js';
import {applyChild,ChildProblem,type ApplyRequest} from './applicator-child.js';
import {failure,retryDelay} from './diagnostic.js';
import {captureReadyProfile,checkedBaseline} from './profile-validation.js';
import {publishCycle} from './publication.js';

export interface CycleSettings {
  databaseFile:string;python:string;applyScript:string;upstream:string;publish?:boolean;storage?:StoragePolicy;requireMirrorScope?:boolean;
  download:Omit<DownloadRequest,'schema'|'sequence'|'signal'>;
}
export interface CycleRequest {key:string;schema:number;target:number;scope:string[]}
type Row={id:string;schema_sequence:number;initial_sequence:string;target_sequence:string;
  scope:string[];state:string;apply_attempts:number;due:boolean;expected_profile:unknown};
export type Apply=(request:ApplyRequest,signal:AbortSignal)=>Promise<void>;
export function scopeOf(scope:string[]):string[] {
  const excluded=excludedMirrorTables;
  if(!Array.isArray(scope)||scope.length>1000||!scope.includes('musicbrainz.replication_control')||
    scope.some(t=>!/^musicbrainz\.[a-z_][a-z0-9_]*$/.test(t)||excluded.includes(t)))throw Error('invalid_cycle_request');
  return [...new Set(scope)].sort();
}
/** Finite lab cycle: download all packages before maintenance, then apply.
 * By default validates/publishes after application; publish:false stops for review.
 * Each invocation resumes the same durable target and the same retry budgets. */
export class ReplicationCycle {
  private active=false;
  constructor(private readonly settings:CycleSettings,private readonly transport:Transport=fetch,
    private readonly apply:Apply=(request,signal)=>applyChild(settings.python,settings.applyScript,request,{signal})){}
  async run(request:CycleRequest,signal:AbortSignal=new AbortController().signal,existingClient?:Client):Promise<string> {
    if(this.active)return 'busy';
    if(this.settings.publish!==undefined&&typeof this.settings.publish!=='boolean')throw Error('invalid_cycle_request');
    if(!/^[a-zA-Z0-9_-]{1,100}$/.test(request.key)||!Number.isSafeInteger(request.schema)||request.schema<1||
      !Number.isSafeInteger(request.target)||request.target<1)throw Error('invalid_cycle_request');
    const scope=scopeOf(request.scope);signal.throwIfAborted();this.active=true;
    const abort=new AbortController(),stop=()=>abort.abort();
    const lost=()=>abort.abort();signal.addEventListener('abort',stop,{once:true});
    let db:Client|undefined,locked=false,cycle:Row|undefined,storageWatch:StorageWatch|undefined;
    try {
      const connectionString=await readConnectionFile(this.settings.databaseFile);
      if(this.settings.storage){
        if(this.settings.storage.filesystems.find(e=>e.name==='cache')?.path!==this.settings.download.directory)throw Error('guard_configuration');
        storageWatch=await watchStorage(this.settings.python,this.settings.storage,signal);
        storageWatch.signal.addEventListener('abort',stop,{once:true});storageWatch.check();
      }
      db=existingClient??new pg.Client({connectionString,
        application_name:'musicbrainz-updater-lab-cycle',connectionTimeoutMillis:5000,
        statement_timeout:10000,query_timeout:12000});
      db.on('error',lost);if(!existingClient)await db.connect();await verifyTargetConnection(db);abort.signal.throwIfAborted();
      const name=(await db.query('SELECT current_database() name')).rows[0].name;
      if(name!==new URL(connectionString).pathname.slice(1))throw Error('lab_target_required');
      locked=(await db.query('SELECT pg_try_advisory_lock(hashtextextended($1,0)) locked',[coordinatorLock])).rows[0].locked;
      if(!locked)return 'busy';
      if((await db.query('SELECT paused FROM musicbrainz_updater.control WHERE singleton')).rows[0]?.paused!==false)return 'paused';
      cycle=(await db.query<Row>(`SELECT *,next_attempt_at IS NULL OR next_attempt_at<=clock_timestamp() due
        FROM musicbrainz_updater.cycles WHERE occurrence=$1 OR state<>'published'
        ORDER BY (occurrence=$1) DESC LIMIT 1`,[request.key])).rows[0];
      if(cycle){
        if(cycle.schema_sequence!==request.schema||Number(cycle.target_sequence)!==request.target||
          JSON.stringify(cycle.scope)!==JSON.stringify(scope))throw Error('cycle_request_mismatch');
        if(cycle.state==='published'||cycle.state==='blocked')return cycle.state;
        checkedBaseline(cycle.expected_profile);
        if(cycle.state==='needs_verification')return await this.finish(db,cycle,abort.signal);
        if(!cycle.due)return 'waiting';
      } else {
        const rows=(await db.query('SELECT current_schema_sequence schema,current_replication_sequence::text sequence FROM musicbrainz.replication_control')).rows;
        if(rows.length!==1||rows[0].schema!==request.schema||!/^\d+$/.test(rows[0].sequence))throw Error('invalid_cycle_checkpoint');
        const initial=Number(rows[0].sequence);
        if(!Number.isSafeInteger(initial)||initial<0||request.target<initial||request.target-initial>10000)throw Error('invalid_cycle_range');
        await db.query('BEGIN');
        try {
          const baseline=await captureReadyProfile(db,request.schema,String(initial));
          if(!baseline){await db.query('ROLLBACK');return 'writer_busy';}
          if(initial===request.target){await db.query('COMMIT');return 'up_to_date';}
          cycle=(await db.query<Row>(`INSERT INTO musicbrainz_updater.cycles
            (id,occurrence,schema_sequence,initial_sequence,target_sequence,scope,expected_profile)
            VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING *,true due`,
            [randomUUID(),request.key,request.schema,initial,request.target,JSON.stringify(scope),JSON.stringify(baseline)])).rows[0]!;
          await db.query('COMMIT');
        } catch(error){await db.query('ROLLBACK');throw error;}
      }
      if(cycle.state==='downloading'){
        for(let seq=Number(cycle.initial_sequence)+1;seq<=request.target;seq++){
          abort.signal.throwIfAborted();
          let result:{state:string};
          try {result=await downloadPacket(db,{...this.settings.download,schema:request.schema,sequence:seq,signal:abort.signal},this.transport);}
          catch(error){
            if(abort.signal.aborted)throw error;
            const packageRow=(await db.query('SELECT state FROM musicbrainz_updater.packages WHERE schema_sequence=$1 AND sequence=$2',[request.schema,seq])).rows[0];
            if(packageRow?.state==='waiting')return 'waiting';
            // Preserve downloader's safe detail in packages. Do not reset its budget.
            await this.block(db,cycle.id,'download_failed');return 'blocked';
          }
          if(result.state!=='downloaded'){
            if(result.state==='blocked')await this.block(db,cycle.id,'download_blocked');
            return result.state;
          }
        }
        await db.query("UPDATE musicbrainz_updater.cycles SET state='applying',updated_at=clock_timestamp() WHERE id=$1",[cycle.id]);
        cycle.state='applying';
      }
      abort.signal.throwIfAborted();
      // A reply can be lost after Python commits. Reconcile before spending an attempt.
      if(await this.completed(db,cycle))return await this.finish(db,cycle,abort.signal);
      if(cycle.apply_attempts>=4){await this.block(db,cycle.id,'apply_budget_exhausted');return 'blocked';}
      // Probe the shared session lock before launching a child. An orphaned child
      // retains this lock across commits; the child also checks it itself.
      const writer=(await db.query("SELECT pg_try_advisory_lock(hashtextextended('hirmos-mb-sql-reader',0)) locked")).rows[0].locked;
      if(!writer)return 'writer_busy';
      await db.query("SELECT pg_advisory_unlock(hashtextextended('hirmos-mb-sql-reader',0))");
      cycle.apply_attempts++;
      await db.query(`UPDATE musicbrainz_updater.cycles SET apply_attempts=$2,next_attempt_at=NULL,
        diagnostic=NULL,updated_at=clock_timestamp() WHERE id=$1`,[cycle.id,cycle.apply_attempts]);
      try {
        await this.apply({databaseFile:this.settings.databaseFile,batch:cycle.id,schema:request.schema,
          initial:Number(cycle.initial_sequence),target:request.target,scope,cache:this.settings.download.directory,
          upstream:this.settings.upstream,...(this.settings.requireMirrorScope?{requireMirrorScope:true}:{}),...(this.settings.download.verifySignature?{requireSignatures:true}:{}),...(this.settings.storage?{storage:this.settings.storage}:{})},abort.signal);
      } catch(error){
        if(abort.signal.aborted)throw error;
        if(await this.completed(db,cycle))return await this.finish(db,cycle,abort.signal);
        const code=error instanceof ChildProblem?error.code:'application_failed';
        if(code==='writer_busy'||code==='paused'){
          await db.query('UPDATE musicbrainz_updater.cycles SET apply_attempts=apply_attempts-1,diagnostic=$2 WHERE id=$1',[cycle.id,code]);
          return code;
        }
        const sqlCode=code.startsWith('sql_')?failure({code:code.slice(4)}):null;
        const retry=sqlCode?.retryable||['child_timeout','child_interrupted'].includes(code);
        if(retry&&cycle.apply_attempts<4){
          await db.query(`UPDATE musicbrainz_updater.cycles SET diagnostic=$2,next_attempt_at=clock_timestamp()+$3*interval '1 millisecond',updated_at=clock_timestamp() WHERE id=$1`,[cycle.id,code,retryDelay(cycle.apply_attempts)]);
          return 'waiting';
        }
        await this.block(db,cycle.id,code);return 'blocked';
      }
      abort.signal.throwIfAborted();
      if(!await this.completed(db,cycle)){await this.block(db,cycle.id,'missing_completion_receipt');return 'blocked';}
      return await this.finish(db,cycle,abort.signal);
    } catch(error){
      if(storageWatch?.signal.aborted&&!signal.aborted){
        let code='guard_unavailable';try{storageWatch.check();}catch(e){code=(e as {code:string}).code;}
        if(cycle&&db)await db.query("UPDATE musicbrainz_updater.cycles SET state='blocked',diagnostic=$2,next_attempt_at=NULL,updated_at=clock_timestamp() WHERE id=$1 AND state<>'published'",[cycle.id,code]).catch(()=>{});
        storageWatch.check();
      }
      if(signal.aborted&&db){
        // A deliberate stop is not an automatic retry. Explicit resume is needed.
        await db.query('UPDATE musicbrainz_updater.control SET paused=true,changed_at=clock_timestamp() WHERE singleton').catch(()=>{});
        if(cycle)await db.query(`UPDATE musicbrainz_updater.packages SET state='pending',next_attempt_at=NULL
          WHERE schema_sequence=$1 AND sequence>$2 AND sequence<=$3 AND state='blocked' AND diagnostic='cancelled'`,
          [cycle.schema_sequence,cycle.initial_sequence,cycle.target_sequence]).catch(()=>{});
      }
      throw error;
    } finally {
      signal.removeEventListener('abort',stop);
      if(storageWatch){storageWatch.signal.removeEventListener('abort',stop);await storageWatch.close();}
      if(db){
        // Also persist a stop arriving while COMMIT was already in flight.
        if(signal.aborted)await db.query('UPDATE musicbrainz_updater.control SET paused=true,changed_at=clock_timestamp() WHERE singleton').catch(()=>{});
        if(locked)await db.query('SELECT pg_advisory_unlock(hashtextextended($1,0))',[coordinatorLock]).catch(()=>{});db.off('error',lost);if(!existingClient)await db.end().catch(()=>{});}
      this.active=false;
    }
  }
  private async finish(db:Client,cycle:Row,signal:AbortSignal):Promise<string>{
    return this.settings.publish===false?'needs_verification':publishCycle(db,cycle.id,signal);
  }
  private async block(db:Client,id:string,code:string){
    await db.query("UPDATE musicbrainz_updater.cycles SET state='blocked',diagnostic=$2,next_attempt_at=NULL,updated_at=clock_timestamp() WHERE id=$1 AND state<>'needs_verification'",[id,code]);
  }
  private async completed(db:Client,cycle:Row):Promise<boolean>{
    const batches=(await db.query(`SELECT * FROM musicbrainz_updater.apply_batches WHERE id=$1`,[cycle.id])).rows;
    if(batches[0]?.state!=='applied')return false;
    const b=batches[0];
    const checkpoints=(await db.query('SELECT current_schema_sequence schema,current_replication_sequence::text sequence FROM musicbrainz.replication_control')).rows;
    const receipts=(await db.query(`SELECT r.sequence::text sequence,r.schema_sequence,
      r.sha256=p.sha256 matching FROM musicbrainz_updater.packet_receipts r
      JOIN musicbrainz_updater.packages p USING(schema_sequence,sequence) WHERE batch_id=$1 ORDER BY sequence`,[cycle.id])).rows;
    if(b.schema_sequence!==cycle.schema_sequence||b.initial_sequence!==cycle.initial_sequence||
      b.target_sequence!==cycle.target_sequence||b.last_sequence!==cycle.target_sequence||
      JSON.stringify(b.scope)!==JSON.stringify(cycle.scope)||checkpoints.length!==1||
      checkpoints[0].schema!==cycle.schema_sequence||checkpoints[0].sequence!==cycle.target_sequence||
      receipts.length!==Number(cycle.target_sequence)-Number(cycle.initial_sequence)||
      receipts.some((r,i)=>r.schema_sequence!==cycle.schema_sequence||!r.matching||Number(r.sequence)!==Number(cycle.initial_sequence)+i+1))throw Error('receipt_checkpoint_mismatch');
    await db.query("UPDATE musicbrainz_updater.cycles SET state='needs_verification',next_attempt_at=NULL,diagnostic=NULL,updated_at=clock_timestamp() WHERE id=$1",[cycle.id]);
    return true;
  }
}
