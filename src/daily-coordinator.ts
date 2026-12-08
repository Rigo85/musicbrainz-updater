import {verifyTargetConnection} from './target.js';
import pg,{type Client} from 'pg';
import {randomUUID} from 'node:crypto';
import {readConnectionFile,defaultSchedule,type DailySchedule,validateSchedule} from './config.js';
import {coordinatorLock} from './coordinator.js';
import {latestOccurrence} from './schedule.js';
import {failure,retryDelay} from './diagnostic.js';
import {discoverTarget,DiscoveryProblem,type RemoteTarget} from './discovery.js';
import {ReplicationCycle,scopeOf,type CycleSettings} from './replication-cycle.js';
import {canonical} from './profile-validation.js';

type Check={id:string;occurrence:string;state:string;schema_sequence:number;initial_sequence:string;
  scope:string[];discovery_attempts:number;execution_failures:number;target_sequence:string|null;due:boolean;result:string|null};
export type Discover=(token:string,signal:AbortSignal)=>Promise<RemoteTarget>;
export class DailyCoordinator {
  private active=false;
  private readonly scope:string[];
  constructor(private readonly settings:CycleSettings,scope:string[],private readonly schedule:DailySchedule=defaultSchedule,
    private readonly discover:Discover=discoverTarget,private readonly cycle:Pick<ReplicationCycle,'run'>=new ReplicationCycle(settings)){
    this.scope=scopeOf(scope);validateSchedule(schedule);
    if(settings.publish===false)throw Error('scheduled_publication_required');
  }
  async run(input:{signal?:AbortSignal;now?:Date;manualKey?:string}={}):Promise<string>{
    if(this.active)return 'busy';
    if(input.manualKey!==undefined&&!/^[a-zA-Z0-9_-]{1,100}$/.test(input.manualKey))throw Error('invalid_manual_key');
    input.signal?.throwIfAborted();this.active=true;
    let db:Client|undefined,locked=false,check:Check|undefined;
    const lost=new AbortController();const signal=AbortSignal.any([lost.signal,...(input.signal?[input.signal]:[])]);
    try {
      db=new pg.Client({connectionString:await readConnectionFile(this.settings.databaseFile),application_name:'musicbrainz-updater-lab-daily',
        connectionTimeoutMillis:5000,statement_timeout:10000,query_timeout:12000});
      db.on('error',()=>lost.abort());await db.connect();await verifyTargetConnection(db);signal.throwIfAborted();
      locked=(await db.query('SELECT pg_try_advisory_lock(hashtextextended($1,0)) locked',[coordinatorLock])).rows[0].locked;
      if(!locked)return 'busy';
      if((await db.query('SELECT paused FROM musicbrainz_updater.control WHERE singleton')).rows[0]?.paused!==false)return 'paused';
      check=(await db.query<Check>(`SELECT *,next_attempt_at IS NULL OR next_attempt_at<=clock_timestamp() due
        FROM musicbrainz_updater.checks WHERE state<>'completed'`)).rows[0];
      if(check){
        if(check.state==='blocked')return 'blocked';
        if(canonical(check.scope)!==canonical(this.scope)){await this.block(db,check.id,'scope_changed');return 'blocked';}
        if(!check.due)return 'waiting';
      } else {
        // Do not silently adopt a manually staged legacy lab cycle.
        if((await db.query("SELECT 1 FROM musicbrainz_updater.cycles WHERE state<>'published'")).rowCount)return 'unmanaged_cycle';
        const occurrence=input.manualKey?`manual:${input.manualKey}`:latestOccurrence(input.now??new Date(),this.schedule);
        if((await db.query('SELECT 1 FROM musicbrainz_updater.checks WHERE occurrence=$1',[occurrence])).rowCount)return 'already_checked';
        const rows=(await db.query('SELECT current_schema_sequence schema,current_replication_sequence::text sequence FROM musicbrainz.replication_control')).rows;
        if(rows.length!==1||rows[0].schema!==31||!/^\d+$/.test(rows[0].sequence)||!Number.isSafeInteger(Number(rows[0].sequence)))throw Error('invalid_replica_checkpoint');
        check=(await db.query<Check>(`INSERT INTO musicbrainz_updater.checks(id,occurrence,schema_sequence,initial_sequence,scope)
          VALUES($1,$2,$3,$4,$5) RETURNING *,true due`,[randomUUID(),occurrence,rows[0].schema,rows[0].sequence,JSON.stringify(this.scope)])).rows[0]!;
      }
      if(check.state==='discovering'){
        if(check.discovery_attempts>=4){await this.block(db,check.id,'discovery_budget_exhausted');return 'blocked';}
        const attempt=++check.discovery_attempts;
        await db.query('UPDATE musicbrainz_updater.checks SET discovery_attempts=$2,next_attempt_at=NULL,diagnostic=NULL,updated_at=clock_timestamp() WHERE id=$1',[check.id,attempt]);
        const started=Date.now();let remote:RemoteTarget;
        try {remote=await this.discover(this.settings.download.token,signal);}
        catch(error){
          if(signal.aborted)throw error;
          const reason=error instanceof DiscoveryProblem?error:new DiscoveryProblem('discovery_failed');
          const retry=reason.retryable&&attempt<4;
          const due=retry?new Date(Math.max(Date.now()+retryDelay(attempt),reason.retryAt?.getTime()??0)):null;
          await db.query(`UPDATE musicbrainz_updater.checks SET state=$2,diagnostic=$3,next_attempt_at=$4,
            last_latency_ms=$5,updated_at=clock_timestamp() WHERE id=$1 AND state='discovering'`,
            [check.id,retry?'discovering':'blocked',reason.code,due,Math.min(2147483647,Date.now()-started)]);
          return retry?'waiting':'blocked';
        }
        signal.throwIfAborted();
        if(remote.sequence<Number(check.initial_sequence)){await this.block(db,check.id,'remote_behind_local');return 'blocked';}
        if(remote.sequence-Number(check.initial_sequence)>10000){await this.block(db,check.id,'catchup_limit_requires_review');return 'blocked';}
        await db.query(`UPDATE musicbrainz_updater.checks SET state='running',target_sequence=$2,remote_info=$3,
          last_latency_ms=$4,next_attempt_at=NULL,diagnostic=NULL,updated_at=clock_timestamp() WHERE id=$1 AND state='discovering'`,
          [check.id,remote.sequence,JSON.stringify(remote),remote.latencyMs]);
        check.state='running';check.target_sequence=String(remote.sequence);
      }
      signal.throwIfAborted();
      const conflicting=(await db.query("SELECT occurrence FROM musicbrainz_updater.cycles WHERE state<>'published'")).rows[0];
      if(conflicting&&conflicting.occurrence!==check.id){await this.block(db,check.id,'unmanaged_cycle');return 'blocked';}
      // Same connection and reentrant coordinator lock: no window between target
      // discovery and execution, no extra coordinator connection held idle.
      const result=await this.cycle.run({key:check.id,schema:check.schema_sequence,target:Number(check.target_sequence),scope:check.scope},signal,db);
      const cycle=(await db.query('SELECT id,state FROM musicbrainz_updater.cycles WHERE occurrence=$1',[check.id])).rows[0];
      if(cycle)await db.query('UPDATE musicbrainz_updater.checks SET cycle_id=$2,updated_at=clock_timestamp() WHERE id=$1',[check.id,cycle.id]);
      if(result==='published'||result==='up_to_date')return await this.complete(db,check,result);
      if(result==='blocked'){await this.block(db,check.id,'cycle_blocked');return 'blocked';}
      if(!['paused','busy','writer_busy','waiting','insufficient_space'].includes(result)){
        await this.block(db,check.id,'unexpected_cycle_state');return 'blocked';
      }
      return result;
    } catch(error){
      if(check&&db&&!signal.aborted){
        // Recover publication/receipt acknowledgements without repeating a GET.
        const current=(await db.query('SELECT * FROM musicbrainz_updater.checks WHERE id=$1',[check.id]).catch(()=>({rows:[]}))).rows[0];
        if(current?.state==='completed')return 'already_checked';
        const cycle=(await db.query('SELECT state,next_attempt_at FROM musicbrainz_updater.cycles WHERE occurrence=$1',[check.id]).catch(()=>({rows:[]}))).rows[0];
        if(cycle?.state==='published'&&current?.state==='running'&&!(error instanceof Error&&error.message==='check_receipt_mismatch'))return await this.complete(db,current,'published');
        if(cycle?.state==='blocked'){await this.block(db,check.id,'cycle_blocked');return 'blocked';}
        if(cycle?.next_attempt_at)return 'waiting'; // Its own durable budget owns this retry.
        const reason=failure(error),attempt=check.execution_failures+1,retry=reason.retryable&&attempt<4;
        await db.query(`UPDATE musicbrainz_updater.checks SET execution_failures=least(4,$2),state=$3,
          diagnostic=$4,next_attempt_at=CASE WHEN $5::int IS NULL THEN NULL ELSE clock_timestamp()+$5*interval '1 millisecond' END,
          updated_at=clock_timestamp() WHERE id=$1 AND state<>'completed'`,
          [check.id,attempt,retry?(current?.state??check.state):'blocked',reason.code,retry?retryDelay(attempt):null]).catch(()=>{});
      }
      throw error;
    } finally {
      if(db){
        if(input.signal?.aborted)await db.query('UPDATE musicbrainz_updater.control SET paused=true,changed_at=clock_timestamp() WHERE singleton').catch(()=>{});
        if(locked)await db.query('SELECT pg_advisory_unlock(hashtextextended($1,0))',[coordinatorLock]).catch(()=>{});
        await db.end().catch(()=>{});
      }
      this.active=false;
    }
  }
  private async block(db:Client,id:string,code:string){
    await db.query("UPDATE musicbrainz_updater.checks SET state='blocked',diagnostic=$2,next_attempt_at=NULL,updated_at=clock_timestamp() WHERE id=$1 AND state<>'completed'",[id,code]);
  }
  private async complete(db:Client,check:Check,result:'published'|'up_to_date'):Promise<string>{
    const cycle=(await db.query('SELECT id,state,publication_generation FROM musicbrainz_updater.cycles WHERE occurrence=$1',[check.id])).rows[0];
    const profiles=(await db.query(`SELECT p.generation::text,p.replication_sequence::text sequence,p.schema_sequence schema,p.ready,
      r.current_schema_sequence actual_schema,r.current_replication_sequence::text actual_sequence
      FROM hirmos_mb_search.profile p CROSS JOIN musicbrainz.replication_control r WHERE p.singleton`)).rows;
    const p=profiles[0];
    if(profiles.length!==1||!p.ready||p.schema!==check.schema_sequence||p.actual_schema!==p.schema||p.sequence!==check.target_sequence||p.actual_sequence!==p.sequence||
      result==='published'&&(!cycle||cycle.state!=='published'||cycle.publication_generation!==p.generation)||result==='up_to_date'&&cycle)throw Error('check_receipt_mismatch');
    const completed=await db.query(`UPDATE musicbrainz_updater.checks SET state='completed',result=$2,receipt=$3,cycle_id=$4,
      completed_at=clock_timestamp(),updated_at=clock_timestamp(),next_attempt_at=NULL,diagnostic=NULL WHERE id=$1 AND state='running'`,
      [check.id,result,JSON.stringify({generation:p.generation,schema:p.schema,sequence:p.sequence,cycleId:cycle?.id??null}),cycle?.id??null]);
    if(completed.rowCount!==1)throw Error('check_receipt_mismatch');
    return result;
  }
}
