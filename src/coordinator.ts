import {assertDatabaseTarget,verifyTargetConnection} from './target.js';
import pg,{type Client} from 'pg';
import {randomUUID} from 'node:crypto';
import {defaultSchedule,type DailySchedule} from './config.js';
import {latestOccurrence} from './schedule.js';
import {failure,retryDelay} from './diagnostic.js';
import {inspectReplica,type ReplicaPlan} from './replica.js';

export type Planner=(client:Client,signal:AbortSignal)=>Promise<ReplicaPlan>;
type Run={id:string;state:string;attempts:number;due:boolean};
export const coordinatorLock='musicbrainz-updater-coordinator-v1';
export class Coordinator {
  private active=false;
  constructor(private readonly connectionString:string,private readonly planner:Planner=inspectReplica,
    private readonly schedule:DailySchedule=defaultSchedule){assertDatabaseTarget(connectionString);}
  private client():Client {
    return new pg.Client({connectionString:this.connectionString,application_name:'musicbrainz-updater-lab',
      connectionTimeoutMillis:5000,statement_timeout:10000,query_timeout:12000});
  }
  async status() {
    const db=this.client();db.on('error',()=>{});
    try {await db.connect();await verifyTargetConnection(db);
      const hasCycles=(await db.query("SELECT to_regclass('musicbrainz_updater.cycles') present")).rows[0].present;
      const hasChecks=(await db.query("SELECT to_regclass('musicbrainz_updater.checks') present")).rows[0].present;
      return {
      checks:hasChecks?(await db.query("SELECT id,occurrence,state,target_sequence,discovery_attempts,execution_failures,next_attempt_at,diagnostic,last_latency_ms,result,receipt,completed_at FROM musicbrainz_updater.checks ORDER BY created_at DESC LIMIT 20")).rows:[],
      cycles:hasCycles?(await db.query("SELECT to_jsonb(c)-'scope'-'expected_profile' cycle FROM musicbrainz_updater.cycles c ORDER BY created_at DESC LIMIT 20")).rows.map(r=>r.cycle):[],
      control:(await db.query('SELECT paused,changed_at FROM musicbrainz_updater.control')).rows,
      runs:(await db.query('SELECT id,occurrence,mode,state,attempts,next_attempt_at,diagnostic,plan FROM musicbrainz_updater.runs ORDER BY created_at DESC LIMIT 20')).rows
    };} finally {await db.end();}
  }
  async pause(paused:boolean) {
    const db=this.client();db.on('error',()=>{});
    try {await db.connect();await verifyTargetConnection(db);await db.query('UPDATE musicbrainz_updater.control SET paused=$1,changed_at=clock_timestamp() WHERE singleton',[paused]);}
    finally {await db.end();}
  }
  /** A single durable attempt. 'planned' means inspected, never applied. */
  async run(input:{signal?:AbortSignal;now?:Date;manualKey?:string}={}):Promise<string> {
    if(this.active)return 'busy';
    input.signal?.throwIfAborted();this.active=true;
    const db=this.client(),abort=new AbortController();
    const stop=()=>abort.abort(input.signal?.reason);
    const disconnected=()=>abort.abort(new Error('connection_lost'));
    input.signal?.addEventListener('abort',stop,{once:true});db.on('error',disconnected);
    let locked=false,run:Run|undefined;
    try {
      await db.connect();await verifyTargetConnection(db);abort.signal.throwIfAborted();
      locked=(await db.query('SELECT pg_try_advisory_lock(hashtextextended($1,0)) locked',[coordinatorLock])).rows[0].locked;
      if(!locked)return 'busy';
      // Pause/claim serialize briefly. Do not hold a row lock for the operation.
      await db.query('BEGIN');
      try {
        const control=(await db.query('SELECT paused FROM musicbrainz_updater.control WHERE singleton FOR UPDATE')).rows[0];
        if(!control)throw Error('missing_control');
        if(control.paused){await db.query('COMMIT');return 'paused';}
        run=(await db.query<Run>(`SELECT id,state,attempts,next_attempt_at IS NULL OR next_attempt_at<=clock_timestamp() due
          FROM musicbrainz_updater.runs WHERE state IN ('running','waiting','blocked') FOR UPDATE`)).rows[0];
        if(run?.state==='blocked'){await db.query('COMMIT');return 'blocked';}
        if(run&&!run.due){await db.query('COMMIT');return 'waiting';}
        if(!run){
          if(input.manualKey!==undefined&&!/^[a-zA-Z0-9_-]{1,100}$/.test(input.manualKey))throw Error('invalid_manual_key');
          const occurrence=input.manualKey?`manual:${input.manualKey}`:latestOccurrence(input.now??new Date(),this.schedule);
          run=(await db.query<Run>(`INSERT INTO musicbrainz_updater.runs(id,occurrence,mode,state)
            VALUES($1,$2,'plan-only','running') ON CONFLICT(occurrence) DO NOTHING
            RETURNING id,state,attempts,true due`,[randomUUID(),occurrence])).rows[0];
          if(!run){await db.query('COMMIT');return 'already_planned';}
        }
        if(run.attempts>=4){
          await db.query("UPDATE musicbrainz_updater.runs SET state='blocked',diagnostic='attempt_budget_exhausted',next_attempt_at=NULL,updated_at=clock_timestamp() WHERE id=$1",[run.id]);
          await db.query('COMMIT');return 'blocked';
        }
        run.attempts++;
        await db.query("UPDATE musicbrainz_updater.runs SET state='running',attempts=$2,next_attempt_at=NULL,updated_at=clock_timestamp() WHERE id=$1",[run.id,run.attempts]);
        await db.query('COMMIT');
      } catch(e){await db.query('ROLLBACK');throw e;}
      abort.signal.throwIfAborted();
      const plan=await this.planner(db,abort.signal);
      abort.signal.throwIfAborted();
      await db.query("UPDATE musicbrainz_updater.runs SET state='planned',plan=$2,diagnostic=NULL,updated_at=clock_timestamp() WHERE id=$1",[run.id,JSON.stringify(plan)]);
      return 'planned';
    } catch(error) {
      if(run){
        // Interruption is not an upstream retry. Retain running for next explicit
        // recovery; completed attempts are still bounded across restarts.
        if(!abort.signal.aborted){
          const reason=failure(error),retry=reason.retryable&&run.attempts<4;
          await db.query(`UPDATE musicbrainz_updater.runs SET state=$2,diagnostic=$3,
            next_attempt_at=CASE WHEN $4::int IS NULL THEN NULL ELSE clock_timestamp()+$4*interval '1 millisecond' END,
            updated_at=clock_timestamp() WHERE id=$1 AND state='running'`,[run.id,retry?'waiting':'blocked',reason.code,retry?retryDelay(run.attempts):null]).catch(()=>{});
        }
      }
      throw error;
    } finally {
      input.signal?.removeEventListener('abort',stop);
      if(locked)await db.query('SELECT pg_advisory_unlock(hashtextextended($1,0))',[coordinatorLock]).catch(()=>{});
      await db.end().catch(()=>{});this.active=false;
    }
  }
}
