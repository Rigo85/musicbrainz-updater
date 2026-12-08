import {verifyTargetConnection} from './target.js';
import pg from 'pg';
import {readConnectionFile} from './config.js';
import {coordinatorLock} from './coordinator.js';
import {canonical,checkedBaseline,currentProfile,validateStructure,writerLock,fingerprint} from './profile-validation.js';
import {watchStorage,type StorageWatch} from './resource-guard.js';
import {scopeOf,type CycleSettings} from './replication-cycle.js';
export class RecoveryProblem extends Error {constructor(readonly code:string){super(code);}}
const reject=(code:string):never=>{throw new RecoveryProblem(code);};
const storageCodes=new Set(['guard_mount','guard_path','guard_unreadable','guard_free_space','guard_wal_size','guard_wal_layout','guard_unresponsive','guard_unavailable']);
/** Deliberately narrow: recover storage failures only, paused and reviewed.
 * No new target, no skipped packet, no budget reset, no ready=true or new UUID. */
export async function recoverStorage(settings:CycleSettings,scope:string[],checkId:string,
  input:{reviewKey?:string;signal?:AbortSignal}={}):Promise<object>{
  if(!/^[a-f0-9-]{36}$/.test(checkId)||input.reviewKey!==undefined&&!/^[A-Za-z0-9_-]{1,100}$/.test(input.reviewKey))reject('recovery_invalid_request');
  const storage=settings.storage;
  if(!storage)throw new RecoveryProblem('recovery_storage_required');
  if(storage.filesystems.find(e=>e.name==='cache')?.path!==settings.download.directory)reject('recovery_storage_required');
  const connectionString=await readConnectionFile(settings.databaseFile),expectedScope=scopeOf(scope),policyHash=fingerprint({storage,scope:expectedScope});
  const signal=input.signal??new AbortController().signal;signal.throwIfAborted();
  let watcher:StorageWatch|undefined,transaction=false;
  const db=new pg.Client({connectionString,application_name:'musicbrainz-updater-lab-recovery',connectionTimeoutMillis:5000,statement_timeout:10000,query_timeout:12000});
  db.on('error',()=>{});
  try{
    watcher=await watchStorage(settings.python,storage,signal);await db.connect();await verifyTargetConnection(db);
    await db.query('BEGIN');transaction=true;
    await db.query("SET LOCAL search_path=pg_catalog;SET LOCAL lock_timeout='2s'");
    for(const key of [coordinatorLock,writerLock]){
      if(!(await db.query('SELECT pg_try_advisory_xact_lock(hashtextextended($1,0)) locked',[key])).rows[0].locked)reject('recovery_busy');
    }
    if(input.reviewKey){
      const prior=(await db.query('SELECT * FROM musicbrainz_updater.recovery_events WHERE request_key=$1',[input.reviewKey])).rows[0];
      if(prior){
        if(prior.check_id!==checkId||prior.policy_hash!==policyHash)reject('recovery_key_conflict');
        await db.query('ROLLBACK');transaction=false;return {result:'already_recovered',receipt:prior.after_state};
      }
    }
    if((await db.query('SELECT paused FROM musicbrainz_updater.control WHERE singleton FOR UPDATE')).rows[0]?.paused!==true)reject('recovery_pause_required');
    const check=(await db.query('SELECT * FROM musicbrainz_updater.checks WHERE id=$1 FOR UPDATE',[checkId])).rows[0];
    if(!check||check.state!=='blocked')reject('recovery_check_not_blocked');
    if(canonical(check.scope)!==canonical(expectedScope))reject('recovery_scope_changed');
    const cycle=(await db.query('SELECT * FROM musicbrainz_updater.cycles WHERE occurrence=$1 FOR UPDATE',[checkId])).rows[0];
    if(check.cycle_id&&check.cycle_id!==cycle?.id)reject('recovery_cycle_changed');
    if((await db.query("SELECT 1 FROM musicbrainz_updater.cycles WHERE state<>'published' AND occurrence<>$1",[checkId])).rowCount)reject('recovery_cycle_changed');
    const cause=cycle?.diagnostic??check.diagnostic;
    if(!storageCodes.has(cause)||cycle&&cycle.state!=='blocked')reject('recovery_not_storage_failure');
    const checkpoint=(await db.query('SELECT current_schema_sequence schema,current_replication_sequence::text sequence FROM musicbrainz.replication_control')).rows;
    if(checkpoint.length!==1||checkpoint[0].schema!==check.schema_sequence)reject('recovery_checkpoint');
    const current=await currentProfile(db,true);await validateStructure(db,current.baseline);
    let phase:string|null=null,last=check.initial_sequence,resetPackages:string[]=[];
    if(cycle){
      if(cycle.schema_sequence!==check.schema_sequence||cycle.initial_sequence!==check.initial_sequence||cycle.target_sequence!==check.target_sequence||canonical(cycle.scope)!==canonical(check.scope))reject('recovery_cycle_changed');
      const baseline=checkedBaseline(cycle.expected_profile);
      if(canonical(baseline)!==canonical(current.baseline)||baseline.sequence!==check.initial_sequence)reject('recovery_profile_changed');
      const batch=(await db.query('SELECT * FROM musicbrainz_updater.apply_batches WHERE id=$1 FOR UPDATE',[cycle.id])).rows[0];
      if(batch){
        if(batch.schema_sequence!==cycle.schema_sequence||batch.initial_sequence!==cycle.initial_sequence||batch.target_sequence!==cycle.target_sequence||canonical(batch.scope)!==canonical(cycle.scope))reject('recovery_batch_changed');
        last=batch.last_sequence;
        if(Number(last)>Number(cycle.initial_sequence)&&current.ready)reject('recovery_profile_changed');
      }else if(!current.ready)reject('recovery_profile_changed');
      const receipts=(await db.query(`SELECT r.sequence::text sequence,r.schema_sequence,r.sha256=p.sha256 AND p.state='downloaded' matching
        FROM musicbrainz_updater.packet_receipts r JOIN musicbrainz_updater.packages p USING(schema_sequence,sequence)
        WHERE batch_id=$1 ORDER BY sequence`,[cycle.id])).rows;
      if(receipts.length!==Number(last)-Number(cycle.initial_sequence)||receipts.some((r,i)=>!r.matching||r.schema_sequence!==cycle.schema_sequence||Number(r.sequence)!==Number(cycle.initial_sequence)+i+1))reject('recovery_receipts');
      const packages=(await db.query(`SELECT sequence::text,state,attempts,diagnostic FROM musicbrainz_updater.packages
        WHERE schema_sequence=$1 AND sequence>$2 AND sequence<=$3 ORDER BY sequence FOR UPDATE`,[cycle.schema_sequence,cycle.initial_sequence,cycle.target_sequence])).rows;
      for(const p of packages){
        if(p.state==='blocked'){
          if(p.diagnostic!=='cancelled'||Number(p.sequence)<=Number(last))reject('recovery_package_failure');
          resetPackages.push(p.sequence);
        }
        if(p.state!=='downloaded'&&p.attempts>=4)reject('recovery_budget_exhausted');
      }
      if(batch){
        if(packages.length!==Number(cycle.target_sequence)-Number(cycle.initial_sequence)||packages.some(p=>p.state!=='downloaded'))reject('recovery_packages_incomplete');
        phase=batch.state==='applied'?'needs_verification':'applying';
      }else phase=packages.length===Number(cycle.target_sequence)-Number(cycle.initial_sequence)&&packages.every(p=>p.state==='downloaded')?'applying':'downloading';
      if(phase!=='needs_verification'&&cycle.apply_attempts>=4||cycle.verification_attempts>=4)reject('recovery_budget_exhausted');
    }else{
      if(!current.ready||current.baseline.schema!==check.schema_sequence||current.baseline.sequence!==check.initial_sequence)reject('recovery_profile_changed');
      if(check.target_sequence===null&&check.discovery_attempts>=4)reject('recovery_budget_exhausted');
    }
    if(checkpoint[0].sequence!==last)reject('recovery_checkpoint');
    if(check.execution_failures>=4)reject('recovery_budget_exhausted');
    const plan={checkId,cycleId:cycle?.id??null,from:cause,checkState:check.target_sequence===null?'discovering':'running',cycleState:phase,
      sequence:last,target:check.target_sequence,generation:current.baseline.generation,ready:current.ready,resetPackages,
      attempts:{discovery:check.discovery_attempts,execution:check.execution_failures,apply:cycle?.apply_attempts??null,verification:cycle?.verification_attempts??null},paused:true};
    watcher.check();signal.throwIfAborted();
    if(!input.reviewKey){await db.query('ROLLBACK');transaction=false;return {result:'reviewable',plan};}
    if(cycle){
      for(const sequence of resetPackages)await db.query("UPDATE musicbrainz_updater.packages SET state='pending',diagnostic=NULL,next_attempt_at=NULL WHERE schema_sequence=$1 AND sequence=$2",[cycle.schema_sequence,sequence]);
      await db.query('UPDATE musicbrainz_updater.cycles SET state=$2,diagnostic=NULL,next_attempt_at=NULL,updated_at=clock_timestamp() WHERE id=$1',[cycle.id,phase]);
    }
    await db.query('UPDATE musicbrainz_updater.checks SET state=$2,diagnostic=NULL,next_attempt_at=NULL,updated_at=clock_timestamp() WHERE id=$1',[checkId,plan.checkState]);
    await db.query(`INSERT INTO musicbrainz_updater.recovery_events(request_key,check_id,policy_hash,action,before_state,after_state)
      VALUES($1,$2,$3,'recover_storage',$4,$5)`,[input.reviewKey,checkId,policyHash,JSON.stringify({checkState:check.state,cycleState:cycle?.state??null,cause,attempts:plan.attempts}),JSON.stringify(plan)]);
    watcher.check();signal.throwIfAborted();await db.query('COMMIT');transaction=false;
    return {result:'recovered',receipt:plan};
  }finally{
    if(transaction)await db.query('ROLLBACK').catch(()=>{});
    await db.end().catch(()=>{});
    await watcher?.close();
  }
}
