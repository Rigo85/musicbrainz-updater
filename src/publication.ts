import pg,{type Client} from 'pg';
import {readConnectionFile} from './config.js';
import {coordinatorLock} from './coordinator.js';
import {failure,retryDelay} from './diagnostic.js';
import {canonical,checkedBaseline,currentProfile,fingerprint,validateStructure,VerificationProblem,writerLock} from './profile-validation.js';

/** One transaction includes profile + receipt + cycle closure. Caller may already
 * own the coordinator session lock. Session locks cover the durable attempt
 * claim and the publication transaction, including their commit boundary. */
export async function publishCycle(db:Client,id:string,signal:AbortSignal):Promise<string> {
  if(!/^[a-f0-9-]{36}$/.test(id))throw new VerificationProblem('verification_invalid_cycle');
  signal.throwIfAborted();let transaction=false,eligible=false,committing=false,coordinator=false,writer=false,attempt=0;
  try {
    const target=(await db.query('SELECT current_database() name')).rows[0].name;
    if(!/^musicbrainz_updater_test_[a-z0-9_]+$/.test(target))throw new VerificationProblem('verification_lab_required');
    coordinator=(await db.query('SELECT pg_try_advisory_lock(hashtextextended($1,0)) locked',[coordinatorLock])).rows[0].locked;
    if(!coordinator)return 'busy';
    await db.query('BEGIN');transaction=true;
    await db.query("SET LOCAL search_path=pg_catalog;SET LOCAL lock_timeout='2s';SET LOCAL statement_timeout='10s'");
    const cycle=(await db.query('SELECT *,next_attempt_at IS NULL OR next_attempt_at<=clock_timestamp() due FROM musicbrainz_updater.cycles WHERE id=$1 FOR UPDATE',[id])).rows[0];
    if(!cycle)throw new VerificationProblem('verification_unknown_cycle');
    if(cycle.state==='published'){await db.query('COMMIT');transaction=false;return 'published';}
    if(cycle.state==='blocked'){await db.query('ROLLBACK');transaction=false;return 'blocked';}
    if((await db.query('SELECT paused FROM musicbrainz_updater.control WHERE singleton FOR UPDATE')).rows[0]?.paused!==false){await db.query('ROLLBACK');transaction=false;return 'paused';}
    if(cycle.state!=='needs_verification'){await db.query('ROLLBACK');transaction=false;return 'not_applied';}
    if(!cycle.due){await db.query('ROLLBACK');transaction=false;return 'waiting';}
    writer=(await db.query('SELECT pg_try_advisory_lock(hashtextextended($1,0)) locked',[writerLock])).rows[0].locked;
    if(!writer){await db.query('ROLLBACK');transaction=false;return 'writer_busy';}
    if(cycle.verification_attempts>=4){
      await db.query("UPDATE musicbrainz_updater.cycles SET state='blocked',diagnostic='verification_budget_exhausted',next_attempt_at=NULL WHERE id=$1",[id]);
      await db.query('COMMIT');transaction=false;return 'blocked';
    }
    eligible=true;attempt=cycle.verification_attempts+1;
    await db.query('UPDATE musicbrainz_updater.cycles SET verification_attempts=$2,next_attempt_at=NULL,updated_at=clock_timestamp() WHERE id=$1',[id,attempt]);
    await db.query('COMMIT');transaction=false;
    // Both session locks survive the attempt checkpoint. A crash cannot reset it.
    signal.throwIfAborted();await db.query('BEGIN');transaction=true;
    await db.query("SET LOCAL search_path=pg_catalog;SET LOCAL lock_timeout='2s';SET LOCAL statement_timeout='10s'");
    if((await db.query('SELECT paused FROM musicbrainz_updater.control WHERE singleton FOR UPDATE')).rows[0]?.paused!==false){await db.query('ROLLBACK');transaction=false;return 'paused';}
    const claimed=(await db.query('SELECT state,expected_profile,publication_generation FROM musicbrainz_updater.cycles WHERE id=$1 FOR UPDATE',[id])).rows[0];
    if(!claimed||claimed.state!=='needs_verification'||canonical(claimed.expected_profile)!==canonical(cycle.expected_profile)||claimed.publication_generation!==cycle.publication_generation)
      throw new VerificationProblem('verification_cycle_changed');
    const baseline=checkedBaseline(cycle.expected_profile);
    const profile=await currentProfile(db,true);
    if(profile.ready||canonical(profile.baseline)!==canonical(baseline)||baseline.schema!==cycle.schema_sequence||baseline.sequence!==cycle.initial_sequence)
      throw new VerificationProblem('verification_profile_changed');
    const batch=(await db.query('SELECT * FROM musicbrainz_updater.apply_batches WHERE id=$1 FOR UPDATE',[id])).rows[0];
    const checkpoints=(await db.query('SELECT current_schema_sequence schema,current_replication_sequence::text sequence FROM musicbrainz.replication_control')).rows;
    const receipts=(await db.query(`SELECT r.sequence::text sequence,r.schema_sequence,
      r.sha256=p.sha256 AND p.state='downloaded' matching FROM musicbrainz_updater.packet_receipts r
      JOIN musicbrainz_updater.packages p USING(schema_sequence,sequence) WHERE batch_id=$1 ORDER BY sequence`,[id])).rows;
    if(!batch||batch.state!=='applied'||batch.schema_sequence!==cycle.schema_sequence||batch.initial_sequence!==cycle.initial_sequence||
      batch.target_sequence!==cycle.target_sequence||batch.last_sequence!==cycle.target_sequence||canonical(batch.scope)!==canonical(cycle.scope)||
      checkpoints.length!==1||checkpoints[0].schema!==cycle.schema_sequence||checkpoints[0].sequence!==cycle.target_sequence||
      receipts.length!==Number(cycle.target_sequence)-Number(cycle.initial_sequence)||receipts.some((r,i)=>!r.matching||r.schema_sequence!==cycle.schema_sequence||Number(r.sequence)!==Number(cycle.initial_sequence)+i+1))
      throw new VerificationProblem('verification_receipts');
    await validateStructure(db,baseline);
    signal.throwIfAborted();
    const receipt={policy:'reader-profile-v1',baselineHash:fingerprint(baseline),schema:cycle.schema_sequence,
      initial:cycle.initial_sequence,target:cycle.target_sequence,generation:cycle.publication_generation,
      packets:receipts.length,functions:3,indexes:4};
    const updated=await db.query(`UPDATE hirmos_mb_search.profile SET ready=true,replication_sequence=$1,generation=$2
      WHERE singleton AND NOT ready AND generation=$3 AND replication_sequence=$4 AND schema_sequence=$5`,
      [cycle.target_sequence,cycle.publication_generation,baseline.generation,baseline.sequence,baseline.schema]);
    if(updated.rowCount!==1)throw new VerificationProblem('verification_profile_changed');
    const closed=await db.query(`UPDATE musicbrainz_updater.cycles SET state='published',published_at=clock_timestamp(),
      updated_at=clock_timestamp(),validation_receipt=$2,diagnostic=NULL,next_attempt_at=NULL WHERE id=$1 AND state='needs_verification'`,[id,JSON.stringify(receipt)]);
    if(closed.rowCount!==1)throw new VerificationProblem('verification_cycle_changed');
    signal.throwIfAborted();committing=true;await db.query('COMMIT');transaction=false;
    return 'published';
  } catch(error){
    if(transaction)await db.query('ROLLBACK').catch(()=>{});
    // A lost COMMIT reply is not a failed publication. A later invocation reads
    // the atomic published row; never overwrite it or invent another UUID.
    if(eligible&&!committing&&!signal.aborted){
      const reason=error instanceof VerificationProblem?error.code:failure(error).code;
      const transient=error instanceof VerificationProblem?false:failure(error).retryable;
      const retry=transient&&attempt<4;
      await db.query(`UPDATE musicbrainz_updater.cycles SET state=$2,diagnostic=$3,
        next_attempt_at=CASE WHEN $4::int IS NULL THEN NULL ELSE clock_timestamp()+$4*interval '1 millisecond' END,
        updated_at=clock_timestamp() WHERE id=$1 AND state='needs_verification'`,
        [id,retry?'needs_verification':'blocked',reason,retry?retryDelay(attempt):null]).catch(()=>{});
    }
    throw error;
  } finally {
    if(writer)await db.query('SELECT pg_advisory_unlock(hashtextextended($1,0))',[writerLock]).catch(()=>{});
    if(coordinator)await db.query('SELECT pg_advisory_unlock(hashtextextended($1,0))',[coordinatorLock]).catch(()=>{});
  }
}

export async function publishLabCycle(databaseFile:string,id:string,signal:AbortSignal=new AbortController().signal):Promise<string>{
  const db=new pg.Client({connectionString:await readConnectionFile(databaseFile),
    application_name:'musicbrainz-updater-lab-publisher',connectionTimeoutMillis:5000,statement_timeout:10000,query_timeout:12000});
  const lost=new AbortController();db.on('error',()=>lost.abort());
  try {await db.connect();return await publishCycle(db,id,AbortSignal.any([signal,lost.signal]));}
  finally {
    if(signal.aborted)await db.query('UPDATE musicbrainz_updater.control SET paused=true,changed_at=clock_timestamp() WHERE singleton').catch(()=>{});
    await db.end().catch(()=>{});
  }
}
