import pg from 'pg';
import {readPrivateText} from './config.js';
import {assertDatabaseTarget,managedTarget,TargetProblem,verifyTargetConnection} from './target.js';
import {currentProfile,validateStructure} from './profile-validation.js';
import {watchStorage,type StoragePolicy} from './resource-guard.js';

/** No coordinator, migration, network feed or write transaction is created. */
export async function preflight(databaseFile:string,configFile:string,signal:AbortSignal){
  signal.throwIfAborted();const target=managedTarget();if(!target)throw new TargetProblem('target_configuration');
  const config=JSON.parse(await readPrivateText(configFile)) as {python:string;storage:StoragePolicy};
  if(typeof config.python!=='string'||!config.storage)throw Error('guard_configuration');
  const dsn=await readPrivateText(databaseFile);assertDatabaseTarget(dsn,true);
  const storage=await watchStorage(config.python,config.storage,signal);
  const db=new pg.Client({connectionString:dsn,application_name:'musicbrainz-updater-preflight',
    options:'-c default_transaction_read_only=on -c search_path=pg_catalog',
    connectionTimeoutMillis:5000,statement_timeout:10000,query_timeout:12000});
  db.on('error',()=>{});
  try{
    await db.connect();await db.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await verifyTargetConnection(db,true);signal.throwIfAborted();
    const p=await currentProfile(db);await validateStructure(db,p.baseline);
    const rows=(await db.query('SELECT current_replication_sequence::text sequence FROM musicbrainz.replication_control')).rows;
    if(rows.length!==1||rows[0].sequence!==p.baseline.sequence||!p.ready)throw new TargetProblem('target_profile_not_ready');
    await db.query('ROLLBACK');storage.check();signal.throwIfAborted();
    return {state:'standby',replicationEnabled:target.replicationEnabled,schema:p.baseline.schema,
      sequence:p.baseline.sequence,ready:p.ready,storage:'ok',activationRequired:true};
  }finally{await db.end().catch(()=>{});await storage.close();}
}
