import type {Client} from 'pg';
export interface ReplicaPlan { mode:'plan-only'; schema:number; sequence:string; profileReady:boolean; checkpointMatchesProfile:boolean; readinessVerified:false; generation:string|null }
export async function inspectReplica(db:Client,signal:AbortSignal):Promise<ReplicaPlan> {
  signal.throwIfAborted();
  const rows=(await db.query(`SELECT r.current_schema_sequence schema,
    r.current_replication_sequence::text sequence,p.ready,p.generation::text generation,
    p.schema_sequence=r.current_schema_sequence AND
    p.replication_sequence=r.current_replication_sequence matching
    FROM musicbrainz.replication_control r LEFT JOIN hirmos_mb_search.profile p ON p.singleton`)).rows;
  signal.throwIfAborted();
  if(rows.length!==1||!Number.isInteger(rows[0].schema)||
    !/^\d+$/.test(rows[0].sequence)||typeof rows[0].ready!=='boolean')throw Error('invalid_replica_checkpoint');
  return {mode:'plan-only',schema:rows[0].schema,sequence:rows[0].sequence,
    profileReady:rows[0].ready,checkpointMatchesProfile:rows[0].matching===true,readinessVerified:false,generation:rows[0].generation};
}
