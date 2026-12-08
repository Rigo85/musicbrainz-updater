import {openSync,readFileSync,fstatSync,closeSync,constants} from 'node:fs';
import type {Client} from 'pg';

export class TargetProblem extends Error {constructor(readonly code:string){super(code);}}
export interface ManagedTarget {
  host:string;port:number;database:string;role:string;databaseOid:number;
  serverMajor:16;schemaSequence:31;replicationEnabled:boolean;
}
const bad=(code='target_configuration'):never=>{throw new TargetProblem(code);};
export function validateTarget(v:unknown):ManagedTarget {
  const c=v as ManagedTarget;
  if(!c||typeof c!=='object'||Object.keys(c).sort().join(',')!==
    'database,databaseOid,host,port,replicationEnabled,role,schemaSequence,serverMajor'||
    !['127.0.0.1','::1'].includes(c.host)||!Number.isInteger(c.port)||c.port<1||c.port>65535||
    typeof c.database!=='string'||typeof c.role!=='string'||
    !/^[a-z_][a-z0-9_]{0,62}$/.test(c.database)||!/^[a-z_][a-z0-9_]{0,62}$/.test(c.role)||
    !Number.isSafeInteger(c.databaseOid)||c.databaseOid<1||c.serverMajor!==16||c.schemaSequence!==31||
    typeof c.replicationEnabled!=='boolean')bad();
  return c;
}
/** An absent binding retains the original disposable-only policy. Never infer a
 * live target from the connection string or a database name prefix. */
export function managedTarget():ManagedTarget|undefined {
  const path=process.env.MB_UPDATER_TARGET_FILE;if(!path)return;
  let fd:number|undefined;
  try{
    fd=openSync(path,constants.O_RDONLY|constants.O_NOFOLLOW);const s=fstatSync(fd);
    if(!s.isFile()||s.uid!==process.getuid?.()||(s.mode&0o077)!==0||s.size>16384)bad('target_private_file');
    return validateTarget(JSON.parse(readFileSync(fd,'utf8')));
  }catch(e){if(e instanceof TargetProblem)throw e;bad('target_private_file');}
  finally{if(fd!==undefined)closeSync(fd);}
}
export function assertDatabaseTarget(dsn:string,inspection=false):URL {
  const u=(()=>{try{return new URL(dsn);}catch{return bad('target_connection');}})();
  const c=managedTarget();
  if(!['postgres:','postgresql:'].includes(u.protocol)||u.search||u.hash)bad('target_connection');
  if(!c){
    if(!['localhost','127.0.0.1','[::1]'].includes(u.hostname)||!/^\/musicbrainz_updater_test_[a-z0-9_]+$/.test(u.pathname))bad('lab_target_required');
  }else{
    if(u.hostname.replace(/^\[|\]$/g,'')!==c.host||Number(u.port||5432)!==c.port||
      decodeURIComponent(u.pathname.slice(1))!==c.database||decodeURIComponent(u.username)!==c.role)bad('target_connection');
    if(!inspection&&!c.replicationEnabled)bad('target_replication_disabled');
  }
  return u;
}
export async function verifyTargetConnection(db:Client,inspection=false):Promise<void> {
  const c=managedTarget();
  const rows=(await db.query(`SELECT current_database() name,current_user role,session_user session_role,
    (SELECT oid::int FROM pg_database WHERE datname=current_database()) oid,
    current_setting('server_version_num')::int version`)).rows;
  const r=rows[0];if(rows.length!==1||r.version<160000||r.version>=170000)bad('target_server');
  if(!c){if(!/^musicbrainz_updater_test_[a-z0-9_]+$/.test(r.name))bad('lab_target_required');return;}
  const p=(db as unknown as {connectionParameters:{host:string;port:number;database:string;user:string}}).connectionParameters;
  if(!p||p.host!==c.host||Number(p.port)!==c.port||p.database!==c.database||p.user!==c.role||
    r.name!==c.database||r.oid!==c.databaseOid||r.role!==c.role||r.session_role!==c.role)bad('target_server');
  const replica=(await db.query('SELECT current_schema_sequence schema FROM musicbrainz.replication_control')).rows;
  if(replica.length!==1||replica[0].schema!==c.schemaSequence)bad('target_schema');
  if(!inspection&&!c.replicationEnabled)bad('target_replication_disabled');
}
