import {createHash} from 'node:crypto';
import type {Client} from 'pg';

const functionNames=['hirmos_mb_search.album_key_v1(text)','hirmos_mb_search.key_v1(text)','musicbrainz.musicbrainz_unaccent(text)'];
const indexNames=['hirmos_artist_alias_v1','hirmos_artist_credit_v1','hirmos_artist_name_v1','hirmos_release_name_v1'];
export class VerificationProblem extends Error {
  constructor(readonly code:string){super(code);}
}
export interface ProfileBaseline {
  revision:string;generation:string;schema:number;sequence:string;
  functions:Record<string,string>;indexes:Record<string,string>;collationVersion:string|null;
}
export const writerLock='hirmos-mb-sql-reader';
export function canonical(value:unknown):string {
  if(Array.isArray(value))return '['+value.map(canonical).join(',')+']';
  if(value&&typeof value==='object')return '{'+Object.keys(value).sort().map(k=>JSON.stringify(k)+':'+canonical((value as Record<string,unknown>)[k])).join(',')+'}';
  return JSON.stringify(value);
}
export const fingerprint=(value:unknown)=>createHash('sha256').update(canonical(value)).digest('hex');
function hashMap(value:unknown,names:string[]):value is Record<string,string> {
  return !!value&&typeof value==='object'&&!Array.isArray(value)&&
    canonical(Object.keys(value).sort())===canonical(names)&&Object.values(value).every(v=>typeof v==='string'&&/^[a-f0-9]{32}$/.test(v));
}
export function checkedBaseline(value:unknown):ProfileBaseline {
  const p=value as ProfileBaseline|null;
  if(!p||typeof p!=='object'||canonical(Object.keys(p).sort())!==canonical(['collationVersion','functions','generation','indexes','revision','schema','sequence'])||
    p.revision!=='mb-sql-v1'||p.schema!==31||typeof p.generation!=='string'||!/^[a-f0-9-]{36}$/.test(p.generation)||
    typeof p.sequence!=='string'||!/^\d+$/.test(p.sequence)||!hashMap(p.functions,functionNames)||!hashMap(p.indexes,indexNames)||
    p.collationVersion!==null&&typeof p.collationVersion!=='string')throw new VerificationProblem('verification_missing_baseline');
  return p;
}
export async function currentProfile(db:Client,lock=false):Promise<{baseline:ProfileBaseline;ready:boolean}> {
  const rows=(await db.query(`SELECT revision,generation::text,schema_sequence,replication_sequence::text,
    ready,function_hashes,index_hashes,collation_version FROM hirmos_mb_search.profile WHERE singleton ${lock?'FOR UPDATE':''}`)).rows;
  if(rows.length!==1)throw new VerificationProblem('verification_profile_missing');
  const p=rows[0];
  const baseline=checkedBaseline({revision:p.revision,generation:p.generation,schema:p.schema_sequence,
    sequence:p.replication_sequence,functions:p.function_hashes,indexes:p.index_hashes,collationVersion:p.collation_version});
  if(typeof p.ready!=='boolean')throw new VerificationProblem('verification_profile_missing');
  return {baseline,ready:p.ready};
}
/** Compare against the installed contract, never replace its hashes with live ones.
 * No MusicBrainz data scans, index rebuilds or profile/schema installation. */
export async function validateStructure(db:Client,p:ProfileBaseline):Promise<void> {
  const version=(await db.query("SELECT current_setting('server_version_num')::int version")).rows[0].version;
  if(version<160000||version>=170000)throw new VerificationProblem('verification_server_version');
  const functions=(await db.query(`SELECT name,md5(pg_get_functiondef(to_regprocedure(name))) hash
    FROM unnest($1::text[]) name`,[functionNames])).rows;
  if(functions.length!==3||functions.some(f=>f.hash!==p.functions[f.name]))throw new VerificationProblem('verification_functions');
  const indexes=(await db.query(`SELECT c.relname name,md5(pg_get_indexdef(c.oid)) hash,i.indisvalid,i.indisready,i.indislive
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_index i ON i.indexrelid=c.oid
    WHERE n.nspname='musicbrainz' AND c.relname=ANY($1::text[])`,[indexNames])).rows;
  if(indexes.length!==4||indexes.some(i=>!i.indisvalid||!i.indisready||!i.indislive||i.hash!==p.indexes[i.name]))throw new VerificationProblem('verification_indexes');
  const c=(await db.query(`SELECT datcollversion recorded,pg_database_collation_actual_version(oid) actual
    FROM pg_database WHERE datname=current_database()`)).rows[0];
  if(!c||c.actual!==p.collationVersion||c.recorded!==c.actual)throw new VerificationProblem('verification_collation');
}
/** Caller holds coordinator exclusion and an SQL transaction. */
export async function captureReadyProfile(db:Client,schema:number,sequence:string):Promise<ProfileBaseline|null> {
  if(!(await db.query('SELECT pg_try_advisory_xact_lock(hashtextextended($1,0)) locked',[writerLock])).rows[0].locked)return null;
  await db.query("SET LOCAL search_path=pg_catalog");
  const p=await currentProfile(db,true);
  if(!p.ready||p.baseline.schema!==schema||p.baseline.sequence!==sequence)throw new VerificationProblem('verification_initial_profile');
  await validateStructure(db,p.baseline);return p.baseline;
}
