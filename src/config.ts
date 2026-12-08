import {assertDatabaseTarget} from './target.js';
import {open} from 'node:fs/promises';
import {constants} from 'node:fs';

export interface DailySchedule { hour:number; minute:number; timezone:string }
export const defaultSchedule:DailySchedule={hour:4,minute:0,timezone:'America/Lima'};
export function validateSchedule(value:DailySchedule):DailySchedule {
  if(!Number.isInteger(value.hour)||value.hour<0||value.hour>23||
    !Number.isInteger(value.minute)||value.minute<0||value.minute>59)throw Error('invalid_schedule');
  new Intl.DateTimeFormat('en',{timeZone:value.timezone}).format();
  return value;
}
/** Disposable-only helper retained for explicit laboratory callers and tests. */
export function assertLabTarget(connectionString:string):URL {
  let url:URL;
  try { url=new URL(connectionString); } catch { throw Error('invalid_database_target'); }
  if(!['postgresql:','postgres:'].includes(url.protocol)||
     !['127.0.0.1','localhost','[::1]'].includes(url.hostname)||
     !/^\/musicbrainz_updater_test_[a-z0-9_]+$/.test(url.pathname)||
     url.search||url.hash)throw Error('lab_target_required');
  return url;
}
export async function readPrivateText(path:string):Promise<string> {
  const file=await open(path,constants.O_RDONLY|constants.O_NOFOLLOW);
  try {
    const stat=await file.stat();
    if(!stat.isFile()||(stat.mode&0o077)!==0||stat.size>16384||stat.uid!==process.getuid?.())throw Error('private_file_required');
    return (await file.readFile('utf8')).trim();
  } finally { await file.close(); }
}

export async function readConnectionFile(path:string):Promise<string> {
  const value=await readPrivateText(path);assertDatabaseTarget(value);return value;
}
