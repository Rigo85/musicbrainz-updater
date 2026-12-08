import type {DailySchedule} from './config.js';
import {validateSchedule} from './config.js';

/** Daily occurrence, not an elapsed 24h interval. Repeated DST hours share a key;
 * a skipped local hour is recovered by reconciliation later that same day. */
export function latestOccurrence(now:Date,schedule:DailySchedule):string {
  validateSchedule(schedule);
  const parts=new Intl.DateTimeFormat('en-CA',{
    timeZone:schedule.timezone,year:'numeric',month:'2-digit',day:'2-digit',
    hour:'2-digit',minute:'2-digit',hourCycle:'h23'
  }).formatToParts(now);
  const get=(name:string)=>Number(parts.find(p=>p.type===name)?.value);
  const calendar=new Date(Date.UTC(get('year'),get('month')-1,get('day')));
  if(get('hour')*60+get('minute')<schedule.hour*60+schedule.minute)calendar.setUTCDate(calendar.getUTCDate()-1);
  return `daily:${schedule.timezone}:${String(schedule.hour).padStart(2,'0')}:${String(schedule.minute).padStart(2,'0')}:${calendar.toISOString().slice(0,10)}`;
}
