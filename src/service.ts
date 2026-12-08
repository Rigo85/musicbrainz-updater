import cron from 'node-cron';
import {setInterval as repeat} from 'node:timers/promises';
export interface ScheduledRunner {run(input:{signal:AbortSignal}):Promise<string>}
import {defaultSchedule,type DailySchedule,validateSchedule} from './config.js';
import {failure} from './diagnostic.js';

export async function serve(coordinator:ScheduledRunner,signal:AbortSignal,
  report:(event:object)=>void,schedule:DailySchedule=defaultSchedule,eventName:'plan'|'replication'='plan'):Promise<void> {
  validateSchedule(schedule);
  let running:Promise<void>|undefined;
  const tick=()=>{
    if(signal.aborted||running)return running;
    running=(async()=>{
      try {report({event:eventName,result:await coordinator.run({signal})});}
      catch(error){if(!signal.aborted)report({event:'failure',...failure(error)});}
    })().finally(()=>{running=undefined;});return running;
  };
  const task=cron.schedule(`${schedule.minute} ${schedule.hour} * * *`,async()=>{await tick();},
    {timezone:schedule.timezone,noOverlap:true});
  try {
    await tick();
    for await(const _ of repeat(300000,undefined,{signal}))await tick();
  } catch(error){if(!signal.aborted)throw error;}
  finally {await task.destroy();await running;}
}
