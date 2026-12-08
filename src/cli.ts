import {preflight} from './preflight.js';
import {pythonSignatureVerifier} from './packet-signature.js';
import {recoverStorage} from './storage-recovery.js';
import {randomUUID} from 'node:crypto';
import {DailyCoordinator} from './daily-coordinator.js';
import {defaultSchedule} from './config.js';
import {Coordinator} from './coordinator.js';
import {readConnectionFile,readPrivateText} from './config.js';
import {failure} from './diagnostic.js';
import {serve} from './service.js';
import {ReplicationCycle} from './replication-cycle.js';
import {pythonValidator} from './packet-validator.js';
import {publishLabCycle} from './publication.js';
import {fileURLToPath} from 'node:url';

const help=`MusicBrainz Updater — explicit managed targets or disposable labs
Commands: preflight | serve --standby | recovery-plan <check-id> | recover-storage <check-id> <review-key> | status | pause | resume | plan [idempotency-key] | lab-cycle | lab-publish <cycle-id> | run-once [key] | serve --plan-only|--replicate
Requires MB_UPDATER_DATABASE_URL_FILE (0600). Managed replicas also require MB_UPDATER_TARGET_FILE.
Managed replication is denied unless replicationEnabled is true; standby is read-only.
lab-cycle requires MB_UPDATER_LAB_CONFIG_FILE; managed targets require explicit activation.
serve --replicate and run-once discover the next feed sequence within the bound target.
Automatic configuration must omit explicit target/key. Install all schemas explicitly.`;
async function main(){
  const [command,...args]=process.argv.slice(2);
  if(!command||command==='--help'){console.log(help);return;}
  if(command==='preflight'||command==='serve'&&args[0]==='--standby'){
    if(command==='preflight'&&args.length||command==='serve'&&args.length!==1)throw Error('invalid_command');
    const path=process.env.MB_UPDATER_DATABASE_URL_FILE,config=process.env.MB_UPDATER_LAB_CONFIG_FILE;
    if(!path||!config)throw Error('connection_file_required');
    const abort=new AbortController(),stop=()=>abort.abort();process.once('SIGTERM',stop);process.once('SIGINT',stop);
    try{
      if(command==='preflight')console.log(JSON.stringify(await preflight(path,config,abort.signal)));
      else await serve({async run({signal}){const state=await preflight(path,config,signal);console.log(JSON.stringify({event:'preflight',...state}));return 'standby';}},abort.signal,e=>console.log(JSON.stringify(e)));
    }finally{process.removeListener('SIGTERM',stop);process.removeListener('SIGINT',stop);}
    return;
  }
  if(!['status','pause','resume','plan','serve','lab-cycle','lab-publish','run-once','recovery-plan','recover-storage'].includes(command)||
    command==='serve'&&(args.length!==1||!['--plan-only','--replicate'].includes(args[0]??''))||
    ['plan','run-once'].includes(command)&&args.length>1||['lab-publish','recovery-plan'].includes(command)&&args.length!==1||command==='recover-storage'&&args.length!==2||!['serve','plan','lab-publish','run-once','recovery-plan','recover-storage'].includes(command)&&args.length)throw Error('invalid_command');
  const path=process.env.MB_UPDATER_DATABASE_URL_FILE;if(!path)throw Error('connection_file_required');
  const coordinator=new Coordinator(await readConnectionFile(path));
  const abort=new AbortController();
  const stop=()=>abort.abort();process.once('SIGTERM',stop);process.once('SIGINT',stop);
  try {
    if(['lab-cycle','run-once','recovery-plan','recover-storage'].includes(command)||command==='serve'&&args[0]==='--replicate'){
      const configPath=process.env.MB_UPDATER_LAB_CONFIG_FILE;if(!configPath)throw Error('lab_config_required');
      const c=JSON.parse(await readPrivateText(configPath));
      const token=await readPrivateText(c.tokenFile);
      const settings={databaseFile:path,requireMirrorScope:true,python:c.python,upstream:c.upstream,...(c.storage!==undefined?{storage:c.storage}:{}),...(c.publish!==undefined?{publish:c.publish}:{}),
        applyScript:fileURLToPath(new URL('../../python/apply_cli.py',import.meta.url)),
        download:{directory:c.cache,token,verifySignature:pythonSignatureVerifier(c.python,fileURLToPath(new URL('../../python/verify_signature_cli.py',import.meta.url))),validate:pythonValidator(c.python,fileURLToPath(new URL('../../python/validate_packet_cli.py',import.meta.url)))}};
      if(command==='recovery-plan'||command==='recover-storage'){
        console.log(JSON.stringify(await recoverStorage(settings,c.scope,args[0]!,{signal:abort.signal,...(command==='recover-storage'?{reviewKey:args[1]!}:{})})));
      } else if(command==='lab-cycle'){
        const result=await new ReplicationCycle(settings).run({key:c.key,schema:c.schema,target:c.target,scope:c.scope},abort.signal);
        console.log(JSON.stringify({result,published:result==='published'}));
      } else {
        if(c.target!==undefined||c.key!==undefined)throw Error('automatic_config_has_target');
        const schedule=c.schedule??defaultSchedule,daily=new DailyCoordinator(settings,c.scope,schedule);
        if(command==='serve')await serve(daily,abort.signal,event=>console.log(JSON.stringify(event)),schedule,'replication');
        else {const key=args[0]??randomUUID();console.log(JSON.stringify({key,result:await daily.run({signal:abort.signal,manualKey:key})}));}
      }
    }
    else if(command==='lab-publish'){
      const result=await publishLabCycle(path,args[0]!,abort.signal);console.log(JSON.stringify({result,published:result==='published'}));
    }
    else if(command==='serve')await serve(coordinator,abort.signal,event=>console.log(JSON.stringify(event)));
    else if(command==='status')console.log(JSON.stringify(await coordinator.status(),null,2));
    else if(command==='pause'||command==='resume'){await coordinator.pause(command==='pause');console.log(JSON.stringify({paused:command==='pause'}));}
    else console.log(JSON.stringify({result:await coordinator.run({signal:abort.signal,...(args[0]?{manualKey:args[0]}:{})})}));
  } finally {process.removeListener('SIGTERM',stop);process.removeListener('SIGINT',stop);}
}
main().catch(error=>{console.error(JSON.stringify({event:'command_failed',...failure(error)}));process.exitCode=1;});
