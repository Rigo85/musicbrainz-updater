import {spawn} from 'node:child_process';
import type {Validator,PacketManifest} from './downloader.js';

export function pythonValidator(python:string,script:string):Validator {
  return async(path,schema,sequence,signal)=>new Promise<PacketManifest>((resolve,reject)=>{
    signal.throwIfAborted();
    const child=spawn(python,['-B',script,path,String(schema),String(sequence)],{stdio:['ignore','pipe','ignore'],signal});
    let text='',settled=false;
    const fail=()=>{if(!settled){settled=true;reject(Error('packet_validation_failed'));}child.kill('SIGKILL');};
    const timer=setTimeout(fail,60000);timer.unref();
    child.on('error',fail);
    child.stdout.on('data',chunk=>{text+=chunk.toString();if(text.length>8192)fail();});
    child.on('close',code=>{
      clearTimeout(timer);if(settled)return;settled=true;
      try {
        const result=JSON.parse(text);
        if(code!==0){
          const safe=['invalid_archive','missing_required_member','duplicate_member','extended_header_not_supported','unexpected_member','member_size_limit','metadata_size_limit','invalid_schema','schema_mismatch','compressed_size_limit','expanded_size_limit','unsupported_mirror_version','packet_sequence_mismatch'];
          reject(Error(safe.includes(result.error)?'invalid_packet_'+result.error:'packet_validation_failed'));return;
        }
        if(result.schema!==schema||result.sequence!==sequence||!/^[a-f0-9]{64}$/.test(result.sha256)||!Number.isSafeInteger(result.compressedBytes)||result.compressedBytes<1)throw Error('invalid_validation_manifest');
        resolve(result);
      } catch {reject(Error('packet_validation_failed'));}
    });
  });
}
