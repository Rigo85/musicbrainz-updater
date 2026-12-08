import {spawn} from 'node:child_process';
export const musicbrainzSigner='D5E63B4BDCCE195642948684B8FC2375C777580F';
export interface SignatureProof {signer:string;signatureSha256:string}
export type SignatureVerifier=(path:string,signature:Buffer,signal:AbortSignal)=>Promise<SignatureProof>;
export function pythonSignatureVerifier(python:string,script:string):SignatureVerifier {
  return async(path,signature,signal)=>{
    signal.throwIfAborted();
    if(!signature.length||signature.length>65536)throw Error('signature_missing');
    return new Promise((resolve,reject)=>{
      const child=spawn(python,['-E','-s','-B',script],{detached:true,stdio:['pipe','pipe','ignore'],env:{PATH:'/usr/bin:/bin',LANG:'C'}});
      let output='',failed:string|undefined;
      const stop=(code:string)=>{failed??=code;if(child.pid){try{process.kill(-child.pid,'SIGKILL');}catch{}}};
      const cancel=()=>stop('cancelled');
      const timer=setTimeout(()=>stop('signature_timeout'),25000);
      signal.addEventListener('abort',cancel,{once:true});if(signal.aborted)cancel();
      child.on('error',()=>{failed??='signature_unavailable';});
      child.stdin.on('error',()=>{});
      child.stdout.on('data',data=>{output+=data.toString();if(output.length>8192)stop('signature_invalid');});
      child.on('close',code=>{
        clearTimeout(timer);signal.removeEventListener('abort',cancel);
        if(failed){reject(Error(failed));return;}
        try {
          const value=JSON.parse(output);
          if(code===0&&value.signer===musicbrainzSigner&&/^[a-f0-9]{64}$/.test(value.signatureSha256)) {resolve(value);return;}
          const safe=['signature_missing','signature_invalid','signature_keyring','signature_timeout','signature_unavailable','signature_packet'];
          reject(Error(safe.includes(value.error)?value.error:'signature_invalid'));
        }catch{reject(Error('signature_invalid'));}
      });
      child.stdin.end(JSON.stringify({path,signature:signature.toString('base64')}));
    });
  };
}
