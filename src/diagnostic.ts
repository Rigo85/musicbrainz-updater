const recoverableSql=new Set(['40001','40P01','55P03','57014','57P01','57P02','57P03','53300']);
export function failure(error:unknown):{code:string;retryable:boolean} {
  // Never persist raw message, stack, URL or object: pg errors can contain DSNs.
  const code=(error as {code?:unknown}|null)?.code;
  if(typeof code==='string'&&/^[0-9A-Z]{5}$/.test(code))return {
    code:`sql_${code}`,retryable:code.startsWith('08')||recoverableSql.has(code)
  };
  if(typeof code==='string'&&['ECONNRESET','ECONNREFUSED','ETIMEDOUT','EPIPE','ENETUNREACH','EAI_AGAIN'].includes(code))return {code:`network_${code}`,retryable:true};
  if(error instanceof Error&&error.constructor.name==='VerificationProblem'&&typeof code==='string'&&/^verification_[a-z_]{1,50}$/.test(code))return {code,retryable:false};
  if(error instanceof Error&&error.constructor.name==='RecoveryProblem'&&typeof code==='string'&&/^recovery_[a-z_]{1,40}$/.test(code))return {code,retryable:false};
  if(error instanceof Error&&error.constructor.name==='StorageProblem'&&typeof code==='string'&&/^guard_[a-z_]{1,40}$/.test(code))return {code,retryable:false};
  if(error instanceof Error&&error.constructor.name==='TargetProblem'&&typeof code==='string'&&/^(target_[a-z_]{1,40}|lab_target_required)$/.test(code))return {code,retryable:false};
  if(error instanceof Error&&error.name==='AbortError')return {code:'cancelled',retryable:false};
  if(error instanceof Error&&['guard_configuration','invalid_command','connection_file_required','private_file_required','lab_target_required','invalid_schedule','invalid_database_target','automatic_config_has_target','scheduled_publication_required','lab_config_required','invalid_manual_key','check_receipt_mismatch','invalid_replica_checkpoint','scope_changed'].includes(error.message))return {code:error.message,retryable:false};
  return {code:'unexpected_failure',retryable:false};
}
export function retryDelay(attempt:number,random:()=>number=Math.random):number {
  return Math.floor(Math.min(60000,1000*2**Math.max(0,attempt-1))*(0.5+random()*0.5));
}
