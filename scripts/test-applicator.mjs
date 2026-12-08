import {spawnSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';
const python=fileURLToPath(new URL('../../.runtime/python/bin/python',import.meta.url));
const result=spawnSync(python,['-B','-m','unittest','discover','-s','python','-p','integration_applicator.py','-v'],{
  cwd:fileURLToPath(new URL('..',import.meta.url)),env:process.env,stdio:'inherit',timeout:150000
});
if(result.error)console.error('applicator_test_process_failed');
process.exitCode=result.status??1;
