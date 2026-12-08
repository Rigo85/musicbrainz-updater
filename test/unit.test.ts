import test from 'node:test';
import {scopeOf} from '../src/replication-cycle.js';
import assert from 'node:assert/strict';
import {mkdtemp,writeFile,chmod,symlink,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {latestOccurrence} from '../src/schedule.js';
import {assertLabTarget,defaultSchedule,readConnectionFile,validateSchedule} from '../src/config.js';
import {failure,retryDelay} from '../src/diagnostic.js';
import {serve} from '../src/service.js';
import type {Coordinator} from '../src/coordinator.js';

test('daily reconciliation coalesces missing days and keeps same occurrence at restart',()=>{
  assert.match(latestOccurrence(new Date('2026-12-07T08:59:59Z'),defaultSchedule),/2026-12-06$/);
  const key=latestOccurrence(new Date('2026-12-07T09:00:00Z'),defaultSchedule);
  assert.match(key,/2026-12-07$/);
  assert.equal(latestOccurrence(new Date('2026-12-08T03:00:00Z'),defaultSchedule),key);
});
test('DST repeated hour has one occurrence; missing hour recovers later',()=>{
  const schedule={hour:1,minute:30,timezone:'America/New_York'};
  assert.equal(latestOccurrence(new Date('2026-11-01T05:30:00Z'),schedule),latestOccurrence(new Date('2026-11-01T06:30:00Z'),schedule));
  assert.match(latestOccurrence(new Date('2026-03-08T07:00:00Z'),{...schedule,hour:2}),/2026-03-08$/);
});
test('configuration rejects live targets, overrides, malformed schedules',()=>{
  assertLabTarget('postgres://user:secret@127.0.0.1:55448/musicbrainz_updater_test_unit');
  for(const s of ['postgres://u@remote/musicbrainz_updater_test_a','postgres://u@127.0.0.1/hirmos',
    'postgres://u@127.0.0.1/musicbrainz_updater_test_a?host=remote','https://localhost/musicbrainz_updater_test_a'])assert.throws(()=>assertLabTarget(s));
  assert.throws(()=>validateSchedule({...defaultSchedule,hour:24}));
  assert.throws(()=>validateSchedule({...defaultSchedule,timezone:'Invalid/Zone'}));
});
test('connection file must be private regular owned file and not symlink',async()=>{
  const dir=await mkdtemp(join(tmpdir(),'mb-updater-config-')),file=join(dir,'db.secret');
  try {
    const dsn='postgres://user:secret@127.0.0.1/musicbrainz_updater_test_unit';
    await writeFile(file,dsn,{mode:0o600});assert.equal(await readConnectionFile(file),dsn);
    await symlink(file,join(dir,'link'));await assert.rejects(readConnectionFile(join(dir,'link')));
    await chmod(file,0o644);await assert.rejects(readConnectionFile(file));
  } finally {await rm(dir,{recursive:true,force:true});}
});
test('diagnostic never persists URL/token/error message; finite backoff',()=>{
  const e=Object.assign(Error('postgres://password@host token=SECRET'),{code:'08006'});
  assert.deepEqual(failure(e),{code:'sql_08006',retryable:true});
  assert.equal(failure(Object.assign(Error('SECRET'),{code:'42501'})).retryable,false);
  assert.equal(failure(Error('SECRET')).code,'unexpected_failure');
  assert.equal(failure(new DOMException('SECRET','AbortError')).retryable,false);
  assert.equal(retryDelay(4,()=>0),4000);assert.equal(retryDelay(40,()=>1),60000);
});
test('service stops and waits for in-flight work on abort',async()=>{
  const abort=new AbortController(),events:object[]=[];
  let called=0;
  const coordinator={run:async()=>{called++;abort.abort();return 'paused';}} as unknown as Coordinator;
  await serve(coordinator,abort.signal,event=>events.push(event));
  assert.equal(called,1);assert.deepEqual(events,[{event:'plan',result:'paused'}]);
});

test('CD-stub exclusion does not exclude the core releases, tracks or recordings',()=>{
  const core=['musicbrainz.replication_control','musicbrainz.release','musicbrainz.track','musicbrainz.recording'];
  assert.deepEqual(scopeOf(core),[...core].sort());
  for(const table of ['release_raw','track_raw','cdtoc_raw']){
    assert.throws(()=>scopeOf([...core,'musicbrainz.'+table]),/invalid_cycle_request/);
  }
});
