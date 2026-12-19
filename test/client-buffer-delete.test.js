const test = require('node:test');
const assert = require('node:assert/strict');
const { loadModule, createLogger } = require('./helpers/load-module');
const control = require('../app/libs/tracker-sync').createControl;
const guard = require('../app/libs/buffer-delete-action');

function setup(t, shared = false) {
  const originalNow = Date.now, originalClients = global.runningClient;
  let now = 1800000000000;
  Date.now = () => now;
  t.after(() => { Date.now = originalNow; global.runningClient = originalClients; });
  const logger = createLogger(), calls = [], writes = [], s = { calls, writes, logger, after: {}, reply: {}, signal: control(), advance: ms => { now += ms; } };
  const util = { requestPromise: async (o, browser, d) => {
    const phase = o.url.split('/').pop(); calls.push([phase, d?.timeoutMs, o.formData?.deleteFiles, o.formData?.hashes]);
    assert.equal(browser, false); assert.ok(d.timeoutMs <= 20000 && d.timeoutMs > 0); assert.equal(o.timeout, d.timeoutMs);
    assert.equal(o.followRedirect, false); assert.equal(o.followAllRedirects, false);
    if (s.after[phase]) s.after[phase]();
    return s.reply[phase] || { statusCode: 200, body: '' };
  }, sleep: async ms => { now += ms; s.after.sleep?.(); }, runRecord: async sql => { writes.push(sql); } };
  const cron = { schedule: (_expr, tick) => ({ tick, stop () {} }) };
  s.util = util;
  const qb = loadModule('app/libs/client/qb.js', { '../util': util, '../logger': logger });
  const C = loadModule('app/common/Client.js', { '../libs/client/qb': qb, '../libs/client/de': {}, '../libs/client/tr': {}, '../libs/util': util,
    '../libs/logger': logger, '../libs/redis': {}, 'node-cron': cron, './Push': {}, '../libs/queues/ClientTaskQueue': {}, moment: () => ({ unix: () => now/1000, startOf: () => ({ unix: () => Math.floor(now / 86400000) * 86400 }) }) });
  const target = { hash:'one', size:100, name:'same', savePath:'/private/folder', addedTime:1, uploaded:0, downloaded:10, state:'stalledDL', progress:0.1, tags:'' };
  const peer = { ...target, hash:'two', addedTime:2 };
  const rule = { id:'r', type:'javascript', guardedBufferDelete:true, deleteNum:1,
    code:`(m,t)=>{if(t.hash!=='one')return false;m.registerDeletePermit({eventId:'issued-once',hash:t.hash,reason:'synthetic',sampleTime:1800000000,maxAgeSeconds:20,deleteFilesPlanned:${!shared}});return true}` };
  const client = Object.assign(Object.create(C.prototype), { id:'c', alias:'synthetic', _client:{type:'qBittorrent'},client:qb,
    clientUrl:'http://mock.invalid',cookie:'test',maindata:{clientId:'c',torrents:shared?[target,peer]:[target],freeSpaceOnDisk:1000},status:true,
    lastMaindataSuccessTime:now/1000,lastMaindataRequestStartedAt:now-5,deleteRuleExecutionId:0,deleteRules:[rule],rejectDeleteRules:[],
    ntf:{deleteTorrent:async()=>{},reannounceTorrent:async()=>{}},pausedTorrentHashes:[] });
  global.runningClient = { c:client };
  Object.assign(s,{client,target,rule,run:()=>client.autoDelete(s.signal),audit:()=>logger.entries.filter(e=>String(e.args[0]).startsWith('BUFFER_DELETE_ACTION ')).map(e=>JSON.parse(e.args[0].split('BUFFER_DELETE_ACTION ')[1]))}); return s;
}
for (const shared of [false,true]) test('guarded native lifecycle, accepted then recorded, correct shared-file flag: '+shared, async t=>{
  const s = setup(t, shared);
  if (shared) s.reply.delete = { statusCode: 204, body: '' };
  await s.run();
  assert.deepEqual(s.calls, [['reannounce', 20000, undefined, 'one'], ['delete', 18000, String(!shared), 'one']]);
  assert.equal(s.writes.length,2);
  assert.deepEqual(s.audit().map(a=>[a.eventId,a.outcome]),[['issued-once','accepted']]);
  assert.ok(!JSON.stringify(s.audit()).includes('/private/')); await s.run();assert.equal(s.calls.length,2);
});
for (const [version, pause] of [['2.9.3', 'pause'], ['2.15.1', 'stop']]) {
  test('unguarded qB delete still uses the native ' + pause + ' endpoint first', async () => {
    const calls = [];
    const qb = loadModule('app/libs/client/qb.js', { '../logger': createLogger(), '../util': {
      requestPromise: async o => {
        const phase = o.url.split('/').pop(); calls.push([phase, o.formData?.hashes]);
        return { statusCode: 200, body: phase === 'webapiVersion' ? version : '' };
      }
    } });
    await qb.deleteTorrent('http://mock.invalid', 'session', 'target', false);
    assert.deepEqual(calls, [['webapiVersion', undefined], [pause, 'target'], ['delete', 'target']]);
  });
}
for (const [label, mutate] of [
  ['timeout',s=>s.advance(20000)],['unhealthy',s=>{s.client.status=false;}],['reloaded rule',s=>{s.client.deleteRules=[{...s.rule}];}],
  ['new snapshot',s=>{s.client.maindata={...s.client.maindata};}],['new companion',s=>s.client.maindata.torrents.push({...s.target,hash:'new'})],
  ['target protected',s=>{s.target.tags='keep';}],['resource recovered',s=>{s.client.maindata.freeSpaceOnDisk+=500;}],['end of queue slice',s=>s.signal.abort('timeout')]
]) test('no pause/delete or success records after '+label,async t=>{ const s=setup(t);s.after.sleep=()=>mutate(s);await s.run();
  assert.deepEqual(s.calls.map(c=>c[0]),['reannounce']);assert.equal(s.writes.length,0);assert.equal(s.audit()[0].outcome,'skipped'); });
test('the native permit cannot issue a stop or a second delete', t => {
  const s = setup(t);
  const action = guard.create(s.client, s.rule, s.target, {
    eventId: 'single', hash: s.target.hash, sampleTime: s.client.lastMaindataSuccessTime,
    maxAgeSeconds: 20, deleteFilesPlanned: true
  }, s.signal);
  action.request('reannounce');
  assert.throws(() => action.request('pause'), { code: 'invalid-action-phase' });
  assert.equal(s.client.bufferDeletePending.size, 0);
  action.request('delete');
  assert.throws(() => action.request('delete'), { code: 'invalid-action-phase' });
});
test('a new companion at the final wire boundary vetoes delete without a prior stop', async t => {
  const s = setup(t), send = s.client.client.deleteTorrent;
  s.client.client.deleteTorrent = (...args) => {
    s.client.maindata.torrents.push({ ...s.target, hash: 'late-peer' });
    return send(...args);
  };
  await s.run();
  assert.deepEqual(s.calls.map(c => c[0]), ['reannounce']);
  assert.equal(s.audit()[0].code, 'target-or-sharing-changed');
  assert.equal(s.client.bufferDeletePending.size, 0);
});
test('a delete timeout never strands the task via a prior stop, retries it or resumes a manual stop', async t => {
  const s = setup(t);
  let inFlight;
  s.after.delete = () => {
    inFlight = s.client.bufferDeletePending.get('one')?.endedAt;
    s.advance(18000);
    throw Object.assign(new Error('deadline'), { code: 'ETIMEDOUT' });
  };
  await s.run();
  assert.deepEqual(s.calls.map(c => c[0]), ['reannounce', 'delete']);
  assert.equal(inFlight, Infinity);
  assert.deepEqual(s.audit().map(a => [a.phase, a.outcome, a.code]), [['delete', 'uncertain', 'ETIMEDOUT']]);
  assert.equal(s.writes.length, 0);
  const held = s.client.bufferDeletePending;
  assert.equal(held.get('one').endedAt, Date.now());
  s.client.lastMaindataRequestStartedAt = Date.now();
  guard.reconcile(s.client); assert.ok(held.has('one'));
  s.client.lastMaindataRequestStartedAt++; s.target.state = 'stoppedDL';
  await s.run(); assert.ok(held.has('one'));
  s.client.maindata.torrents = []; guard.reconcile(s.client); assert.equal(held.size, 0);
  assert.equal(s.calls.length, 2);
});
test('a fresh active poll releases an uncertain target without replaying the old request', async t => {
  const s = setup(t);
  s.reply.delete = { statusCode: 500, body: '' };
  await s.run();
  assert.ok(s.client.bufferDeletePending.has('one'));
  s.client.lastMaindataRequestStartedAt = Date.now() + 1;
  guard.reconcile(s.client);
  assert.equal(s.client.bufferDeletePending.size, 0);
  assert.deepEqual(s.calls.map(c => c[0]), ['reannounce', 'delete']);
});
for (const [stage,res,result] of [['reannounce',{statusCode:403,body:'Forbidden'},'skipped'],['delete',{statusCode:200,body:'<html>Login</html>'},'uncertain'],['delete',{statusCode:500,body:''},'uncertain']]) {
  test('unconfirmed HTTP response is not a successful delete: '+stage,async t=>{
    const s=setup(t);s.reply[stage]=res;await s.run();assert.equal(s.audit()[0].outcome,result);assert.equal(s.writes.length,0);
    assert.equal(s.calls[s.calls.length-1][0],stage);
  });
}
test('actual queue timeout cancels a pending action without permitting the late continuation to pause/delete',async t=>{
  const s=setup(t), timers=[];
  const Queue=loadModule('app/libs/queues/ClientTaskQueue.js',{'../redis':{TaskQueue:class {}},'../logger':s.logger},
    {setTimeout:(cb,ms)=>{const timer={cb,ms};timers.push(timer);return timer;},clearTimeout:()=>{}});
  let release, signal;
  s.client.client.reannounceTorrent=async (_url,_cookie,_hash,action)=>{signal=action.request('reannounce').signal;await new Promise(resolve=>{release=resolve;});};
  const queue=new Queue();const pending=queue.executeTask({data:{clientId:'c',action:'autoDelete'}});
  await new Promise(resolve=>setImmediate(resolve));const timer=timers.find(t=>t.ms===300000);assert.ok(timer);timer.cb();await pending;
  assert.equal(signal.aborted,true);release();await new Promise(resolve=>setImmediate(resolve));
  assert.equal(s.calls.length,0);assert.equal(s.writes.length,0);assert.equal(s.audit()[0].outcome,'skipped');
});

test('a reloaded fitTime timer ticking between reannounce and delete waits for the client queue', async t => {
  const s = setup(t), timers = [];
  const Queue = loadModule('app/libs/queues/ClientTaskQueue.js', { '../redis': { TaskQueue: class {} }, '../logger': s.logger },
    { setTimeout: (cb, ms) => { const timer = { cb, ms }; timers.push(timer); return timer; }, clearTimeout: () => {} });
  const q = new Queue();
  q.fastQueue.enqueue = data => q.executeTask({ data });
  const timed = { id: 'timed', type: 'normal', fitTime: 10, conditions: [{ key: 'state', compareType: 'equals', value: 'stalledDL' }] };
  s.util.listDeleteRule = () => [{ ...s.rule }, { ...timed }];
  Object.assign(s.client, { taskQueue: q, fitTime: {}, _deleteRules: ['r', 'timed'], _rejectDeleteRules: [] });
  s.client.reloadDeleteRule();
  const rule = s.client.deleteRules.find(r => r.id === 'timed');
  s.after.sleep = () => { s.advance(3000); rule.fitTimeJob.tick(); };
  await q.executeTask({ data: { clientId: 'c', action: 'autoDelete' } });
  assert.deepEqual(s.audit().map(a => [a.phase, a.outcome]), [['delete', 'accepted']]);
  assert.deepEqual(s.calls.map(c => c[0]), ['reannounce', 'delete']);
  assert.equal(s.client.fitTime.timed.one, undefined);
  const retry = timers.find(timer => timer.ms === q.busyRetryDelayMs);
  assert.ok(retry); retry.cb(); await new Promise(resolve => setImmediate(resolve));
  assert.equal(s.client.fitTime.timed.one, Date.now() / 1000);
});

test('a queued tick uses the currently bound fitTime rule and ignores removed or disabled rules', async () => {
  const Queue = loadModule('app/libs/queues/ClientTaskQueue.js', { '../redis': { TaskQueue: class {} }, '../logger': createLogger() });
  const q = new Queue(), used = [], current = { id: 'r', fitTime: 20 };
  const client = { deleteRules: [current], flashFitTime: r => used.push(r) };
  const params = { rule: { id: 'r', fitTime: 10 } };
  await q.executeFlashFitTime(client, params);
  client.deleteRules = [{ id: 'r' }]; await q.executeFlashFitTime(client, params);
  client.deleteRules = []; await q.executeFlashFitTime(client, params);
  assert.deepEqual(used, [current]);
});

test('missing permit and expired reannounce never fall back to legacy delete', async t => {
  const s = setup(t);
  s.after.reannounce = () => s.advance(20000);
  await s.run();
  assert.deepEqual(s.calls.map(c => c[0]), ['reannounce']);
  assert.equal(s.audit()[0].outcome, 'skipped');
  assert.equal(s.client.bufferDeletePending.size, 0);
  s.rule.code = '()=>true'; await s.run();
  assert.equal(s.calls.length, 1); assert.equal(s.audit().slice(-1)[0].code, 'invalid-permit');
});
