const assert = require('node:assert/strict');
const test = require('node:test');
const { loadModule, createLogger } = require('./helpers/load-module');

function setup (t, rss = async () => {}) {
  const logger = createLogger();
  const timers = [];
  const cleared = new Set();
  const enqueued = [];
  class TaskQueue {
    constructor (name, options) { Object.assign(this, options); }
    logTaskFailure () {}
    async enqueue (...args) { enqueued.push(args); return 'queued'; }
  }
  const Queue = loadModule('app/libs/queues/RssTaskQueue.js', {
    '../redis': { TaskQueue },
    '../logger': logger
  }, {
    setTimeout: (callback, ms) => {
      const timer = { callback, ms };
      timers.push(timer);
      return timer;
    },
    clearTimeout: timer => cleared.add(timer)
  });
  const previous = global.runningRss;
  t.after(() => { global.runningRss = previous; });
  const instance = { alias: 'Test RSS', isRunning: false, addCount: 3, rss };
  global.runningRss = { test: instance };
  const queue = new Queue();
  const task = action => ({ id: 'test-job', timestamp: Date.now() - 2000, data: { rssId: 'test', action } });
  return { queue, instance, task, timers, cleared, enqueued, logger };
}

test('real fetch success clears source failures and releases the timeout timer', async t => {
  const { queue, instance, task, timers, cleared, logger } = setup(t);
  queue.recordRssFailure('test');
  await queue.executeTask(task('fetchRss'));
  assert.equal(queue.failedRssSources.has('test'), false);
  assert.equal(instance.isRunning, false);
  assert.equal(timers[0].ms, 300000);
  assert.ok(cleared.has(timers[0]));
  assert.ok(logger.entries.some(entry => entry.level === 'info' && /排队耗时=/.test(entry.args[0])));
});

test('fetch errors count as failures; clearCount does not reset consecutive source failures', async t => {
  const { queue, instance, task, timers, cleared } = setup(t, async () => { throw new Error('invalid RSS'); });
  await queue.executeTask(task('fetchRss'));
  assert.equal(queue.failedRssSources.get('test').count, 1);
  assert.equal(instance.isRunning, false);
  await queue.executeTask(task('clearCount'));
  assert.equal(instance.addCount, 0);
  assert.equal(queue.failedRssSources.get('test').count, 1);
  assert.ok(timers.every(timer => cleared.has(timer)));
});

function outage (t) {
  const original = Date.now;
  let now = 1800000000000;
  Date.now = () => now;
  t.after(() => { Date.now = original; });
  let attempts = 0;
  const fail = async () => { attempts++; throw new Error('HTTP 502'); };
  const h = setup(t, fail);
  const fetch = async (count = 1, rssId = 'test') => {
    for (let i = 0; i < count; i++) {
      const job = h.task('fetchRss');
      job.data.rssId = rssId;
      await h.queue.executeTask(job);
    }
  };
  return { ...h, fail, fetch, attempts: () => attempts, advance: ms => { now += ms; } };
}

test('every five failures block for 10/30/60/120 minutes, capped; skipped work cannot extend the deadline', async t => {
  const { queue, fetch, advance, attempts, enqueued, logger } = outage(t);
  const data = { rssId: 'test', action: 'fetchRss' };
  for (const [round, minutes] of [10, 30, 60, 120, 120].entries()) {
    const level = Math.min(round + 1, 4);
    await fetch(4);
    assert.equal(queue.isRssBlocked('test'), false);
    assert.deepEqual(queue.getBlockedRssStatus(), []);
    await fetch();
    assert.deepEqual(queue.getBlockedRssStatus(), [{ rssId: 'test', failures: 5, level, remainingTime: minutes * 60 }]);
    advance(minutes * 60000 - 1);
    assert.equal(queue.getBlockedRssStatus()[0].remainingTime, 1);
    assert.equal(await queue.enqueue(data), undefined);
    await fetch(); // Even a previously queued task must not reach the site.
    assert.equal(attempts(), (round + 1) * 5);
    assert.equal(enqueued.length, round);
    advance(1);
    assert.deepEqual(queue.getBlockedRssStatus(), []);
    assert.equal(await queue.enqueue(data), 'queued');
    assert.equal(queue.isRssBlocked('test'), false);
  }
  const trips = logger.entries.filter(e => e.level === 'error' && e.args[0].includes('立即阻塞'));
  assert.deepEqual(trips.map(e => Number(e.args[0].match(/立即阻塞 (\d+) 秒/)[1])), [600, 1800, 3600, 7200, 7200]);
});

test('only a completed fetch resets escalation, not hourly maintenance or a busy skip', async t => {
  const { queue, instance, task, fetch, fail, advance } = outage(t);
  await fetch(5); advance(600000);
  await queue.executeTask(task('clearCount'));
  instance.isRunning = true; await fetch(); instance.isRunning = false;
  await fetch(5);
  assert.equal(queue.getBlockedRssStatus()[0].remainingTime, 1800);
  advance(1800000);
  await fetch(3);
  instance.rss = async () => {};
  await fetch();
  assert.equal(queue.failedRssSources.has('test'), false);
  instance.rss = fail;
  await fetch(4); assert.equal(queue.isRssBlocked('test'), false);
  await fetch(); assert.equal(queue.getBlockedRssStatus()[0].remainingTime, 600);
});

test('subscriptions escalate independently; destruction forgets only the removed task', async t => {
  const { queue, instance, fetch, advance } = outage(t);
  global.runningRss.other = { ...instance };
  await fetch(5); advance(600000);
  await fetch(5);
  assert.equal(await queue.enqueue({ rssId: 'other', action: 'fetchRss' }), 'queued');
  await fetch(5, 'other');
  assert.deepEqual(queue.getBlockedRssStatus().map(r => [r.rssId, r.remainingTime]), [['test', 1800], ['other', 600]]);
  queue.cleanupRssOnDestroy('test');
  assert.equal(queue.isRssBlocked('test'), false);
  assert.equal(queue.isRssBlocked('other'), true);
  await fetch(5);
  assert.equal(queue.getBlockedRssStatus().find(r => r.rssId === 'test').level, 1);
});

for (const fails of [true, false]) {
  test(`a replaced subscription ignores its predecessor's late ${fails ? 'failure' : 'success'}`, async t => {
    let finish;
    const pending = new Promise(resolve => { finish = resolve; });
    const { queue, instance, task } = setup(t, async () => {
      await pending;
      if (fails) throw new Error('old failure');
    });
    const old = queue.executeTask(task('fetchRss'));
    queue.cleanupRssOnDestroy('test');
    global.runningRss.test = { ...instance, isRunning: false };
    queue.recordRssFailure('test');
    finish(); await old;
    assert.equal(queue.failedRssSources.get('test').count, 1);
  });
}

test('a timeout counts once; skipping a still-running fetch must not erase that failure', async t => {
  let finish;
  const pending = new Promise(resolve => { finish = resolve; });
  const { queue, instance, task, timers, cleared } = setup(t, () => pending);
  const execution = queue.executeTask(task('fetchRss'));
  assert.equal(instance.isRunning, true);
  timers[0].callback();
  await execution;
  assert.equal(queue.failedRssSources.get('test').count, 1);
  assert.ok(cleared.has(timers[0]));
  await queue.executeTask(task('fetchRss'));
  assert.equal(queue.failedRssSources.get('test').count, 1);
  assert.equal(instance.isRunning, true);
  finish();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(instance.isRunning, false);
  assert.equal(queue.failedRssSources.get('test').count, 1);
});

test('maintenance failures do not count as RSS source failures', async t => {
  const { queue, task } = setup(t);
  queue.executeClearCount = async () => { throw new Error('maintenance error'); };
  await queue.executeTask(task('clearCount'));
  assert.equal(queue.failedRssSources.has('test'), false);
});
