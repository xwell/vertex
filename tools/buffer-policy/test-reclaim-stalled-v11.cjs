const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, render, merge } = require('./policy-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = { maxDelete: 1, executionGuard: { enabled: true }, criticalLargeReclaim: { enabled: true },
    smallDeficitPlanning: { enabled: true }, reclaimPlanning: { enabled: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { intervalSeconds: 0 } };
const seed = (h, size, extra = {}) => fixture(h, { name: h, category: 'FREE', size: size * GiB,
    completed: size * GiB, savePath: '/synthetic', ...extra });
function frame(h, ts, free = 100, extra = {}) {
    return h.step(ts.map(t => ({ ...t })), { timestamp: 'now', data: { freeSpaceOnDisk: free * GiB }, ...extra });
}
function warm(ts, patch = {}, mode = 'observe') {
    const h = harness(merge(base, patch), mode);
    for (let i = 0; i < 5; i++) frame(h, ts);
    return h;
}
const pick = r => r.state.decision[0];
const samples = () => [seed('cold-tiny', .2), seed('quiet-large', 40, { uploadSpeed: .5 * MiB })];

test('critical large reclaim chooses useful quiet large completed file over cold tiny file', () => {
    const ts = samples(); const h = warm(ts); const r = frame(h, ts, 30);
    assert.equal(pick(r).hash, 'quiet-large'); assert.equal(pick(r).emergency.tier, 'quiet-completed');
    assert.equal(pick(r).emergency.reclaimRank, 0); assert.equal(r.latest.criticalLargeReclaim.changed, true);
    assert.equal(r.latest.criticalLargeReclaim.baselineHash, 'cold-tiny');
});

test('feature off retains legacy cold-first ranking and ordinary/recovery ranking is unchanged', () => {
    const ts = samples(); const disabled = warm(ts, { criticalLargeReclaim: { enabled: false } });
    assert.equal(pick(frame(disabled, ts, 30)).hash, 'cold-tiny');
    const h = warm(ts); assert.equal(pick(frame(h, ts, 35)).hash, 'cold-tiny');
    frame(h, ts, 30); const recovered = frame(h, ts, 36);
    assert.equal(recovered.latest.criticalLargeReclaim.active, false); assert.equal(pick(recovered).hash, 'cold-tiny');
});

test('useful reclaim caps at target and does not prefer needless giant files on equal benefit', () => {
    const ts = [seed('giant', 100), seed('enough', 32), seed('small', .2)];
    const r = frame(warm(ts), ts, 30); assert.equal(pick(r).hash, 'enough');
});

test('shared huge logical files cannot beat a directly reclaimable target', () => {
    const ts = [seed('a', 100, { name: 'shared' }), seed('b', 100, { name: 'shared' }), seed('direct', 8)];
    assert.equal(pick(frame(warm(ts), ts, 5)).hash, 'direct');
});

test('active upload, young/history soft protection and incomplete targets do not jump safe completed targets', () => {
    for (const change of [{ uploadSpeed: 20 * MiB }, { completedTime: 1800000000 },
        { state: 'downloading', progress: .9, completedTime: 0 }]) {
        const ts = [seed('safe', .2), seed('large', 90, change)];
        assert.equal(pick(frame(warm(ts), ts, 5)).hash, 'safe');
    }
});

test('hard category, tracker, requirement and unsafe states remain protected in critical', () => {
    const ts = [seed('safe', .2), seed('keep', 100, { category: 'keep' }),
        seed('tracker', 90, { tracker: 'none.exists' }), seed('required', 80, { category: 'FREE|26H', completedTime: 1800000000 - 1000 }),
        seed('checking', 70, { state: 'checkingUP' })];
    assert.equal(pick(frame(warm(ts), ts, 5)).hash, 'safe');
});

test('critical newly selected large candidate must recheck instant upload recovery on cached return', () => {
    const ts = samples(), h = warm(ts, {}, 'delete'); const r = frame(h, ts, 30);
    assert.deepEqual(r.results, [false, true]);
    r.maindata.torrents[1].uploadSpeed = 20 * MiB;
    assert.equal(h.policy(r.maindata, r.maindata.torrents[1]), false);
    assert.equal(r.state.lastReturnGuard.result, 'critical-upload-recovered');
});

test('large reclaim respects one-per-round, cooldown and stale snapshot guard', () => {
    const ts = samples(), h = warm(ts, {}, 'delete');
    const stale = frame(h, ts, 30, { advance: 100, timestamp: h.time + 30 });
    assert.ok(!stale.results.some(Boolean));
    assert.equal(frame(h, ts, 30).results.filter(Boolean).length, 1);
    assert.ok(!frame(h, ts, 30).results.some(Boolean));
});

test('small deficit compares cost but does not create new qualifications', () => {
    const ts = [seed('giant', 92), seed('enough', 2, { uploadSpeed: 1000 })];
    const h = warm(ts), old = warm(ts, { smallDeficitPlanning: { enabled: false } });
    frame(h, ts, 49); frame(old, ts, 49);
    assert.equal(pick(frame(old, ts, 58.4)).hash, 'giant');
    const r = frame(h, ts, 58.4); assert.equal(pick(r).hash, 'enough');
    assert.equal(r.latest.reclaimPlanning.changed, true);
    assert.equal(frame(h, ts, 65).state.decision.length, 0);
});

const stallProfile = { ...base, stalledCleanup: { enabled: true, minAgeSeconds: 1000, minObservedSeconds: 120,
    maxEvidenceGapSeconds: 30, maxResumeGapSeconds: 90 } };
const dead = (extra = {}) => fixture('dead', { name: 'White.Collar', category: 'FREE|ZM', tracker: 'zmpt.cc',
    state: 'stalledDL', progress: 0, completed: 0, downloaded: 0, uploaded: 0, uploadSpeed: 0, downloadSpeed: 0,
    completedTime: 0, ...extra });
function stall(extra = {}, mode = 'observe', patch = {}) {
    const h = harness(merge(stallProfile, patch), mode), t = dead(extra);
    let r = frame(h, [t]);
    return { h, t, get r() { return r; }, step(change = {}, options = {}) { r = frame(h, [{ ...t, ...change }], 100, options); return r; } };
}
function mature(x, count = 6) { let r; for (let i = 0; i < count; i++) r = x.step(); return r; }
const evidence = r => r.latest.stalledCleanup.watch[0];

test('zero-progress old task qualifies independently at measured observation threshold', () => {
    const x = stall({}, 'delete');
    assert.equal(mature(x, 5).results[0], false);
    const r = x.step(); assert.equal(r.results[0], true); assert.equal(pick(r).reason, 'stalled-zero-progress');
    assert.equal(pick(r).reclaimBytes, 0); assert.equal(evidence(r).observedSeconds, 120);
});

test('defaults require 24h age and six effective hours, not rounded UI progress or counters missing', () => {
    const cfg = render().config.stalledCleanup;
    assert.equal(cfg.minAgeSeconds, 86400); assert.equal(cfg.minObservedSeconds, 21600);
    for (const t of [{ addedTime: 1800000000 }, { downloaded: 1 }, { completed: 1 }, { uploaded: 1 },
        { completed: undefined }, { uploadSpeed: undefined }, { progress: .000001 }]) {
        assert.equal(mature(stall(t)).state.decision.length, 0);
    }
});

test('protected, paused, queued, checking and category-required zero-progress tasks are not cleanup targets', () => {
    for (const t of [{ category: 'FREE|keep' }, { tracker: 'on.springsunday.net' }, { category: 'FREE|ZM|26H' },
        { tracker: '' }, { state: 'pausedDL' }, { state: 'stoppedDL' }, { state: 'queuedDL' }, { state: 'checkingDL' }, { state: 'error' }]) {
        assert.equal(mature(stall(t)).state.decision.length, 0, JSON.stringify(t));
    }
});

test('activity, re-add and identity/category changes reset the stall interval', () => {
    for (const change of [{ downloadSpeed: 1024 }, { uploaded: 1 }, { completed: 1 }, { downloaded: 1 },
        { addedTime: 1799800000 }, { category: 'FREE|other' }, { tracker: 'other.invalid' }, { state: 'pausedDL' }]) {
        const x = stall(); mature(x, 5); x.step(change);
        assert.equal(x.step().state.decision.length, 0);
    }
});

test('unknown gaps are not credited, a brief gap preserves prior valid seconds, long interruption resets', () => {
    const x = stall(); mature(x, 3);
    let r = x.step({}, { advance: 40 }); assert.equal(evidence(r).observedSeconds, 60);
    r = x.step(); assert.equal(evidence(r).observedSeconds, 80);
    r = x.step({}, { advance: 100 }); assert.equal(evidence(r).observedSeconds, 0);
});

test('stale or unhealthy observations cannot qualify a cleanup task', () => {
    const x = stall({}, 'delete'); mature(x, 5);
    const r = x.step({}, { advance: 40, timestamp: x.h.time + 10 }); assert.equal(r.results[0], false);
    assert.equal(evidence(r).observedSeconds, 100); assert.equal(evidence(r).qualified, false);
    assert.equal(evidence(x.step()).observedSeconds, 100); assert.equal(x.step().results[0], true);
});

test('same snapshot cannot age stall evidence and removal prunes the bounded store', () => {
    const x = stall(); const r = mature(x, 3);
    x.h.step(r.maindata.torrents, { advance: 0, sameBatch: true, data: r.maindata });
    assert.equal(x.h.context.global._vertexBufferV4.stalledV1.get('test-client:test-rule').tasks.get('dead').seconds, 60);
    frame(x.h, [seed('other', 1)]);
    assert.equal(x.h.context.global._vertexBufferV4.stalledV1.get('test-client:test-rule').tasks.size, 0);
});

test('stall evidence survives unrelated build reload but not stall/protection settings changes', () => {
    const x = stall(); mature(x, 5);
    const r = x.r;
    const code = render(merge(stallProfile, { logging: { intervalSeconds: 1 } })).code;
    const updated = new vm.Script(code).runInContext(x.h.context);
    let at = x.h.time;
    for (let i = 0; i < 4; i++) {
        const md = { ...r.maindata, torrents: [dead()], deleteRuleExecutionId: 100 + i };
        x.h.context.global.runningClient['test-client'] = { maindata: md, lastMaindataSuccessTime: at };
        updated(md, md.torrents[0]);
        x.h.step([dead()], { advance: 20, timestamp: 'now' }); at = x.h.time;
    }
    assert.equal(x.h.context.global._vertexBufferV4.stalledV1.get('test-client:test-rule').tasks.get('dead').seconds, 120);
    const changed = new vm.Script(render(merge(stallProfile, { protection: { excludeCategories: ['keep', 'other'] } })).code).runInContext(x.h.context);
    const md = { ...r.maindata, torrents: [dead()], deleteRuleExecutionId: 999 };
    x.h.context.global.runningClient['test-client'] = { maindata: md, lastMaindataSuccessTime: x.h.time };
    changed(md, md.torrents[0]);
    assert.equal(x.h.context.global._vertexBufferV4.stalledV1.get('test-client:test-rule').tasks.get('dead').seconds, 0);
});

test('zero-byte cleanup never consumes critical/space recovery opportunity', () => {
    const x = stall({}, 'delete'); mature(x, 5);
    const r = frame(x.h, [dead(), seed('space', 20)], 30);
    assert.equal(r.results[0], false); assert.equal(pick(r).hash, 'space');
    assert.equal(r.latest.stalledCleanup.qualified, 1); assert.equal(r.latest.stalledCleanup.eligible, 0);
});

test('cleanup guard rejects recovered bytes or upload on cached candidate', () => {
    for (const [key, value] of [['downloadSpeed', 1], ['uploadSpeed', 1], ['completed', 1], ['downloaded', 1]]) {
        const x = stall({}, 'delete'); const r = mature(x); assert.equal(r.results[0], true);
        r.maindata.torrents[0][key] = value;
        assert.equal(x.h.policy(r.maindata, r.maindata.torrents[0]), false);
    }
});

test('cleanup is denied when space is unknown or falls below the trigger on a cached return', () => {
    const x = stall({}, 'delete'); mature(x, 5);
    let r = x.step({}, { data: { freeSpaceOnDisk: undefined } });
    assert.equal(r.results[0], false); assert.equal(r.latest.stalledCleanup.eligible, 0);
    r = x.step(); assert.equal(r.results[0], true);
    r.maindata.freeSpaceOnDisk = 2 * GiB;
    assert.equal(x.h.policy(r.maindata, r.maindata.torrents[0]), false);
});

test('group cancellations carry bounded plan IDs, including stale-batch cancellation', () => {
    for (const stale of [false, true]) {
        const ts = [seed('a', 38, { name: 'shared' }), seed('b', 38, { name: 'shared' }), seed('tiny', .1)];
        const h = warm(ts, { sharedGroupReclaim: { enabled: true }, precriticalReclaim: { enabled: true } }, 'delete');
        const r = frame(h, ts, 45); const id = pick(r).groupReclaim.planId;
        if (stale) frame(h, ts, 45, { advance: 1000, timestamp: h.time - 1 });
        else frame(h, ts, 80);
        const examples = h.logs.filter(s => s.startsWith('BUFFER_POLICY ')).flatMap(s => JSON.parse(s.slice(14)).window.groupCancellationExamples || []);
        assert.ok(examples.some(e => e.planId === id && e.reason === (stale ? 'stale-snapshot' : 'pressure-ended')));
        assert.ok(!JSON.stringify(examples).includes('/synthetic'));
    }
});

test('new configuration switches validate and remain disabled by default', () => {
    const cfg = render().config;
    for (const k of ['criticalLargeReclaim', 'smallDeficitPlanning', 'stalledCleanup']) assert.equal(cfg[k].enabled, false);
    for (const patch of [{ executionGuard: { enabled: false } }, { criticalLargeReclaim: { enabled: 'true' } },
        { stalledCleanup: { enabled: true, minAgeSeconds: 0 } },
        { stalledCleanup: { enabled: true, maxResumeGapSeconds: 1 } },
        { reclaimPlanning: { enabled: false } }]) {
        const h = harness(merge(base, patch)); assert.equal(frame(h, [seed('x', 1)]).latest.reason, 'error');
    }
});
