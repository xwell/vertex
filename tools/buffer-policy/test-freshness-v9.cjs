const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { performance } = require('node:perf_hooks');
const { harness, fixture, render } = require('./policy-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const profile = { maxDelete: 1, executionGuard: { enabled: true }, precriticalReclaim: { enabled: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 },
    observation: { minSamples: 2, minObservedSeconds: 20, shortSeconds: 1, longSeconds: 1 },
    logging: { intervalSeconds: 0 } };
const seed = (hash, gib, extra = {}) => fixture(hash, { name: hash, category: 'FREE', savePath: '/private/data',
    size: gib * GiB, completed: gib * GiB, ...extra });
const tasks = () => [seed('tiny', .1), seed('large', 24, { uploadSpeed: 1024 })];
const frame = (h, ts, free, extra = {}) => h.step(ts.map(t => ({ ...t })), {
    timestamp: 'now', data: { freeSpaceOnDisk: free * GiB }, ...extra });
function warm(ts = tasks(), patch = {}, mode = 'delete') {
    const h = harness({ ...profile, ...patch }, mode);
    frame(h, ts, 100); frame(h, ts, 100); return h;
}
function returns(h) { return h.logs.filter(s => s.startsWith('BUFFER_POLICY_EVENT ')).map(s => JSON.parse(s.slice(20))); }
function blocks(h) { return h.logs.filter(s => s.startsWith('BUFFER_POLICY ')).map(s => JSON.parse(s.slice(14)))
    .reduce((r, s) => { for (const [k, n] of Object.entries(s.window.guardBlocks || {})) r[k] = (r[k] || 0) + n; return r; }, {}); }

test('v9 normal action accepts a fresh runtime snapshot and logs guard evidence without private identity', () => {
    const h = warm(); const r = frame(h, tasks(), 45);
    assert.deepEqual(r.results, [true, false]);
    const e = returns(h)[0];
    assert.equal(e.executionGuard.result, 'pass');
    assert.equal(e.executionGuard.snapshotAgeSeconds, 0);
    assert.equal(r.state.lastIssuedAt, h.time);
    assert.ok(!h.logs.join('').includes('/private/data'));
    assert.ok(!JSON.stringify(r.state.decision).includes('guardIdentity'));
});

test('v9 normal stale return is denied and does not consume cooldown or log true', () => {
    const h = warm();
    const r = frame(h, tasks(), 45, { advance: 60, timestamp: h.time + 30 }); // sample progresses; age 30s
    assert.deepEqual(r.results, [false, false]);
    assert.equal(r.state.lastReturnGuard.result, 'snapshot-too-old');
    assert.equal(r.state.lastIssuedAt, -Infinity);
    assert.equal(returns(h).length, 0);
    assert.ok(frame(h, tasks(), 45).results.some(Boolean));
});

test('v9 guard also applies on the per-torrent cached path', () => {
    const h = warm(); const r = frame(h, tasks(), 45);
    const delayed = h.step(r.maindata.torrents, { advance: 25, sameBatch: true,
        data: r.maindata, timestamp: h.time });
    assert.deepEqual(delayed.results, [false, false]);
    assert.equal(delayed.state.lastReturnGuard.result, 'snapshot-too-old');
    assert.equal(returns(h).length, 1);
});

test('v9 snapshot mismatch, missing/future timestamp and unhealthy runtime fail closed', () => {
    for (const kind of ['missing', 'mismatch', 'future', 'unhealthy']) {
        const h = warm(); const r = frame(h, tasks(), 45);
        const runtime = h.context.global.runningClient['test-client'];
        if (kind === 'missing') delete runtime.lastMaindataSuccessTime;
        if (kind === 'mismatch') runtime.maindata = { torrents: [] };
        if (kind === 'future') runtime.lastMaindataSuccessTime = h.time + 1;
        if (kind === 'unhealthy') runtime.status = false;
        assert.equal(h.policy(r.maindata, r.maindata.torrents[0]), false, kind);
    }
});

test('v9 target identity mutations cannot use a cached permission', () => {
    for (const [field, value] of [['category', 'keep'], ['savePath', '/other'], ['state', 'checkingUP'],
        ['tracker', 'different.invalid'], ['addedTime', 1], ['uploaded', -1], ['downloaded', -1], ['progress', .9]]) {
        const h = warm(); const r = frame(h, tasks(), 45);
        r.maindata.torrents[0][field] = value;
        assert.equal(h.policy(r.maindata, r.maindata.torrents[0]), false, field);
        assert.equal(r.state.lastReturnGuard.result, 'target-changed');
    }
});

test('v9 current upload recovery blocks ordinary selection before EMA catches up', () => {
    const ts = [seed('newly-active', 24)]; const h = warm(ts);
    const r = frame(h, [{ ...ts[0], uploadSpeed: 2 * MiB }], 45);
    assert.equal(r.latest.candidateCount, 0);
    assert.ok(r.latest.lowValueBlockers['current-active-upload']);
});

test('v9 upload recovery is also rechecked when a selected object mutates within the batch', () => {
    const h = warm(); const r = frame(h, tasks(), 45);
    r.maindata.torrents[0].uploadSpeed = 2 * MiB;
    assert.equal(h.policy(r.maindata, r.maindata.torrents[0]), false);
    assert.equal(r.state.lastReturnGuard.result, 'current-active-upload');
});

test('v9 stale critical cannot extend age/history/active soft bypass', () => {
    const young = seed('young', 40, { completedTime: 1800000000 });
    const h = warm([young]);
    const r = frame(h, [young], 34, { timestamp: h.time - 10 });
    assert.equal(r.state.decision[0].emergency.tier, 'soft-protected-fallback');
    assert.deepEqual(r.results, [false]);
    assert.equal(r.state.lastReturnGuard.result, 'snapshot-too-old');
});

test('v9 bounded stale critical still permits ordinary-eligible completed reclaim, never arbitrarily old data', () => {
    const ts = [seed('cold', 24)];
    const h = warm(ts);
    const r = frame(h, ts, 34, { advance: 60, timestamp: h.time + 30 });
    assert.equal(r.results[0], true);
    assert.equal(returns(h)[0].executionGuard.result, 'critical-ordinary-eligibility');
    const other = warm(ts);
    const old = frame(other, ts, 34, { advance: 100, timestamp: other.time + 30 });
    assert.equal(old.results[0], false);
});

test('v9 fresh critical retains its original bounded last-resort path and hard protection', () => {
    const ts = [seed('young', 40, { completedTime: 1800000000 }), seed('keep', 80, { category: 'keep' })];
    const h = warm(ts); const r = frame(h, ts, 34);
    assert.deepEqual(r.results, [true, false]);
    assert.equal(r.state.decision[0].emergency.tier, 'soft-protected-fallback');
});

test('v9 same pending target is not reissued; ordinary space waits for disappearance or bounded timeout', () => {
    const ts = [seed('a', 2), seed('b', 3, { uploadSpeed: 1024 })]; const h = warm(ts);
    const first = frame(h, ts, 45); assert.equal(first.results[0], true);
    const pending = frame(h, ts, 44, { advance: 40 });
    assert.deepEqual(pending.results, [false, false]);
    assert.ok(['target-still-pending', 'space-refresh-pending'].includes(pending.state.lastReturnGuard.result));
    assert.equal(frame(h, [ts[1]], 43).results[0], true);
});

test('v9 pending permission expires and does not permanently lock a failed delete', () => {
    const ts = [seed('a', 2)]; const h = warm(ts); frame(h, ts, 45);
    const pending = frame(h, ts, 44, { advance: 40 });
    assert.equal(pending.results[0], false);
    assert.equal(pending.state.lastReturnGuard.result, 'target-still-pending');
    const r = frame(h, ts, 43, { advance: 21 });
    assert.deepEqual(r.results, [true]);
});

test('v9 critical may continue different ordinary-eligible reclaim while another request is pending', () => {
    const ts = [seed('a', 24), seed('b', 23)]; const h = warm(ts); frame(h, ts, 34);
    // Hide a previously issued task from ranking with a stronger value, but preserve it in the snapshot.
    const r = frame(h, [{ ...ts[0], uploadSpeed: 10 * MiB }, ts[1]], 33, { advance: 40 });
    assert.deepEqual(r.results, [false, true]);
});

test('v9 precritical ranking predicts a near breach from continuous disk decline without soft bypass', () => {
    const ts = [...tasks(), seed('young', 80, { completedTime: 1800000000 }), seed('active', 100, { uploadSpeed: 10 * MiB })];
    const h = warm(ts, {}, 'observe');
    frame(h, ts, 50); frame(h, ts, 48); frame(h, ts, 46);
    const r = frame(h, ts, 38);
    assert.equal(r.latest.emergencyReclaim.phase, 'precritical');
    assert.equal(r.latest.critical, false);
    assert.equal(r.latest.emergencyReclaim.latched, false);
    assert.equal(r.state.decision[0].hash, 'large');
    assert.equal(r.latest.eligible, 2);
    assert.ok(r.latest.precriticalReclaim.projectedFreeGiB < 35);
    assert.equal(r.state.decision[0].emergency.softReasons.length, 0);
});

test('v9 precritical switch, stable space and high download alone do not enable recovery sorting', () => {
    for (const disabled of [false, true]) {
        const ts = tasks(); const h = warm(ts, { precriticalReclaim: { enabled: !disabled } }, 'observe');
        let r;
        for (let i = 0; i < 6; i++) r = frame(h, ts, 45, { data: { freeSpaceOnDisk: 45 * GiB, downloadSpeed: 120 * MiB } });
        assert.equal(r.latest.precriticalReclaim.active, false);
        assert.equal(r.state.decision[0].hash, 'tiny');
    }
});

test('v9 trend reset on space increase, missing space or long gap requires new evidence', () => {
    for (const kind of ['increase', 'missing', 'gap']) {
        const ts = tasks(); const h = warm(ts, {}, 'observe');
        frame(h, ts, 50); frame(h, ts, 47); frame(h, ts, 43);
        if (kind === 'increase') frame(h, ts, 49);
        if (kind === 'missing') frame(h, ts, NaN);
        const r = frame(h, ts, 38, { advance: kind === 'gap' ? 70 : 20 });
        assert.equal(r.latest.precriticalReclaim.active, false, kind);
    }
});

test('v9 precritical does not latch, retains black-car/bandwidth priority and cannot escape ordinary pressure', () => {
    const ts = tasks(); const h = warm(ts, {}, 'observe');
    frame(h, ts, 50); frame(h, ts, 47); frame(h, ts, 43); frame(h, ts, 38);
    const r = frame(h, ts, 60);
    assert.equal(r.latest.precriticalReclaim.active, false);
    assert.equal(r.latest.emergencyReclaim.latched, false);
    assert.equal(r.latest.candidateCount, 0);
});

test('v9 function timing accounts for completed evaluation/cache calls, including logging, in fixed histograms', () => {
    const h = warm(tasks(), {}, 'observe'); frame(h, tasks(), 45); frame(h, tasks(), 44);
    const summaries = h.logs.filter(s => s.startsWith('BUFFER_POLICY ')).map(s => JSON.parse(s.slice(14)));
    const timing = [...summaries.map(s => s.functionTiming), h.context.global._vertexBufferV4.contexts.values().next().value.callTiming];
    assert.equal(timing.reduce((n, t) => n + t.calls, 0), 8);
    assert.equal(timing.reduce((n, t) => n + t.evaluationCalls, 0), 4);
    assert.equal(timing.reduce((n, t) => n + t.cacheCalls, 0), 4);
    for (const t of timing) {
        assert.equal(t.histogram.length, 15);
        assert.equal(t.histogram.reduce((a, b) => a + b, 0), t.calls);
        assert.equal(t.cacheCalls + t.evaluationCalls + t.reusedCalls + t.rejectedCalls, t.calls);
        assert.ok(t.totalMs >= t.maxMs && t.maxMs >= 0);
        assert.equal(t.clock, 'performance');
    }
});

test('v9 timing uses monotonic hrtime on production-like Node, not the wall clock', () => {
    const rendered = render(profile, 'observe');
    let time = 1800000000; class Clock extends Date { static now() { return time * 1000; } }
    const context = vm.createContext({ global: {}, Date: Clock, process: { hrtime: process.hrtime }, URL,
        logger: { info() {} } });
    const policy = new vm.Script(rendered.code).runInContext(context);
    const ts = tasks(), md = { clientId: 'x', ruleId: 'r', deleteRuleExecutionId: 1, torrents: ts };
    policy(md, ts[0]); time -= 100; policy(md, ts[1]);
    const timing = context.global._vertexBufferV4.contexts.get('x:r').callTiming;
    assert.equal(timing.clock, 'hrtime'); assert.ok(timing.totalMs >= 0);
});

test('v9 all new controls validate strictly; bad settings return false', () => {
    for (const patch of [{ executionGuard: { enabled: 1 } }, { executionGuard: { maxSnapshotAgeSeconds: 0 } },
        { executionGuard: { criticalMaxSnapshotAgeSeconds: 1 } }, { executionGuard: { pendingSeconds: -1 } },
        { precriticalReclaim: { minIntervals: 1 } }, { precriticalReclaim: { maxEvidenceGapSeconds: 0 } },
        { precriticalReclaim: { enabled: 'yes' } }, { precriticalReclaim: { maxForecastSeconds: 1 } }]) {
        const h = harness(patch, 'delete'); const r = frame(h, tasks(), 34);
        assert.ok(r.results.every(x => !x)); assert.equal(r.latest.reason, 'error');
    }
});
