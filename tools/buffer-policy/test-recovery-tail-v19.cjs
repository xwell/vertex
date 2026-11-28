const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, merge, render, defaults } = require('./policy-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = merge({ maxDelete: 1, executionGuard: { enabled: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60, dynamicReserve: false },
    precriticalReclaim: { enabled: true }, reclaimPlanning: { enabled: true },
    smallDeficitPlanning: { enabled: true }, sharedGroupReclaim: { enabled: true },
    recoveryLargeReclaim: { enabled: true }, recoveryGroupFallback: { enabled: true, allowInsufficientDirect: true },
    logging: { intervalSeconds: 0 } }, require('./v19-profile.cjs'));
const seed = (hash, size, patch = {}) => fixture(hash, { name: hash, savePath: '/private/tail',
    category: 'FREE', size: size * GiB, completed: size * GiB, uploaded: 0, ...patch });
const defaultsTasks = () => [seed('tiny', .1), seed('useful', 2, { uploadSpeed: 80 * 1024 })];
const sentinel = seed('sentinel', 1, { category: 'keep' });
const pick = r => r.state.decision[0];
function context(tasks = defaultsTasks(), patch = {}, mode = 'delete') {
    const h = harness(merge(base, patch), mode); let batch = 0;
    function step(free = 59.6, seconds = 20, current = tasks, options = {}) {
        h.step([], { advance: seconds });
        for (const t of current) t.uploaded += Math.max(0, t.uploadSpeed || 0) * seconds;
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...current.map(t => ({ ...t }))], freeSpaceOnDisk: free * GiB,
            uploadSpeed: 100 * MiB, downloadSpeed: 0, queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0,
            ...options.data };
        h.context.global.runningClient = options.missing ? {} : { 'test-client': {
            maindata: md, status: options.healthy !== false, lastMaindataSuccessTime: h.time - (options.age || 0) } };
        assert.equal(h.policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { state, latest: state.latest, maindata: md };
    }
    for (let i = 0; i < 5; i++) step(100);
    function sustain() { let r; for (let i = 0; i < 7; i++) r = step(49); return r; }
    function issue(r) { const t = r.maindata.torrents.find(t => t.hash === pick(r)?.hash); return t ? h.policy(r.maindata, t) : false; }
    return { h, step, sustain, issue };
}

test('v19 defaults off and explicit BHS merge preserves critical/inventory/group permissions', () => {
    assert.equal(defaults.recoveryTailReclaim.enabled, false);
    const v18 = render(require('./v18-profile.cjs')).config, v19 = render(require('./v19-profile.cjs')).config;
    for (const key of Object.keys(v18)) if (key !== 'recoveryTailReclaim') assert.deepEqual(v19[key], v18[key], key);
    assert.equal(v19.groupPhaseGuard.enabled, false);
});

test('v19 sustained small-gap cost uses 1GiB minimum useful demand, not a forced larger deletion', () => {
    const x = context(); x.sustain(); const r = x.step();
    assert.equal(r.latest.recoveryLargeReclaim.active, false);
    assert.equal(r.latest.recoveryTailReclaim.active, true);
    assert.equal(r.latest.recoveryTailReclaim.targetGiB, 1);
    assert.equal(pick(r).hash, 'useful');
    assert.equal(pick(r).recoveryTailReclaim.baselineHash, 'tiny');
    assert.ok(pick(r).recoveryTailReclaim.selectedCost < pick(r).recoveryTailReclaim.baselineCost * .8);
    assert.equal(x.issue(r), true);
});

test('v19 off preserves old small-gap target and emits no new tail fields', () => {
    const x = context(undefined, { recoveryTailReclaim: { enabled: false } }); x.sustain(); const r = x.step();
    assert.equal(pick(r).hash, 'tiny'); assert.equal(r.latest.recoveryTailReclaim, undefined);
    assert.equal(r.state.window.recoveryTailEvaluations, undefined);
});

test('v19 cannot activate before 120 fresh pressure seconds, but need not have crossed old 4GiB gate', () => {
    const x = context(); x.step(49); let r;
    for (let i = 0; i < 5; i++) { r = x.step(59.6); assert.equal(r.latest.recoveryTailReclaim.active, false); }
    r = x.step(59.6); assert.equal(r.latest.recoveryTailReclaim.active, true); assert.equal(pick(r).hash, 'useful');
});

test('v19 resets pressure at recovery and does not lower the 60GiB exit watermark', () => {
    const x = context(); x.sustain(); x.step(); let r = x.step(60);
    assert.equal(r.latest.spacePressure, false); assert.equal(r.latest.recoveryTailReclaim.active, false);
    assert.equal(r.state.decision.length, 0);
    r = x.step(59.9); assert.equal(r.state.decision.length, 0);
    r = x.step(49); assert.equal(r.latest.recoveryTailReclaim.active, false);
});

test('v19 uses fresh falling physical-free evidence for bounded demand; never substitutes download speed', () => {
    const x = context(); x.sustain(); let r;
    for (const free of [59.9, 59.6, 59.3, 59, 58.7]) r = x.step(free);
    assert.equal(r.latest.recoveryTailReclaim.trendUsed, true);
    assert.ok(r.latest.recoveryTailReclaim.targetGiB > r.latest.targetGiB);
    assert.ok(r.latest.recoveryTailReclaim.targetGiB <= 4);
    r = x.step(59.5, 20, undefined, { data: { downloadSpeed: 110 * MiB } });
    assert.equal(r.latest.recoveryTailReclaim.trendUsed, false);
    assert.equal(r.latest.recoveryTailReclaim.targetGiB, 1);
});

test('v19 flat input has only a bounded action floor and rising input resets trend', () => {
    const x = context(); x.sustain(); let r;
    for (let i = 0; i < 5; i++) r = x.step(59.8);
    assert.equal(r.latest.recoveryTailReclaim.targetGiB, 1);
    assert.equal(r.latest.recoveryTailReclaim.trendUsed, false);
    r = x.step(59.9); assert.equal(r.latest.recoveryTailReclaim.trendUsed, false);
});

for (const [name, options, seconds] of [['stale', { age: 21 }, 20], ['future', { age: -1 }, 20],
    ['missing', { missing: true }, 20], ['unhealthy', { healthy: false }, 20], ['gap', {}, 61],
    ['repeated stamp', {}, 0]]) test(`v19 ${name} cannot activate tail or bridge pressure`, () => {
    const x = context(); x.sustain(); const r = x.step(59.6, seconds, undefined, options);
    assert.equal(r.latest.recoveryTailReclaim.active, false);
    assert.equal(pick(r)?.recoveryTailReclaim, undefined);
});

test('v19 an emergency recovery latch cannot bypass the tail interval bound', () => {
    const x = context(); x.step(34); const r = x.step(59.8, 61);
    assert.equal(r.latest.emergencyReclaim.latched, true);
    assert.equal(r.latest.recoveryTailReclaim.active, false);
    assert.equal(pick(r)?.recoveryTailReclaim, undefined);
});

test('v19 critical and >=4GiB deficits retain previous ordering and group phase state', () => {
    for (const free of [34, 40, 55.9, 56]) {
        const a = context(), b = context(undefined, { recoveryTailReclaim: { enabled: false } });
        a.sustain(); b.sustain(); const r = a.step(free), s = b.step(free);
        assert.equal(r.latest.recoveryTailReclaim.active, false); assert.equal(pick(r)?.hash, pick(s)?.hash);
        assert.equal(r.latest.recoveryLargeReclaim.active, s.latest.recoveryLargeReclaim.active);
        assert.equal(r.latest.recoveryGroupFallback.active, s.latest.recoveryGroupFallback.active);
    }
});

test('v19 finite overshoot and action-cost comparison do not prefer giant or expensive-upload targets', () => {
    for (const extra of [seed('giant', 30, { uploadSpeed: 80 * 1024 }), seed('too-big', 3.01, { uploadSpeed: 80 * 1024 }), seed('valuable', 2, { uploadSpeed: 800 * 1024 })]) {
        const x = context([seed('tiny', .1), extra]); x.sustain(); const r = x.step();
        assert.equal(pick(r).hash, 'tiny', extra.hash); assert.equal(r.latest.recoveryTailReclaim.selected, false);
    }
});

test('v19 zero overshoot is legal, useful demand bounded at four and deterministic cheapest fit wins', () => {
    const ts = [seed('tiny', .1), seed('fit', 1, { uploadSpeed: 80 * 1024 }), seed('overshoot', 1.01, { uploadSpeed: 80 * 1024 })];
    const x = context(ts, { recoveryTailReclaim: { maxOvershootGiB: 0 } }); x.sustain(); assert.equal(pick(x.step()).hash, 'fit');
    const a = context(defaultsTasks()), b = context(defaultsTasks().reverse()); a.sustain(); b.sustain();
    assert.equal(pick(a.step()).hash, pick(b.step()).hash);
});

for (const [name, patch] of [['up', { category: 'FREE|up' }], ['HR', { category: 'FREE|26H' }],
    ['tracker', { tracker: 'none.exists' }], ['age', { completedTime: 1800000000 }],
    ['state', { state: 'checkingUP' }], ['upload', { uploadSpeed: 20 * MiB }],
    ['incomplete', { progress: .5, state: 'stalledDL', completedTime: 0 }],
    ['invalid completed', { completed: NaN }]]) test(`v19 keeps ${name} target outside tail replacement`, () => {
    const x = context([seed('tiny', .1), seed('unsafe', 2, patch)]); x.sustain();
    assert.equal(pick(x.step())?.recoveryTailReclaim, undefined);
});

test('v19 shared logical size and unknown native paths cannot become tail direct release', () => {
    for (const current of [[seed('tiny', .1), seed('a', 2, { name: 'shared' }), seed('b', 2, { name: 'shared' })],
        [seed('tiny', .1), seed('unknown', 2, { savePath: undefined, bufferStorage: { known: true, sharedPeers: 0 } })]]) {
        const x = context(current); x.sustain(); assert.equal(pick(x.step())?.recoveryTailReclaim, undefined);
    }
});

for (const name of ['free', 'critical', 'age', 'unhealthy', 'counter', 'completed', 'completion time', 'global rate', 'speed', 'sharing'])
    test(`v19 cached return rejects ${name} changes without consuming budget`, () => {
        const x = context(); x.sustain(); const r = x.step(); assert.ok(pick(r).recoveryTailReclaim);
        const target = r.maindata.torrents.find(t => t.hash === pick(r).hash);
        if (name === 'free') r.maindata.freeSpaceOnDisk = 60 * GiB;
        if (name === 'critical') r.maindata.freeSpaceOnDisk = 34 * GiB;
        if (name === 'age') x.h.context.global.runningClient['test-client'].lastMaindataSuccessTime -= 21;
        if (name === 'unhealthy') x.h.context.global.runningClient['test-client'].status = false;
        if (name === 'counter') target.uploaded++;
        if (name === 'completed') target.completed--;
        if (name === 'completion time') target.completedTime--;
        if (name === 'global rate') r.maindata.downloadSpeed = undefined;
        if (name === 'speed') target.uploadSpeed = 20 * MiB;
        if (name === 'sharing') r.maindata.torrents.push({ ...target, hash: 'new-peer' });
        assert.equal(x.issue(r), false); assert.equal(r.state.lastIssuedAt, -Infinity);
        assert.equal(r.state.pendingSpace.size, 0); assert.equal(r.state.window.recoveryTailReturns, 0);
    });

test('v19 unique true bookkeeping, ordinary cooldown and pending guard stay unchanged', () => {
    const x = context(); x.sustain(); const r = x.step(); assert.equal(x.issue(r), true); assert.equal(x.issue(r), true);
    const returns = x.h.logs.filter(s => s.startsWith('BUFFER_POLICY_EVENT ')).map(s => JSON.parse(s.slice(20)));
    assert.equal(returns.length, 1); assert.ok(returns[0].recoveryTailReclaim.selected);
    assert.equal(r.state.window.recoveryTailReturns, 1);
    assert.equal(x.issue(x.step()), false);
    assert.equal(x.issue(x.step()), false, 'unconfirmed target still pending');
    assert.ok(!JSON.stringify(returns).includes('/private/')); assert.ok(!JSON.stringify(pick(r)).includes('recoveryTailGuard'));
});

test('v19 observe selects without issuing attempts, cooldown or pending', () => {
    const x = context(undefined, {}, 'observe'); x.sustain(); const r = x.step();
    assert.equal(pick(r).hash, 'useful'); assert.equal(x.issue(r), false);
    assert.equal(r.state.lastIssuedAt, -Infinity); assert.equal(r.state.pendingSpace.size, 0);
});

for (const patch of [{ recoveryTailReclaim: null }, { recoveryTailReclaim: { maxOvershootGiB: NaN } },
    { recoveryTailReclaim: { enabled: 'yes' } }, { recoveryTailReclaim: { minUsefulGiB: 0 } },
    { recoveryTailReclaim: { maxTargetGiB: 5 } }, { recoveryTailReclaim: { maxOvershootGiB: 3 } },
    { recoveryTailReclaim: { minImprovementFactor: 1 } }, { precriticalReclaim: { enabled: false } },
    { smallDeficitPlanning: { enabled: false } }, { sharedDataReclaim: { enabled: false } }])
    test('v19 invalid bounds/prerequisites fail closed: ' + JSON.stringify(patch), () => {
        const x = context(undefined, patch); assert.equal(x.step().latest.reason, 'error');
    });

test('v19 size-improvement filtering happens before choosing the cheapest eligible alternative', () => {
    const x = context([seed('tiny', .2), seed('too-small', .3, { uploadSpeed: 1024 }), seed('useful', 1, { uploadSpeed: 50 * 1024 })]);
    x.sustain(); const r = x.step(59.9);
    assert.equal(pick(r).hash, 'useful'); assert.ok(pick(r).recoveryTailReclaim);
});

test('v19 a continuing shared group is never displaced by a tail direct alternative', () => {
    const tasks = [seed('a', 1.5, { name: 'shared' }), seed('b', 1.5, { name: 'shared' }), ...defaultsTasks()];
    const x = context(tasks); let r;
    for (let i = 0; i < 6; i++) r = x.step(49);
    assert.ok(pick(r).groupReclaim); const pid = pick(r).groupReclaim.planId;
    assert.equal(x.issue(r), true);
    const remaining = tasks.filter(t => t.hash !== pick(r).hash);
    r = x.step(59.8, 40, remaining);
    assert.equal(r.latest.recoveryTailReclaim.active, true);
    assert.equal(r.latest.recoveryTailReclaim.selected, false);
    assert.equal(pick(r).groupReclaim.planId, pid); assert.equal(x.issue(r), true);
});

test('v19 closed-loop synthetic physical release reduces repeated small actions without changing watermarks', () => {
    function simulate(enabled) {
        let tasks = [...Array.from({ length: 40 }, (_, i) => seed('tiny-' + i, .1)),
            seed('useful', 2, { uploadSpeed: 80 * 1024 })];
        const x = context(tasks, { recoveryTailReclaim: { enabled } }); x.sustain();
        let free = 59.8, release = 0, actions = 0, minFree = free, r;
        for (let i = 0; i < 100; i++) {
            // Explicit synthetic model: delayed release on next20s endpoint; .04GiB net write per endpoint.
            free += release; release = 0; free -= .04; minFree = Math.min(minFree, free);
            r = x.step(free, 20, tasks);
            if (!r.latest.spacePressure) break;
            if (x.issue(r)) {
                actions++; release = pick(r).storage.directReclaimBytes / GiB;
                tasks = tasks.filter(t => t.hash !== pick(r).hash);
            }
        }
        assert.equal(r.latest.spacePressure, false); assert.ok(free >= 60); assert.ok(minFree > 35);
        return { actions, minFree };
    }
    const old = simulate(false), next = simulate(true);
    assert.equal(next.actions, 1); assert.ok(old.actions > next.actions * 2);
});

test('v19 build-only compatible reload preserves v18 inventory evidence and ledger', () => {
    const x = context(undefined, { inventoryRetirement: { enabled: true }, recoveryTailReclaim: { enabled: false } });
    for (let i = 0; i < 10; i++) x.step(100);
    const store = x.h.context.global._vertexBufferV4.inventoryV1.get('test-client:test-rule:delete');
    const at = store.lastEvaluationAt, record = store.tasks.get('useful');
    store.issuedAt.push(x.h.time - 1800); store.lastIssuedAt = x.h.time - 1800;
    const ledger = [...store.issuedAt], quiet = record.quietSeconds;
    const next = render(merge(base, { inventoryRetirement: { enabled: true } }), 'delete');
    const policy = new vm.Script(next.code).runInContext(x.h.context);
    const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: 999,
        torrents: [sentinel, ...defaultsTasks()], freeSpaceOnDisk: 100 * GiB, uploadSpeed: 100 * MiB,
        downloadSpeed: 0, queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0 };
    x.h.context.global.runningClient = { 'test-client': { maindata: md, status: true, lastMaindataSuccessTime: x.h.time } };
    policy(md, sentinel);
    assert.equal(x.h.context.global._vertexBufferV4.inventoryV1.get('test-client:test-rule:delete'), store);
    assert.equal(store.lastEvaluationAt, at); assert.equal(store.tasks.get('useful'), record);
    assert.equal(record.quietSeconds, quiet); assert.deepEqual([...store.issuedAt], ledger);
});
