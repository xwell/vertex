const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge } = require('./policy-tools.cjs');
const v12 = require('./v12-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const profile = merge({ maxDelete: 1, executionGuard: { enabled: true },
    precriticalReclaim: { enabled: true }, reclaimPlanning: { enabled: true },
    sharedGroupReclaim: { enabled: true }, criticalLargeReclaim: { enabled: true },
    smallDeficitPlanning: { enabled: true },
    recoveryGroupFallback: { enabled: true, allowInsufficientDirect: true },
    disk: { lowGiB: 50, recoverGiB: 60, criticalGiB: 35 },
    logging: { intervalSeconds: 0 } }, v12);
const seed = (hash, size, extra = {}) => fixture(hash, { name: hash, size: size * GiB,
    completed: size * GiB, savePath: '/private/effective', category: 'FREE', ...extra });
const group = (name, size = 18, n = 2) => Array.from({ length: n }, (_, i) => seed(name + i, size, { name }));
const sentinel = seed('sentinel', 1, { category: 'keep' });
const pick = r => r.state.decision[0];
function context(tasks, patch = {}) {
    const h = harness(merge(profile, patch), 'delete');
    let batch = 0;
    function step(current = tasks, free = 49, seconds = 20, overrides = {}, age = 0) {
        h.step([], { advance: seconds });
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...current.map(t => ({ ...t }))], freeSpaceOnDisk: free * GiB,
            uploadSpeed: 100 * MiB, downloadSpeed: 0, queuedIO: 0,
            readCacheOverload: 0, writeCacheOverload: 0, ...overrides };
        h.context.global.runningClient = { 'test-client': { maindata: md, lastMaindataSuccessTime: h.time - age, status: true } };
        assert.equal(h.policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { state, latest: state.latest, maindata: md };
    }
    for (let i = 0; i < 5; i++) step(tasks, 100);
    function recovery(current = tasks, falling = true) {
        let r;
        for (let i = 0; i < 12; i++) r = step(current, falling ? 49 - i * .1 : 49);
        return r;
    }
    function issue(r) {
        const t = r.maindata.torrents.find(t => t.hash === pick(r)?.hash);
        return t ? h.policy(r.maindata, t) : false;
    }
    return { h, step, recovery, issue };
}
const tasks = () => [...group('cold'), seed('tiny', .1)];

test('v14 separate opt-in permits a bounded cold group instead of a direct target below observed slot consumption', () => {
    const x = context(tasks()), r = x.recovery();
    assert.equal(r.latest.recoveryLargeReclaim.active, true);
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, true);
    assert.ok(r.latest.recoveryGroupFallback.consumptionPerSlotGiB > .1);
    assert.equal(r.latest.recoveryGroupFallback.maxSafeCompletedDirectEstimateGiB, .1);
    assert.equal(r.latest.recoveryGroupFallback.actionCadenceSeconds, 40);
    assert.equal(pick(r).groupReclaim.stepsToSpace, 2);
    assert.equal(pick(r).hash, 'cold0');
    assert.equal(r.latest.reclaimGiB, 0);
    assert.equal(r.state.activeGroup, null);
    assert.equal(x.issue(r), true);
});

test('v14 default-off preserves v13 positive-direct priority even under falling free space', () => {
    const r = context(tasks(), { recoveryGroupFallback: { allowInsufficientDirect: false } }).recovery();
    assert.equal(pick(r).hash, 'tiny');
    assert.equal(pick(r).groupReclaim, undefined);
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
});

test('v14 flat, increasing, unknown and stale physical space never use download speed as consumption evidence', () => {
    const x = context(tasks());
    let r = x.recovery(undefined, false);
    assert.equal(pick(r).hash, 'tiny');
    for (const free of [49.1, 49.2, 49.3]) {
        r = x.step(undefined, free, 20, { downloadSpeed: 100 * MiB });
        assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
        assert.equal(pick(r).hash, 'tiny');
    }
    r = x.step(undefined, 49, 20, { freeSpaceOnDisk: NaN });
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
    const y = context(tasks()); y.recovery();
    r = y.step(undefined, 47, 20, {}, 21);
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
});

test('v14 trend gaps reset evidence instead of bridging a large space decline', () => {
    const x = context(tasks()); x.recovery();
    const r = x.step(undefined, 46, 100);
    assert.equal(r.latest.recoveryGroupFallback.trendReady, false);
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
    assert.equal(pick(r).hash, 'tiny');
});

test('v14 any sufficiently large qualified direct target keeps recovery priority', () => {
    for (const extra of [seed('larger-cold', 1), seed('larger-quiet', 1, { uploadSpeed: 200 * 1024 })]) {
        const r = context([...tasks(), extra]).recovery();
        assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
        assert.equal(pick(r).hash, extra.hash);
        assert.equal(pick(r).groupReclaim, undefined);
    }
});

test('v14 does not treat higher-risk incomplete inventory as safe completed recovery capacity', () => {
    const largeIncomplete = seed('large-incomplete', 10, { size: 20 * GiB, progress: .5,
        completed: 10 * GiB, state: 'stalledDL', completedTime: 0 });
    const r = context([...tasks(), largeIncomplete]).recovery();
    assert.equal(r.latest.recoveryGroupFallback.maxSafeCompletedDirectEstimateGiB, .1);
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, true);
    assert.equal(pick(r).hash, 'cold0');
    assert.equal(pick(r).groupReclaim.stepsToSpace, 2);
});

test('v14 an incomplete baseline retains its old priority; does not authorize group over it', () => {
    const incom = seed('incomplete', .1, { progress: .5, size: .2 * GiB, completed: .1 * GiB,
        state: 'stalledDL', completedTime: 0 });
    const r = context([...group('cold'), incom]).recovery();
    assert.equal(pick(r).hash, 'incomplete');
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
});

test('v14 no safe or sufficiently better group preserves the original direct candidate', () => {
    const protectedPeers = group('cold'); protectedPeers[1].category = 'keep';
    for (const current of [[seed('tiny', .1)], [...protectedPeers, seed('tiny', .1)],
        [...group('busy').map(t => ({ ...t, uploadSpeed: 100 * 1024 })), seed('tiny', .1)],
        [...group('tiny-group', .11), seed('tiny', .1)]]) {
        const r = context(current).recovery();
        assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, true);
        assert.equal(pick(r).hash, 'tiny');
        assert.equal(pick(r).groupReclaim, undefined);
        assert.equal(pick(r).reclaimPlanning, undefined);
    }
});

test('v14 release-headroom guard still rejects groups even when direct recovery is insufficient', () => {
    const x = context(tasks()); x.recovery();
    let r;
    for (const free of [42, 41, 40, 39, 38.5]) r = x.step(undefined, free);
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, true);
    assert.ok(r.latest.reclaimPlanning.blockedGroups['release-headroom']);
    assert.equal(pick(r).hash, 'tiny');
});

test('v14 small deficits, critical and recovered states retain original paths', () => {
    for (const free of [34, 58, 70]) {
        const x = context(tasks()); x.recovery();
        const r = x.step(undefined, free);
        assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
        assert.equal(pick(r)?.groupReclaim, undefined);
    }
});

test('v14 shared plan can finish with separate true/success-observation rounds and one action per batch', () => {
    const current = tasks(), x = context(current), first = x.recovery();
    const pid = pick(first).groupReclaim.planId;
    assert.equal(x.issue(first), true);
    assert.equal(x.issue(first), true);
    assert.equal(first.state.window.groupPlanReturns, 1);
    assert.equal(x.issue(x.step(current, 47.7)), false);
    const left = current.filter(t => t.hash !== pick(first).hash), last = x.step(left, 47.5, 40);
    assert.equal(last.latest.recoveryGroupFallback.finishing, true);
    assert.equal(pick(last).groupReclaim.planId, pid);
    assert.equal(pick(last).storage.directReclaimBytes / GiB, 18);
    assert.equal(x.issue(last), true);
    const done = x.step(left.filter(t => t.hash !== pick(last).hash), 70, 40);
    assert.equal(done.state.activeGroup, null);
    const logs = x.h.logs.filter(s => s.startsWith('BUFFER_POLICY ')).map(s => JSON.parse(s.slice(14)));
    assert.equal(logs.reduce((n, l) => n + l.window.groupPlanCompletions, 0), 1);
    const returned = x.h.logs.filter(s => s.startsWith('BUFFER_POLICY_EVENT ')).map(s => JSON.parse(s.slice(20)));
    assert.equal(returned[0].recoveryGroupFallback.insufficientDirect, true);
    assert.ok(!JSON.stringify(returned).includes('/private/'));
});

test('v14 sufficient direct recovery appearing mid-plan cancels it immediately', () => {
    const current = [...group('cold', 18, 3), seed('tiny', .1), seed('big-direct', 4, { category: 'FREE|keep' })];
    const x = context(current), first = x.recovery(); x.issue(first);
    const left = current.filter(t => t.hash !== pick(first).hash).map(t => t.hash === 'big-direct' ? { ...t, category: 'FREE' } : t);
    const r = x.step(left, 47.5, 40);
    assert.equal(r.state.activeGroup, null);
    assert.equal(r.latest.reclaimPlanning.cancellation, 'effective-recovery-priority');
    assert.equal(pick(r).hash, 'big-direct');
});

test('v14 black-car and bandwidth priorities are never superseded by an insufficient-direct group', () => {
    for (const current of [fixture('black', { size: 100 * GiB, completed: GiB, progress: .01, category: 'FREE',
        state: 'downloading', downloadSpeed: 70 * MiB, num_seeds: 10, seeder: 10, completedTime: 0 }),
        fixture('low-return', { size: 100 * GiB, completed: GiB, progress: .01, category: 'FREE',
            state: 'downloading', downloadSpeed: 15 * MiB, seeder: 0, totalSeeder: 1, completedTime: 0 })]) {
        const x = context([...tasks(), current]); let r;
        for (let i = 0; i < 16; i++) {
            current.downloaded += current.downloadSpeed * 20;
            current.completed += current.downloadSpeed * 20;
            r = x.step([...tasks(), current], 49 - i * .1, 20, { downloadSpeed: 110 * MiB });
        }
        assert.ok(['competitive-black-car', 'bandwidth-low-return'].includes(pick(r).reason));
        assert.equal(pick(r).groupReclaim, undefined);
        assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
    }
});

test('v14 cached true rejects stale data, changed group membership, protected peer, recovered upload and expiry', () => {
    for (const mutation of ['stale', 'peer', 'category', 'upload', 'expiry']) {
        const x = context(tasks()), r = x.recovery(), peers = r.maindata.torrents.filter(t => t.name === 'cold');
        if (mutation === 'stale') x.h.context.global.runningClient['test-client'].lastMaindataSuccessTime -= 21;
        if (mutation === 'peer') r.maindata.torrents.push({ ...peers[0], hash: 'new' });
        if (mutation === 'category') peers[1].category = 'keep';
        if (mutation === 'upload') peers[1].uploadSpeed = MiB;
        if (mutation === 'expiry') x.h.step([], { advance: 121 });
        assert.equal(x.issue(r), false, mutation);
        assert.equal(r.state.activeGroup, null);
    }
});

test('v14 selection is deterministic for reversed input', () => {
    const a = context(tasks()).recovery(), b = context(tasks().reverse()).recovery();
    assert.equal(pick(a).hash, pick(b).hash);
    assert.deepEqual(JSON.parse(JSON.stringify(a.latest.recoveryGroupFallback)), JSON.parse(JSON.stringify(b.latest.recoveryGroupFallback)));
});

test('v14 invalid option/prerequisite fails closed, disabled parent leaves the option inert', () => {
    for (const patch of [{ recoveryGroupFallback: { allowInsufficientDirect: 'yes' } },
        { precriticalReclaim: { enabled: false } }]) {
        const r = context(tasks(), patch).recovery();
        assert.equal(r.latest.reason, 'error');
        assert.equal(pick(r), undefined);
    }
    const r = context(tasks(), { recoveryGroupFallback: { enabled: false } }).recovery();
    assert.equal(r.latest.recoveryGroupFallback.insufficientDirect, false);
    assert.equal(pick(r).hash, 'tiny');
});
