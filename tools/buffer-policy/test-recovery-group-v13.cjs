const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge } = require('./policy-tools.cjs');
const v12 = require('./v12-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const profile = merge({ maxDelete: 1, executionGuard: { enabled: true },
    precriticalReclaim: { enabled: true }, reclaimPlanning: { enabled: true },
    sharedGroupReclaim: { enabled: true }, criticalLargeReclaim: { enabled: true },
    smallDeficitPlanning: { enabled: true }, recoveryGroupFallback: { enabled: true },
    disk: { lowGiB: 50, recoverGiB: 60, criticalGiB: 35 },
    logging: { intervalSeconds: 0 } }, v12);
const seed = (hash, size, extra = {}) => fixture(hash, { name: hash, size: size * GiB,
    completed: size * GiB, savePath: '/private/shared', category: 'FREE', ...extra });
const group = (prefix, size, members = 2) => Array.from({ length: members }, (_, i) =>
    seed(prefix + '-' + i, size, { name: prefix }));
const sentinel = seed('protected-trigger', 1, { category: 'keep' });
const pick = r => r.state.decision[0];

// Evaluate a batch on a protected first task, then explicitly issue the chosen
// task when required: exercises the same cached true path as Vertex, no qB calls.
function context(tasks, patch = {}) {
    const h = harness(merge(profile, patch), 'delete');
    let batch = 0;
    function step(current = tasks, free = 45, seconds = 20, overrides = {}) {
        h.step([], { advance: seconds });
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...current.map(t => ({ ...t }))], freeSpaceOnDisk: free * GiB,
            uploadSpeed: 100 * MiB, downloadSpeed: 0, queuedIO: 0,
            readCacheOverload: 0, writeCacheOverload: 0, ...overrides };
        h.context.global.runningClient = { 'test-client': { maindata: md, lastMaindataSuccessTime: h.time } };
        assert.equal(h.policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { state, latest: state.latest, maindata: md };
    }
    for (let i = 0; i < 5; i++) step(tasks, 100);
    function recovery(current = tasks, free = 45) { let r; for (let i = 0; i < 8; i++) r = step(current, free); return r; }
    function issue(r) { const t = r.maindata.torrents.find(t => t.hash === pick(r)?.hash); return t ? h.policy(r.maindata, t) : false; }
    return { h, step, recovery, issue };
}

test('v13 default off preserves v12 no-plan recovery; explicit opt-in selects an effective bounded group', () => {
    const tasks = [...group('a-tiny', 1, 3), ...group('z-useful', 18)];
    const old = context(tasks, { recoveryGroupFallback: { enabled: false } });
    const before = old.recovery();
    assert.equal(before.latest.recoveryLargeReclaim.active, true);
    assert.equal(pick(before).groupReclaim, undefined);
    const x = context(tasks), after = x.recovery();
    assert.equal(after.latest.recoveryGroupFallback.active, true);
    assert.equal(after.latest.recoveryGroupFallback.selected, true);
    assert.equal(pick(after).hash, 'z-useful-0');
    assert.equal(pick(after).groupReclaim.stepsToSpace, 2);
    assert.equal(after.latest.reclaimGiB, 0);
    assert.equal(after.state.activeGroup, null);
    assert.equal(x.issue(after), true);
    assert.ok(after.state.activeGroup);
});

test('v13 never supplants even a small eligible immediate-reclaim target', () => {
    const x = context([...group('big', 40), seed('direct', .1)]), r = x.recovery();
    assert.equal(pick(r).hash, 'direct');
    assert.equal(r.latest.recoveryGroupFallback.active, false);
    assert.equal(pick(r).groupReclaim, undefined);
});

test('v13 shared group completes via separately guarded rounds and preserves one per batch/cooldown/pending', () => {
    const tasks = [...group('a-tiny', 1, 3), ...group('z-useful', 18)];
    const x = context(tasks), first = x.recovery();
    const plan = pick(first).groupReclaim.planId;
    assert.equal(x.issue(first), true);
    assert.equal(x.issue(first), true); // same batch permission, no second issuance
    assert.equal(first.state.window.groupPlanReturns, 1);
    assert.equal(x.issue(x.step(tasks, 45)), false); // cooldown, no remote removal
    const remaining = tasks.filter(t => t.hash !== 'z-useful-0');
    const second = x.step(remaining, 45, 40);
    assert.equal(second.latest.recoveryGroupFallback.finishing, true);
    assert.equal(pick(second).groupReclaim.planId, plan);
    assert.equal(pick(second).groupReclaim.continuing, true);
    assert.equal(second.latest.reclaimGiB, 18);
    assert.equal(x.issue(second), true);
    const done = x.step(remaining.filter(t => t.hash !== 'z-useful-1'), 70, 40);
    assert.equal(done.state.activeGroup, null);
    const summaries = x.h.logs.filter(s => s.startsWith('BUFFER_POLICY ')).map(s => JSON.parse(s.slice(14)));
    assert.equal(summaries.reduce((sum, s) => sum + s.window.groupPlanCompletions, 0), 1);
});

test('v13 direct recovery becoming eligible mid-plan cancels fallback and wins immediately', () => {
    const tasks = [...group('a-tiny', 1, 3), ...group('z-useful', 18, 3), seed('direct', 10, { category: 'FREE|keep' })];
    const x = context(tasks), first = x.recovery(); x.issue(first);
    const remaining = tasks.filter(t => t.hash !== pick(first).hash).map(t => t.hash === 'direct' ? { ...t, category: 'FREE' } : t);
    const r = x.step(remaining, 45, 40);
    assert.equal(r.state.activeGroup, null);
    assert.equal(r.latest.reclaimPlanning.cancellation, 'effective-recovery-priority');
    assert.equal(pick(r).hash, 'direct');
});

test('v13 critical, small deficit and recovered states never activate recovery group fallback', () => {
    for (const free of [34, 58, 70]) {
        const x = context([...group('shared', 18)]); x.recovery();
        const r = x.step(undefined, free);
        assert.equal(r.latest.recoveryGroupFallback.active, false);
        assert.equal(pick(r)?.groupReclaim, undefined);
    }
});

test('v13 does not relax group member protection, incomplete states, sharing proof or maximum members', () => {
    for (const change of [{ category: 'keep' }, { state: 'checkingUP' }, { uploaded: NaN },
        { completedTime: 1800000000 }, { category: 'FREE|26H', completedTime: 1800000000 - 100 },
        { progress: .9, completed: 9 * GiB, state: 'downloading', completedTime: 0 },
        { savePath: undefined }, { uploadSpeed: MiB }]) {
        const peers = group('protected', 20); Object.assign(peers[1], change);
        const x = context(peers), r = x.recovery();
        assert.equal(pick(r)?.groupReclaim, undefined, JSON.stringify(change));
    }
    assert.equal(pick(context(group('too-many', 20, 4)).recovery())?.groupReclaim, undefined);
});

test('v13 summed group upload cap and fresh release-headroom forecast still apply', () => {
    const busy = group('busy', 18).map(t => ({ ...t, uploadSpeed: 100 * 1024 }));
    assert.equal(pick(context(busy).recovery())?.groupReclaim, undefined);
    const x = context(group('cold', 18)); x.recovery();
    let r;
    for (const free of [44, 42, 39, 36]) r = x.step(undefined, free);
    assert.equal(r.latest.recoveryGroupFallback.active, true);
    assert.equal(pick(r)?.groupReclaim, undefined);
    assert.ok(r.latest.reclaimPlanning.blockedGroups['release-headroom']);
});

test('v13 cached return rejects stale snapshot, changed peers, recovered upload, added member and expiry', () => {
    for (const kind of ['stale', 'category', 'upload', 'new-peer', 'expired']) {
        const x = context(group('cold', 18)), r = x.recovery();
        assert.ok(pick(r).groupReclaim);
        const peers = r.maindata.torrents.filter(t => t.name === 'cold');
        if (kind === 'stale') x.h.context.global.runningClient['test-client'].lastMaindataSuccessTime -= 21;
        if (kind === 'category') peers[1].category = 'keep';
        if (kind === 'upload') peers[1].uploadSpeed = MiB;
        if (kind === 'new-peer') r.maindata.torrents.push({ ...peers[1], hash: 'new' });
        if (kind === 'expired') x.h.step([], { advance: 121 });
        assert.equal(x.issue(r), false, kind);
        assert.equal(r.state.activeGroup, null);
    }
});

test('v13 chosen group is independent of input order and never leaks path identities', () => {
    const tasks = [...group('a-tiny', 1, 3), ...group('z-useful', 18)];
    const x = context(tasks), y = context(tasks.slice().reverse());
    const a = x.recovery(), b = y.recovery();
    assert.equal(pick(a).hash, pick(b).hash);
    assert.ok(!JSON.stringify(a.state.decision).includes('/private/'));
    x.issue(a);
    const events = x.h.logs.filter(s => s.startsWith('BUFFER_POLICY_EVENT ')).map(s => JSON.parse(s.slice(20)));
    assert.equal(events[events.length - 1].recoveryGroupFallback.selected, true);
});

test('v13 disabled prerequisite settings fail closed', () => {
    for (const patch of [{ recoveryLargeReclaim: { enabled: false } }, { reclaimPlanning: { enabled: false } },
        { sharedGroupReclaim: { enabled: false } }, { executionGuard: { enabled: false } }]) {
        const x = context(group('cold', 18), patch), r = x.recovery();
        assert.equal(r.latest.reason, 'error');
        assert.equal(r.state.decision.length, 0);
        assert.equal(x.issue(r), false);
    }
});
