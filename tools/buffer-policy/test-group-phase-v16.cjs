const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge, render } = require('./policy-tools.cjs');
const v12 = require('./v12-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = merge({ maxDelete: 1, executionGuard: { enabled: true },
    precriticalReclaim: { enabled: true }, reclaimPlanning: { enabled: true },
    sharedGroupReclaim: { enabled: true }, recoveryGroupFallback: { enabled: true, allowInsufficientDirect: true },
    groupPhaseGuard: { enabled: true }, disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 },
    logging: { intervalSeconds: 0 } }, v12);
const seed = (hash, gib, extra = {}) => fixture(hash, { name: hash, category: 'FREE', state: 'stalledUP',
    size: gib * GiB, completed: gib * GiB, uploaded: 0, downloaded: gib * GiB,
    savePath: '/private/phase', ...extra });
const group = (gib = 6, n = 2) => Array.from({ length: n }, (_, i) => seed('group-' + i, gib, { name: 'same' }));
const direct = (gib = 10, extra = {}) => seed('direct', gib, { uploadSpeed: 64 * 1024, ...extra });
const sentinel = seed('sentinel', 1, { category: 'keep' });
const pick = r => r.state.decision[0];
function context(tasks = [...group(), direct()], patch = {}) {
    const h = harness(merge(base, patch), 'delete'); let batch = 0;
    function step(current = tasks, free = 100, advance = 20) {
        h.step([], { advance });
        for (const t of current) t.uploaded += (t.uploadSpeed || 0) * advance;
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...current.map(t => ({ ...t }))], freeSpaceOnDisk: free * GiB,
            uploadSpeed: 100 * MiB, downloadSpeed: 0, queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0 };
        h.context.global.runningClient = { 'test-client': { maindata: md, lastMaindataSuccessTime: h.time, status: true } };
        assert.equal(h.policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { maindata: md, state, latest: state.latest };
    }
    function phase(seconds = 100, current = tasks, from = 49, decline = .02) {
        let r; for (let i = 0; i <= seconds / 20; i++) r = step(current, from - i * decline); return r;
    }
    function issue(r) { const t = r.maindata.torrents.find(t => t.hash === pick(r)?.hash); return t ? h.policy(r.maindata, t) : false; }
    for (let i = 0; i < 5; i++) step();
    return { h, step, phase, issue };
}

test('group phase guard is default-off and does not reject solely on pressure plus group delay', () => {
    assert.equal(render().config.groupPhaseGuard.enabled, false);
    const r = context(undefined, { groupPhaseGuard: { enabled: false } }).phase();
    assert.ok(pick(r).groupReclaim); assert.equal(r.latest.reclaimPlanning.phaseGuard, undefined);
});

test('next-slot transition defers a new two-member group only when a known safe direct target will outrank its final release', () => {
    const x = context(), r = x.phase();
    assert.equal(r.latest.recoveryLargeReclaim.active, false);
    assert.equal(r.latest.recoveryLargeReclaim.pressureSeconds, 100);
    assert.ok(r.latest.reclaimPlanning.blockedGroups['recovery-phase-conflict']);
    assert.equal(pick(r).hash, 'direct'); assert.equal(pick(r).groupReclaim, undefined);
    assert.equal(x.issue(r), true); assert.equal(r.state.activeGroup, null);
});

test('a two-member group whose final member can beat the currently known direct capacity remains allowed', () => {
    const r = context([...group(20), direct()]).phase();
    assert.ok(pick(r).groupReclaim);
    assert.equal(r.latest.reclaimPlanning.phaseGuard.deferredGroups, 0);
});

test('a transition before the next step of a three-member group can be avoided without deleting its first member', () => {
    const r = context([...group(20, 3), direct()]).phase();
    assert.equal(pick(r).hash, 'direct');
    assert.ok(r.latest.reclaimPlanning.blockedGroups['recovery-phase-conflict']);
});

test('an earlier phase or insufficient direct capacity does not block a cold safe group', () => {
    assert.ok(pick(context().phase(40)).groupReclaim);
    const r = context([...group(20), direct(.01)]).phase();
    assert.ok(pick(r).groupReclaim); assert.equal(r.latest.reclaimPlanning.phaseGuard.deferredGroups, 0);
});

test('no direct target, protected targets and currently active targets are not hypothetical future recovery capacity', () => {
    for (const extras of [[], [direct(10, { category: 'keep' })], [direct(10, { uploadSpeed: 10 * MiB })]]) {
        const r = context([...group(), ...extras]).phase();
        assert.ok(pick(r).groupReclaim);
        assert.equal(r.latest.reclaimPlanning.phaseGuard.deferredGroups, 0);
    }
});

test('already active group continuation and its existing cancellation logic are not frozen by phase guard', () => {
    const ts = [...group(9, 3), direct()], x = context(ts), first = x.phase(40);
    assert.ok(pick(first).groupReclaim); assert.equal(x.issue(first), true);
    const left = ts.filter(t => t.hash !== pick(first).hash);
    const next = x.step(left, 48.9, 40);
    assert.ok(pick(next).groupReclaim?.continuing);
    const cross = x.step(left, 48.8, 40);
    assert.equal(cross.state.activeGroup, null);
    assert.equal(cross.latest.reclaimPlanning.cancellation, 'effective-recovery-priority');
});

test('guard examples are bounded, deterministic and disclose no storage path', () => {
    const tasks = [...group(), direct()];
    const a = context(tasks.map(t => ({ ...t }))).phase();
    const b = context(tasks.map(t => ({ ...t })).reverse()).phase();
    assert.equal(pick(a).hash, pick(b).hash);
    assert.equal(a.latest.reclaimPlanning.phaseGuard.deferredGroups, b.latest.reclaimPlanning.phaseGuard.deferredGroups);
    assert.ok(a.latest.reclaimPlanning.phaseGuard.examples.length <= 3);
    assert.ok(!JSON.stringify(a.latest.reclaimPlanning.phaseGuard).includes('/private/'));
});

test('critical, recovered and post-transition recovery paths retain their original eligibility and authority', () => {
    for (const [seconds, from] of [[160, 49], [100, 30], [100, 100]]) {
        const r = context().phase(seconds, undefined, from);
        assert.equal(r.latest.reclaimPlanning.phaseGuard.deferredGroups, 0);
    }
});

test('malformed phase switch or missing dependencies fail closed', () => {
    for (const patch of [{ groupPhaseGuard: { enabled: 'yes' } }, { recoveryLargeReclaim: { enabled: false } },
        { sharedGroupReclaim: { enabled: false } }]) {
        const r = context(undefined, patch).phase();
        assert.equal(r.latest.reason, 'error'); assert.equal(pick(r), undefined);
    }
});
