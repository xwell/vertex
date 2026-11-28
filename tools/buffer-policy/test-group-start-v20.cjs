const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, merge, render, defaults } = require('./policy-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = merge({ maxDelete: 1, executionGuard: { enabled: true },
    precriticalReclaim: { enabled: true }, reclaimPlanning: { enabled: true },
    smallDeficitPlanning: { enabled: true }, sharedGroupReclaim: { enabled: true },
    recoveryGroupFallback: { enabled: true, allowInsufficientDirect: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60, dynamicReserve: false },
    logging: { intervalSeconds: 0 } }, merge(require('./v12-profile.cjs'), require('./v20-profile.cjs')));
const seed = (hash, gib, extra = {}) => fixture(hash, { name: hash, category: 'FREE', state: 'stalledUP',
    size: gib * GiB, completed: gib * GiB, uploaded: 0, downloaded: gib * GiB,
    savePath: '/private/start-admission', ...extra });
const group = (name = 'group', gib = 2, n = 2) => Array.from({ length: n }, (_, i) => seed(name + '-' + i, gib, { name }));
const sentinel = seed('sentinel', 1, { category: 'keep' });
const direct = (gib = 8, speed = 144 * 1024, extra = {}) => seed('direct', gib, { uploadSpeed: speed, ...extra });
const tasks = () => [...group(), seed('tiny', .1), direct()];
const pick = r => r.state.decision[0];
function context(current = tasks(), patch = {}, mode = 'delete') {
    const h = harness(merge(base, patch), mode); let batch = 0;
    function step(free = 49, advance = 20, ts = current, options = {}) {
        h.step([], { advance, clientId: 'clock-only' });
        for (const t of ts) t.uploaded += Math.max(0, t.uploadSpeed || 0) * advance;
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...ts.map(t => ({ ...t }))], freeSpaceOnDisk: free * GiB,
            uploadSpeed: 100 * MiB, downloadSpeed: 0, queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0,
            ...options.data };
        h.context.global.runningClient = options.missing ? {} : { 'test-client': { maindata: md,
            lastMaindataSuccessTime: h.time - (options.age || 0), status: options.healthy !== false } };
        assert.equal(h.policy(md, sentinel), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { state, latest: state.latest, maindata: md };
    }
    function phase(seconds = 100, ts = current) { let r; for (let i = 0; i <= seconds / 20; i++) r = step(49 - i * .02, 20, ts); return r; }
    function issue(r) { const t = r.maindata.torrents.find(t => t.hash === pick(r)?.hash); return t ? h.policy(r.maindata, t) : false; }
    for (let i = 0; i < 5; i++) step(100);
    return { h, step, phase, issue };
}

test('v20 default-off and merge override preserves P1/critical/inventory and leaves old prototype off', () => {
    assert.equal(defaults.groupStartAdmission.enabled, false);
    const a = render(require('./v19-profile.cjs')).config, b = render(require('./v20-profile.cjs')).config;
    for (const k of Object.keys(a)) if (k !== 'groupStartAdmission') assert.deepEqual(a[k], b[k], k);
    assert.equal(b.groupPhaseGuard.enabled, false);
});

test('v20 defers a new group only when next-slot recovery has larger AND lower risk-adjusted modeled direct cost', () => {
    const x = context(); const r = x.phase();
    assert.equal(r.latest.recoveryLargeReclaim.active, false);
    assert.equal(r.latest.groupStartAdmission.checked, true);
    assert.equal(r.latest.groupStartAdmission.changed, true);
    assert.ok(r.latest.groupStartAdmission.deferredGroups > 0);
    assert.equal(pick(r).hash, 'tiny'); assert.equal(pick(r).groupReclaim, undefined);
    assert.equal(r.state.activeGroup, null); assert.equal(r.state.lastIssuedAt, -Infinity);
    assert.equal(x.issue(r), true);
});

test('v20 off retains original selected group, metadata and stage transitions', () => {
    const x = context(undefined, { groupStartAdmission: { enabled: false } }); const r = x.phase();
    assert.ok(pick(r).groupReclaim); assert.equal(r.latest.groupStartAdmission, undefined);
    assert.equal(r.state.window.groupStartChangedEvaluations, undefined);
    assert.equal(r.latest.reclaimPlanning.phaseGuard, undefined);
});

test('v20 expensive historical-upload competitor does not repeat the old prototype false deferral', () => {
    // Shape and costs of the Nov4 counterexample, not a claim to reproduce its exact Vertex snapshots.
    const ts = [...group('counterexample', 1.594449569), seed('tiny', .218298178), direct(10.283685765, 501501)];
    const x = context(ts), r = x.phase();
    assert.ok(pick(r).groupReclaim); assert.equal(r.latest.groupStartAdmission.changed, false);
    const old = context(ts.map(t => ({ ...t, uploaded: 0 })), { groupStartAdmission: { enabled: false }, groupPhaseGuard: { enabled: true } }).phase();
    assert.equal(pick(old).groupReclaim, undefined);
});

test('v20 does not reject on elapsed pressure plus whole-group delay alone', () => {
    const r = context().phase(60);
    assert.ok(pick(r).groupReclaim); assert.equal(r.latest.groupStartAdmission.checked, false);
});

test('v20 adequate full group release, less than twofold direct improvement and equal capped useful release remain allowed', () => {
    for (const [gib, dgib] of [[6, 8], [20, 40], [4.01, 8]]) {
        const r = context([...group('safe', gib), seed('tiny', .1), direct(dgib)]).phase();
        assert.ok(pick(r).groupReclaim, gib + '/' + dgib);
        assert.equal(r.latest.groupStartAdmission.changed, false);
    }
});

test('v20 no known direct capacity, unknown rates/storage, protected or currently uploading competitors do not deny a group', () => {
    for (const patch of [null, { category: 'keep' }, { uploadSpeed: 20 * MiB }, { savePath: undefined },
        { uploadSpeed: NaN }, { downloadSpeed: NaN }, { completed: NaN }, { completed: 9 * GiB },
        { category: 'FREE|48H' }, { tracker: 'none.exists' }, { state: 'checkingUP' },
        { completedTime: 1800000000 }]) {
        const ts = [...group(), seed('tiny', .1), ...(patch === null ? [] : [direct(8, 144 * 1024, patch)])];
        const original = context(ts.map(t => ({ ...t })), { groupStartAdmission: { enabled: false } }).phase();
        const r = context(ts).phase(); assert.equal(pick(r)?.hash, pick(original)?.hash, JSON.stringify(patch));
        assert.equal(r.latest.groupStartAdmission.changed, false);
    }
});

test('v20 an incomplete or shared logical giant is not future safe completed direct capacity', () => {
    for (const extras of [[direct(8, 0, { progress: .5, state: 'stalledDL', completedTime: 0 })],
        [direct(8, 0, { name: 'other-shared' }), seed('direct-peer', 8, { name: 'other-shared' })]]) {
        const ts = [...group(), seed('tiny', .1), ...extras];
        const original = context(ts.map(t => ({ ...t })), { groupStartAdmission: { enabled: false } }).phase();
        const r = context(ts).phase();
        assert.equal(pick(r)?.hash, pick(original)?.hash); assert.equal(r.latest.groupStartAdmission.changed, false);
    }
});

test('v20 genuine sustained recovery, critical, recovered and P1 small-tail states do not use new-start stage veto', () => {
    for (const free of [34, 40, 59.8, 60, 80]) {
        const x = context(); x.phase(140); const r = x.step(free);
        assert.equal(r.latest.groupStartAdmission.changed, false);
        assert.equal(r.latest.groupStartAdmission.checked, false);
    }
});

for (const [name, options, seconds] of [['stale', { age: 21 }, 20], ['future', { age: -1 }, 20],
    ['missing', { missing: true }, 20], ['unhealthy', { healthy: false }, 20], ['gap', {}, 61], ['same timestamp', {}, 0]])
    test('v20 ' + name + ' evidence cannot deny a group using hypothetical direct recovery', () => {
        const x = context(); x.phase(80); const r = x.step(48.8, seconds, undefined, options);
        assert.equal(r.latest.groupStartAdmission.changed, false);
        assert.equal(r.latest.groupStartAdmission.checked, false);
    });

test('v20 flat/rising space does not invent consumption from network download traffic', () => {
    const x = context(); x.phase(80);
    const r = x.step(49.5, 20, undefined, { data: { downloadSpeed: 110 * MiB } });
    assert.equal(r.latest.groupStartAdmission.checked, false);
});

test('v20 a viable alternate group is reselected instead of denying all groups', () => {
    const ts = [...group('cheap-small', 2), ...group('viable', 4.5).map(t => ({ ...t, uploadSpeed: 25 * 1024 })), seed('tiny', .1), direct()];
    const r = context(ts).phase();
    assert.equal(r.latest.groupStartAdmission.changed, true);
    assert.ok(pick(r).groupReclaim); assert.ok(pick(r).hash.startsWith('viable-'));
});

test('v20 existing group continuation is untouched; original effective-recovery priority can still cancel it', () => {
    const ts = [...group('active', 2, 3), seed('tiny', .1), direct()]; const x = context(ts);
    const first = x.phase(40); assert.ok(pick(first).groupReclaim); const pid = pick(first).groupReclaim.planId;
    assert.equal(x.issue(first), true);
    const left = ts.filter(t => t.hash !== pick(first).hash);
    const next = x.step(48.9, 40, left);
    assert.equal(pick(next).groupReclaim.planId, pid);
    assert.equal(next.latest.groupStartAdmission.changed, false);
    const cross = x.step(48.8, 40, left);
    assert.equal(cross.state.activeGroup, null);
    assert.equal(cross.latest.reclaimPlanning.cancellation, 'effective-recovery-priority');
});

test('v20 never suppresses critical, pressure-ended, release-headroom or expiry safety cancellations', () => {
    for (const kind of ['critical', 'pressure-ended', 'expired', 'release-headroom']) {
        const ts = [...group('active', 2, 3), seed('tiny', .1)]; const x = context(ts);
        const first = x.phase(20); assert.equal(x.issue(first), true);
        const left = ts.filter(t => t.hash !== pick(first).hash);
        let r;
        if (kind === 'critical') r = x.step(34, 40, left);
        if (kind === 'pressure-ended') r = x.step(70, 40, left);
        if (kind === 'expired') r = x.step(48, 140, left);
        if (kind === 'release-headroom') r = x.step(36, 40, left);
        assert.equal(r.state.activeGroup, null, kind);
        assert.ok(r.latest.reclaimPlanning.cancellation, kind);
    }
});

test('v20 deferred selection never commits a group or forgives pending/cooldown in observe or execute', () => {
    const x = context(), r = x.phase(); assert.equal(x.issue(r), true);
    assert.equal(r.state.activeGroup, null); assert.equal(r.state.window.groupPlanReturns, 0);
    assert.equal(x.issue(x.step(48.85)), false);
    const y = context(undefined, {}, 'observe'), s = y.phase(); assert.equal(y.issue(s), false);
    assert.equal(s.state.lastIssuedAt, -Infinity); assert.equal(s.state.activeGroup, null);
});

test('v20 missing/invalid global transfer rates do not invent a future direct competitor', () => {
    for (const changes of [{ uploadSpeed: NaN }, { downloadSpeed: undefined }, { downloadSpeed: -1 }]) {
        const x = context(); x.phase(80);
        const r = x.step(48.8, 20, undefined, { data: changes });
        assert.equal(r.latest.groupStartAdmission.changed, false);
        assert.equal(r.latest.groupStartAdmission.deferredGroups, 0);
    }
});

for (const mutation of ['peer upload', 'peer category', 'new peer', 'snapshot age', 'peer counter', 'peer path'])
    test('v20 retained group still rejects cached true after ' + mutation, () => {
        const ts = [...group(), seed('tiny', .1), direct(8, 512 * 1024)];
        const x = context(ts), r = x.phase(); assert.ok(pick(r).groupReclaim);
        const selected = r.maindata.torrents.find(t => t.hash === pick(r).hash);
        const peer = r.maindata.torrents.find(t => t.name === selected.name && t.hash !== selected.hash);
        if (mutation === 'peer upload') peer.uploadSpeed = MiB;
        if (mutation === 'peer category') peer.category = 'keep';
        if (mutation === 'new peer') r.maindata.torrents.push({ ...peer, hash: 'new' });
        if (mutation === 'snapshot age') x.h.context.global.runningClient['test-client'].lastMaindataSuccessTime -= 21;
        if (mutation === 'peer counter') peer.uploaded = -1;
        if (mutation === 'peer path') peer.savePath += '-changed';
        assert.equal(x.issue(r), false); assert.equal(r.state.activeGroup, null);
        assert.equal(r.state.lastIssuedAt, -Infinity); assert.equal(r.state.pendingSpace.size, 0);
    });

test('v20 logging-disabled admission remains pure and execute bookkeeping does not depend on diagnostics', () => {
    const x = context(undefined, { logging: { enabled: false } }), r = x.phase();
    assert.equal(r.latest.groupStartAdmission.changed, true); assert.equal(x.issue(r), true);
    assert.equal(r.state.activeGroup, null); assert.equal(r.state.pendingSpace.size, 1);
    assert.equal(x.h.logs.length, 0);
});

test('v20 bounded evidence is deterministic across input traversal and contains no private identities', () => {
    const ts = tasks(); const a = context(ts.map(t => ({ ...t }))).phase();
    const b = context(ts.map(t => ({ ...t })).reverse()).phase();
    assert.equal(pick(a).hash, pick(b).hash);
    const clean = v => JSON.parse(JSON.stringify(v));
    assert.deepEqual(clean(a.latest.groupStartAdmission), clean(b.latest.groupStartAdmission));
    assert.ok(a.latest.groupStartAdmission.examples.length <= 3);
    assert.ok(!JSON.stringify(a.latest.groupStartAdmission).includes('/private/'));
});

for (const patch of [{ groupStartAdmission: null }, { groupStartAdmission: { enabled: 1 } },
    { groupStartAdmission: { minDirectImprovementFactor: 0 } }, { groupStartAdmission: { minDirectImprovementFactor: 9 } },
    { groupStartAdmission: { minDirectImprovementFactor: NaN } }, { groupPhaseGuard: { enabled: true } },
    { recoveryLargeReclaim: { enabled: false }, recoveryTailReclaim: { enabled: false }, recoveryGroupFallback: { enabled: false } },
    { precriticalReclaim: { enabled: false }, recoveryTailReclaim: { enabled: false } },
    { sharedGroupReclaim: { enabled: false }, recoveryGroupFallback: { enabled: false } },
    { executionGuard: { enabled: false }, recoveryTailReclaim: { enabled: false } }])
    test('v20 invalid switch/bounds/prerequisites fail closed: ' + JSON.stringify(patch), () => {
        const x = context(undefined, patch); assert.equal(x.step().latest.reason, 'error');
    });

test('v20 P1/P2 build reload preserves inventory evidence/diagnostics and attempt ledger', () => {
    const x = context(undefined, { inventoryRetirement: { enabled: true }, groupStartAdmission: { enabled: false } });
    for (let i = 0; i < 5; i++) x.step(100);
    const root = x.h.context.global._vertexBufferV4, store = root.inventoryV1.get('test-client:test-rule:delete');
    store.issuedAt.push(x.h.time - 1800); store.lastIssuedAt = x.h.time - 1800;
    const records = [...store.tasks], diagnostics = store.diagnostics, ledger = [...store.issuedAt];
    const code = render(merge(base, { inventoryRetirement: { enabled: true } }), 'delete').code;
    const policy = new vm.Script(code).runInContext(x.h.context);
    const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: 900,
        torrents: [sentinel, ...tasks()], freeSpaceOnDisk: 100 * GiB, uploadSpeed: 100 * MiB, downloadSpeed: 0,
        queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0 };
    x.h.context.global.runningClient = { 'test-client': { maindata: md, lastMaindataSuccessTime: x.h.time, status: true } };
    policy(md, sentinel);
    assert.equal(root.inventoryV1.get('test-client:test-rule:delete'), store);
    assert.deepEqual([...store.tasks], records); assert.equal(store.diagnostics, diagnostics);
    assert.deepEqual([...store.issuedAt], ledger);
});
