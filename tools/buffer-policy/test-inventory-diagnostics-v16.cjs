const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, merge, render } = require('./policy-tools.cjs');
const optIn = require('./inventory-v15-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = merge(optIn, { inventoryRetirement: { maxCompleted: 3, resumeCompleted: 1,
    coldSeconds: 86400, ratioBonusSeconds: 14400, maxEvidenceGapSeconds: 90 },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { intervalSeconds: 0 } });
const seed = (hash, name = hash, extra = {}) => fixture(hash, { name, category: 'FREE',
    state: 'stalledUP', size: GiB, completed: GiB, uploaded: 0, downloaded: GiB,
    addedTime: 1799800000, completedTime: 1799900000, savePath: '/private/diagnostics',
    originProp: { seeding_time: 86400 }, ...extra });
const tasks = () => [seed('a', 'one'), seed('b', 'one'), seed('c', 'two'), seed('d', 'two')];
const sentinel = seed('sentinel', 'sentinel', { category: 'keep' });
function context(patch = {}) {
    const cfg = merge(base, patch), h = harness(cfg, 'delete'); let batch = 0, policy = h.policy;
    function step(ts = tasks(), options = {}) {
        h.step([], { advance: options.advance ?? 20 });
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...ts.map(t => ({ ...t, originProp: { ...t.originProp } }))],
            freeSpaceOnDisk: 100 * GiB, uploadSpeed: 10 * MiB, downloadSpeed: 0,
            queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0, ...options.data };
        h.context.global.runningClient = { 'test-client': { maindata: md,
            lastMaindataSuccessTime: h.time - (options.age ?? 0), status: options.healthy ?? true } };
        assert.equal(policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { latest: state.latest, inventory: state.latest.inventoryRetirement, state, maindata: md };
    }
    function warm(ts = tasks(), n = 7) { let r; for (let i = 0; i < n; i++) r = step(ts); return r; }
    return { h, step, warm, reload(patch) { policy = new vm.Script(render(merge(cfg, patch), 'delete').code).runInContext(h.context); },
        get store() { return h.context.global._vertexBufferV4.inventoryV1.get('test-client:test-rule:delete'); } };
}

test('inventory diagnostics disclose real warmup without inventing qualification or changing durations', () => {
    const x = context(), r = x.warm();
    assert.equal(r.inventory.stockKnown, true); assert.equal(r.inventory.managedCompleted, 4);
    assert.equal(r.inventory.progress.longestQuietSeconds, 120);
    assert.equal(r.inventory.progress.minimumRemainingQuietSeconds, 86400 - 120);
    assert.equal(r.inventory.progress.blocked.quietEvidence, 4);
    assert.equal(r.inventory.qualified, 0); assert.equal(r.state.decision.length, 0);
    assert.equal(r.inventory.diagnostics.newRecords, 4);
    assert.equal(r.inventory.diagnostics.globalResetEvents, 0);
});

test('invalid stock is null/unknown rather than a fake empty downloader, and one outage counts once', () => {
    const x = context(); x.warm();
    let r = x.step(undefined, { healthy: false });
    assert.equal(r.inventory.stockKnown, false); assert.equal(r.inventory.completedCount, null);
    assert.equal(r.inventory.managedCompleted, null); assert.equal(r.inventory.qualified, null);
    assert.equal(r.inventory.eligible, null); assert.equal(r.inventory.progress, null);
    assert.equal(r.inventory.diagnostics.globalResetEvents, 1);
    assert.equal(r.inventory.diagnostics.globalResetReasons['runtime-unhealthy'], 1);
    r = x.step(undefined, { healthy: false });
    assert.equal(r.inventory.diagnostics.globalResetEvents, 1);
    r = x.step(); assert.equal(r.inventory.stockKnown, true);
    assert.equal(r.inventory.managedCompleted, 4); assert.equal(r.inventory.progress.longestQuietSeconds, 0);
});

test('stale evidence invalidates even skipped rounds and records a bounded reason without private identity', () => {
    const x = context(); x.warm(); const r = x.step(undefined, { age: 21 });
    assert.equal(r.inventory.diagnostics.lastResetReason, 'snapshot-age-or-clock');
    assert.equal(r.inventory.diagnostics.lastResetTasks, 4);
    const serialized = JSON.stringify(r.inventory);
    assert.ok(!serialized.includes('/private/')); assert.ok(!serialized.includes('example.invalid'));
    assert.ok(!serialized.includes('companionHash'));
});

test('task quiet-reset reasons distinguish activity, gaps, identity and rollback; active zero evidence is not repeatedly counted', () => {
    for (const [reason, change, options] of [
        ['activity', { uploaded: 1 }, {}], ['identity-changed', { name: 'new' }, {}],
        ['counter-rollback', { downloaded: 0 }, {}], ['evidence-gap', {}, { advance: 100 }]]) {
        const x = context(); x.warm();
        const ts = tasks().map(t => ({ ...t, ...change }));
        x.step(ts, { advance: 60, ...options });
        assert.equal(x.store.diagnostics.taskQuietResetReasons[reason], 4, reason);
        x.step(ts, { advance: 60 });
        assert.equal(x.store.diagnostics.taskQuietResetReasons[reason], 4, reason);
    }
});

test('removed or paused tasks report loss of existing quiet evidence, not invented deletion successes', () => {
    const x = context(); x.warm(); x.step(tasks().slice(2), { advance: 60 });
    assert.equal(x.store.diagnostics.taskQuietResetReasons['removed-or-untracked'], 2);
    assert.equal(x.store.tasks.size, 2);
    assert.equal(x.store.issuedAt.length, 0);
});

test('cached low-frequency progress is not recomputed or accrued on every resource round', () => {
    const x = context(), first = x.warm();
    const r = x.step(); assert.equal(r.inventory.evaluated, false);
    assert.equal(r.inventory.progress.longestQuietSeconds, first.inventory.progress.longestQuietSeconds);
    assert.equal(r.inventory.evidenceSampleTime, first.inventory.evidenceSampleTime);
});

test('ratio grace, actual seed time and missing companion appear separately in bounded progress', () => {
    const ts = tasks().map(t => ({ ...t, name: t.hash, uploaded: GiB, originProp: { seeding_time: 100 } }));
    const x = context(), r = x.warm(ts);
    assert.equal(r.inventory.progress.minimumRemainingQuietSeconds, 100800 - 120);
    assert.equal(r.inventory.progress.blocked.minimumSeed, 4);
    const y = context({ inventoryRetirement: { coldSeconds: 60, ratioBonusSeconds: 0 } });
    const next = y.warm(tasks().map(t => ({ ...t, name: t.hash })));
    assert.equal(next.inventory.qualified, 4); assert.equal(next.inventory.eligible, 0);
    assert.equal(next.inventory.blockers.noCompanion, 4);
});

test('compatible code/config reload preserves quiet evidence, diagnostics and issued budgets', () => {
    const x = context(); x.warm(); const store = x.store;
    const quiet = store.tasks.get('a').quietSeconds;
    store.issuedAt.push(x.h.time); store.lastIssuedAt = x.h.time;
    x.reload({ logging: { maxCandidates: 4 } });
    const r = x.step(undefined, { advance: 60 });
    assert.equal(x.store, store); assert.equal(x.store.tasks.get('a').quietSeconds, quiet + 60);
    assert.equal(r.inventory.diagnostics.globalResetEvents, 0); assert.equal(x.store.issuedAt.length, 1);
});

test('inventory configuration changes record reset but do not forgive issued attempts', () => {
    const x = context(); x.warm(); x.store.issuedAt.push(x.h.time);
    x.reload({ inventoryRetirement: { coldSeconds: 90000 } });
    const r = x.step();
    assert.equal(r.inventory.diagnostics.globalResetReasons['configuration-changed'], 1);
    assert.equal(r.inventory.progress.longestQuietSeconds, 0);
    assert.equal(x.store.issuedAt.length, 1);
});
