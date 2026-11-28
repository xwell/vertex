const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, render, merge, source } = require('./policy-tools.cjs');
const { patchBudgetCompatibility, removeBudgetCompatibility } = require('./inventory-budget-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const cfg = merge(require('./inventory-v15-profile.cjs'), { inventoryRetirement: {
    maxCompleted: 3, resumeCompleted: 1, coldSeconds: 120, ratioBonusSeconds: 0, intervalSeconds: 1800,
    maxPerDay: 24, maxEvidenceGapSeconds: 90 }, logging: { enabled: false },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 } });
const ts = Array.from({ length: 4 }, (_, i) => fixture('t' + i, { name: 'group' + Math.floor(i / 2),
    category: 'FREE', state: 'stalledUP', size: GiB, completed: GiB, uploaded: 0, downloaded: GiB,
    savePath: '/private/budget', completedTime: 1800000000 - 86400, originProp: { seeding_time: 86400 } }));
const sentinel = fixture('sentinel', { category: 'keep' });
function context() {
    const h = harness(cfg, 'delete'); let code = removeBudgetCompatibility(render(cfg, 'delete').code);
    let policy = new vm.Script(code).runInContext(h.context), batch = 0;
    function step(advance = 20, tasks = ts, options = {}) {
        h.step([], { advance, clientId: 'clock' });
        const md = { clientId: 'budget-test', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...tasks.map(t => ({ ...t, originProp: { ...t.originProp } }))],
            freeSpaceOnDisk: 100 * GiB, uploadSpeed: 10 * MiB, downloadSpeed: 0,
            queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0, ...options.data };
        h.context.global.runningClient = { 'budget-test': { maindata: md,
            lastMaindataSuccessTime: h.time - (options.age || 0), status: options.healthy !== false } };
        assert.equal(policy(md, sentinel), false);
        const state = h.context.global._vertexBufferV4.contexts.get('budget-test:test-rule');
        return { state, latest: state.latest, md };
    }
    function reload(patch = {}, legacy = false) {
        const newCode = render(merge(cfg, patch), 'delete').code;
        code = legacy ? removeBudgetCompatibility(newCode) : patchBudgetCompatibility(newCode);
        policy = new vm.Script(code).runInContext(h.context);
    }
    function issue(r) { const t = r.md.torrents.find(t => t.hash === r.state.decision[0]?.hash); return t ? policy(r.md, t) : false; }
    for (let i = 0; i < 8; i++) step();
    return { h, step, reload, issue, get store() { return h.context.global._vertexBufferV4.inventoryV1.get('budget-test:test-rule:delete'); } };
}

test('budget compatibility patch is exact/idempotent and does not depend on pending P1/P2 changes', () => {
    assert.equal(patchBudgetCompatibility(source), source);
    assert.equal(patchBudgetCompatibility(removeBudgetCompatibility(source)), source);
    assert.throws(() => patchBudgetCompatibility('unrecognized source'));
    assert.equal(render().config.inventoryRetirement.maxPerDay, 24, 'template default intentionally unchanged');
    const a = render(cfg).config, b = render(merge(cfg, require('./inventory-budget100-profile.cjs'))).config;
    assert.equal(b.inventoryRetirement.maxPerDay, 100);
    b.inventoryRetirement.maxPerDay = 24; assert.deepEqual(a, b);
});

test('legacy24 to100 preserves exact quiet records, seed evidence, diagnostics, pending and issued ledger', () => {
    const x = context(), store = x.store;
    store.issuedAt = Array.from({ length: 24 }, (_, i) => x.h.time - 3600 - i * 1800);
    store.lastIssuedAt = x.h.time - 3600;
    store.pending.set('t0', x.h.time);
    const ledger = [...store.issuedAt], record = store.tasks.get('t2'), quiet = record.quietSeconds;
    const diag = store.diagnostics, since = diag.since, resets = diag.globalResetEvents;
    x.reload({ inventoryRetirement: { maxPerDay: 100 } });
    const r = x.step(0);
    assert.equal(x.store, store); assert.equal(store.tasks.get('t2'), record);
    assert.equal(record.quietSeconds, quiet); assert.equal(store.diagnostics, diag);
    assert.equal(diag.since, since); assert.equal(diag.globalResetEvents, resets);
    assert.equal(store.pending.size, 1); assert.deepEqual([...store.issuedAt], ledger);
    assert.equal(r.latest.inventoryRetirement.maxPerDay, 100);
    assert.equal(x.issue(r), false, 'pending still blocks a cached true');
});

test('24 attempts do not block100 cap; unchanged30min spacing still blocks early issuance', () => {
    const x = context();
    x.store.issuedAt = Array.from({ length: 24 }, (_, i) => x.h.time - 4000 - i * 1800);
    x.store.lastIssuedAt = x.h.time - 4000;
    x.reload({ inventoryRetirement: { maxPerDay: 100 } });
    let r = x.step(40);
    for (let i = 0; i < 4; i++) r = x.step(20); // Ordinary-history warmup plus the next inventory evidence evaluation remain intact.
    assert.equal(x.issue(r), true);
    assert.equal(x.store.issuedAt.length, 25);
    const left = ts.filter(t => t.hash !== r.state.decision[0].hash);
    const next = x.step(60, left); assert.equal(next.state.decision.length, 0);
    assert.equal(x.store.issuedAt.length, 25);
});

test('100 rolling attempts and rollback-to24 never erase or forgive past issued attempts', () => {
    const x = context();
    x.store.issuedAt = Array.from({ length: 100 }, (_, i) => x.h.time - 3600 - i);
    x.store.lastIssuedAt = x.h.time - 3600;
    x.reload({ inventoryRetirement: { maxPerDay: 100 } });
    let r = x.step(40); assert.equal(r.latest.inventoryRetirement.budgetReady, false); assert.equal(x.issue(r), false);
    const record = x.store.tasks.get('t0'), quiet = record.quietSeconds;
    x.reload({ inventoryRetirement: { maxPerDay: 24 } });
    r = x.step(0); assert.equal(x.store.tasks.get('t0'), record); assert.equal(record.quietSeconds, quiet);
    assert.equal(x.store.issuedAt.length, 100); assert.equal(r.latest.inventoryRetirement.budgetReady, false);
});

for (const patch of [{ coldSeconds: 121 }, { minSeedSeconds: 55000 }, { intervalSeconds: 60 },
    { sharedOnly: false }, { maxCompleted: 4 }, { maxEvidenceGapSeconds: 80 }])
    test('budget migration never preserves evidence across eligibility/interval change ' + JSON.stringify(patch), () => {
        const x = context(); x.store.issuedAt.push(x.h.time - 3600);
        x.reload({ inventoryRetirement: { maxPerDay: 100, ...patch } }); const r = x.step(0);
        assert.equal(r.latest.inventoryRetirement.progress.longestQuietSeconds, 0);
        assert.equal(x.store.diagnostics.globalResetReasons['configuration-changed'], 1);
        assert.equal(x.store.issuedAt.length, 1);
    });

test('budget migration cannot preserve changed protection or snapshot freshness requirements', () => {
    for (const patch of [{ protection: { excludeCategories: ['keep', 'extra'] } },
        { executionGuard: { maxSnapshotAgeSeconds: 19 } }]) {
        const x = context(); x.reload(merge({ inventoryRetirement: { maxPerDay: 100 } }, patch));
        const r = x.step(0); assert.equal(r.latest.inventoryRetirement.progress.longestQuietSeconds, 0);
        assert.equal(x.store.diagnostics.globalResetReasons['configuration-changed'], 1);
    }
});

for (const signature of ['bad json', '[]', '{"maxPerDay":24}', '["strict-cold-v1",{}, {},20]',
    '["strict-cold-v2",null,{},20]'])
    test('unknown legacy signature safely resets instead of inventing quiet time: ' + signature, () => {
        const x = context(); x.store.signature = signature;
        x.reload({ inventoryRetirement: { maxPerDay: 100 } }); const r = x.step(0);
        assert.equal(r.latest.inventoryRetirement.progress.longestQuietSeconds, 0);
        assert.equal(x.store.diagnostics.globalResetReasons['configuration-changed'], 1);
    });

test('budget migration never suppresses genuine runtime-unhealthy evidence invalidation', () => {
    const x = context(); x.reload({ inventoryRetirement: { maxPerDay: 100 } });
    x.store.issuedAt.push(x.h.time - 3600); const r = x.step(0, ts, { healthy: false });
    assert.equal(x.store.tasks.size, 0); assert.equal(x.store.issuedAt.length, 1);
    assert.equal(r.latest.inventoryRetirement.stockKnown, false);
});

test('invalid daily caps still fail closed and preserve issued attempts', () => {
    for (const maxPerDay of [0, 257, Infinity, null, '100']) {
        const x = context(); x.store.issuedAt.push(x.h.time - 3600);
        x.reload({ inventoryRetirement: { maxPerDay } }); const r = x.step(0);
        assert.equal(r.latest.reason, 'error'); assert.equal(x.store.issuedAt.length, 1);
    }
});
