const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { render, merge, harness, fixture } = require('./policy-tools.cjs');
const tail = require('./p1-live-v22-profile.cjs');
const base = merge(merge(require('./inventory-v15-profile.cjs'), require('./inventory-low-activity-v22-profile.cjs')), {
    emergencyReclaim: { enabled: true }, precriticalReclaim: { enabled: true }, reclaimPlanning: { enabled: true },
    smallDeficitPlanning: { enabled: true }, sharedGroupReclaim: { enabled: true }, recoveryLargeReclaim: { enabled: true },
    recoveryGroupFallback: { enabled: true, allowInsufficientDirect: true }
});
const GiB = 2 ** 30;

test('P1-only live override cannot revert any v22 quota/count/seed/protection/budget settings', () => {
    assert.deepEqual(Object.keys(tail), ['recoveryTailReclaim']);
    const before = render(base).config, after = render(merge(base, tail)).config;
    for (const k of Object.keys(before)) if (k !== 'recoveryTailReclaim') assert.deepEqual(after[k], before[k], k);
    assert.deepEqual(after.inventoryRetirement.lowActivity, { enabled: true, maxUploadMiBPerDay: 10240,
        maxDownloadMiBPerDay: 160, recentSeconds: 3600, maxRecentUploadMiB: 640,
        maxRecentDownloadMiB: 10, maxUploadKiB: 128, maxDownloadKiB: 4 });
    assert.equal(after.inventoryRetirement.oldSeedSeconds, 172800); assert.equal(after.inventoryRetirement.maxPerDay, 100);
    assert.equal(after.inventoryRetirement.intervalSeconds, 300); assert.equal(after.inventoryRetirement.sharedOnly, false);
    assert.equal(after.groupStartAdmission?.enabled ?? false, false); assert.equal(after.groupPhaseGuard.enabled, false);
});

function context(enabled = false) {
    const cfg = merge(base, { recoveryTailReclaim: { enabled }, inventoryRetirement: {
        maxCompleted: 3, resumeCompleted: 1, coldSeconds: 300, ratioBonusSeconds: 0, maxRatioBonusSeconds: 0,
        lowActivity: { recentSeconds: 300 } }, logging: { enabled: false } });
    const h = harness(cfg, 'delete'); let policy = h.policy, batch = 0;
    const sentinel = fixture('sentinel', { category: 'keep' });
    function step(seconds = 40) {
        h.step([], { advance: seconds, clientId: 'clock-only' });
        const elapsed = h.time - 1800000000;
        const torrents = ['a','b','c','d'].map(hash => fixture(hash, { name: hash, state: 'stalledUP',
            category: 'FREE', savePath: '/private/p1-v22', size: GiB, completed: GiB,
            uploaded: elapsed * 1024, downloaded: GiB + elapsed * 8, uploadSpeed: 1024, downloadSpeed: 8,
            completedTime: 1800000000 - 5 * 86400, originProp: { seeding_time: 5 * 86400 } }));
        const md = { clientId: 'p1-v22', ruleId: 'rule', deleteRuleExecutionId: ++batch, torrents: [sentinel,...torrents],
            freeSpaceOnDisk: 1000 * GiB, uploadSpeed: 10 * 2**20, downloadSpeed: 0, queuedIO: 0,
            readCacheOverload: 0, writeCacheOverload: 0 };
        h.context.global.runningClient = { 'p1-v22': { maindata: md, lastMaindataSuccessTime: h.time, status: true } };
        assert.equal(policy(md,sentinel),false);
        const state = h.context.global._vertexBufferV4.contexts.get('p1-v22:rule');return { state, md };
    }
    const store = () => h.context.global._vertexBufferV4.inventoryV1.get('p1-v22:rule:delete');
    step(0);for(let i=0;i<10;i++)step();
    return { h, step, store, reload(value) { policy = new vm.Script(render(merge(cfg,{recoveryTailReclaim:{enabled:value}}),'delete').code).runInContext(h.context); },
        issue(r) { const hash=r.state.decision[0]?.hash; return hash ? policy(r.md,r.md.torrents.find(t=>t.hash===hash)) : false; } };
}

test('P1 activation preserves v22 positive-traffic window identity/diagnostics/pending/ledger', () => {
    const x=context(), store=x.store(), record=store.tasks.get('a'), window=record.activityWindow, evidence=record.activityEvidence;
    store.issuedAt.push(x.h.time-3600);store.lastIssuedAt=x.h.time-3600;store.pending.set('a',x.h.time);
    x.reload(true);const r=x.step(0);
    assert.equal(x.store(),store);assert.equal(store.tasks.get('a'),record);assert.equal(record.activityWindow,window);
    assert.equal(record.activityEvidence,evidence);assert.equal(evidence.coverageSeconds,400);
    assert.equal(store.diagnostics.globalResetEvents,0);assert.equal(store.issuedAt.length,1);assert.equal(store.pending.size,1);
    assert.equal(r.state.latest.recoveryTailReclaim.enabled,true);assert.equal(r.state.latest.recoveryTailReclaim.active,false);
});

test('P1 enabled does not block otherwise qualified small-positive inventory returns when space recovered', () => {
    const x=context(true),r=x.step();assert.equal(r.state.decision[0]?.reason,'inventory-cold-completed');
    assert.equal(r.state.latest.recoveryTailReclaim.active,false);assert.equal(x.issue(r),true);assert.equal(x.store().issuedAt.length,1);
});

test('P1 disabling preserves v22 low-activity evidence and cannot refill consumed attempts', () => {
    const x=context(true),store=x.store(),record=store.tasks.get('a'),window=record.activityWindow;
    store.issuedAt=Array.from({length:100},(_,i)=>x.h.time-4000-i);store.lastIssuedAt=x.h.time-4000;
    x.reload(false);const r=x.step(0);
    assert.equal(x.store(),store);assert.equal(store.tasks.get('a'),record);assert.equal(record.activityWindow,window);
    assert.equal(store.issuedAt.length,100);assert.equal(r.state.latest.inventoryRetirement.budgetReady,false);
    assert.equal(r.state.latest.inventoryRetirement.evidenceMode,'bounded-transfer-v1');
});
