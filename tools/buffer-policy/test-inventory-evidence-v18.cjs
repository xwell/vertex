const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, merge, render } = require('./policy-tools.cjs');
const optIn = require('./inventory-v15-profile.cjs');
const GiB = 2 ** 30;
const base = merge(optIn, { inventoryRetirement: { maxCompleted: 3, resumeCompleted: 1 },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { enabled: false } });
const seed = (hash, extra = {}) => fixture(hash, { name: 'group-' + (hash < 'c' ? 'one' : 'two'),
    category: 'FREE', state: 'stalledUP', size: GiB, completed: GiB, uploaded: 0,
    downloaded: GiB, addedTime: 1799800000, completedTime: 1799900000,
    savePath: '/private/evidence-v18', originProp: { seeding_time: 86400 }, ...extra });
const tasks = () => ['a', 'b', 'c', 'd'].map(h => seed(h));
const sentinel = seed('sentinel', { category: 'keep' });
const cadenceLine = 'const inventoryEvidenceInterval = Math.min(40, inv.maxEvidenceGapSeconds / 3);';
function context(patch = {}, legacy = false, mode = 'delete', fullKeepers = false) {
    const cfg = merge(base, patch), h = harness(cfg, mode); let batch = 0;
    let code = render(cfg, mode).code;
    if (fullKeepers) {
        assert.ok(code.includes('qualified.length > 0 && o.groupKey !== undefined'));
        code = code.replace('qualified.length > 0 && o.groupKey !== undefined', 'o.groupKey !== undefined')
            .replace(/const BUILD = '[^']+';/, "const BUILD = 'inventory-full-keeper-reference';");
    }
    if (legacy) {
        assert.ok(code.includes(cadenceLine), 'one-line scheduling reference must remain explicit');
        code = code.replace(cadenceLine, 'const inventoryEvidenceInterval = Math.min(60, inv.maxEvidenceGapSeconds * 2 / 3);')
            .replace(/const BUILD = '[^']+';/, "const BUILD = 'inventory-before-v18';");
    }
    let policy = new vm.Script(code).runInContext(h.context);
    function step(advance = 20, ts = tasks(), options = {}) {
        h.step([], { advance });
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...ts.map(t => ({ ...t, originProp: t.originProp ? { ...t.originProp } : undefined }))],
            freeSpaceOnDisk: 100 * GiB, uploadSpeed: 0, downloadSpeed: 0, queuedIO: 0,
            readCacheOverload: 0, writeCacheOverload: 0, ...options.data };
        h.context.global.runningClient = { 'test-client': { maindata: md,
            lastMaindataSuccessTime: h.time - (options.age ?? 0), status: options.healthy ?? true } };
        assert.equal(policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { state, inventory: state.latest.inventoryRetirement, maindata: md };
    }
    function issue(r) {
        const t = r.maindata.torrents.find(t => t.hash === r.state.decision[0]?.hash);
        return t ? policy(r.maindata, t) : false;
    }
    return { h, step, issue, cfg, reload() { policy = new vm.Script(render(cfg, mode).code).runInContext(h.context); },
        get store() { return h.context.global._vertexBufferV4.inventoryV1.get('test-client:test-rule:' + mode); } };
}

test('v18 targets30s with90s gap limit, normally40s actual evidence on20s resource rounds', () => {
    const x = context(); let r = x.step(0);
    assert.equal(r.inventory.evidenceIntervalSeconds, 30);
    assert.equal(r.inventory.evidenceHeadroomSeconds, 60);
    assert.equal(r.inventory.maxEvidenceGapSeconds, 90);
    assert.equal(x.step().inventory.evaluated, false);
    r = x.step(); assert.equal(r.inventory.evaluated, true);
    assert.equal(r.inventory.progress.longestQuietSeconds, 40);
    assert.equal(x.step().inventory.evaluated, false);
    assert.equal(x.step().inventory.progress.longestQuietSeconds, 80);
    assert.equal(x.store.diagnostics.taskQuietResetReasons['evidence-gap'], undefined);
});

for (const gap of [91, 98, 99]) {
    test('v18 avoids derived ' + gap + 's batch reset by observing the available39s intermediate input', () => {
        const old = context({}, true), current = context();
        for (const x of [old, current]) { x.step(0); x.step(20); x.step(19); }
        const a = old.step(gap - 39), b = current.step(gap - 39);
        assert.equal(a.inventory.progress.longestQuietSeconds, 0);
        assert.equal(old.store.diagnostics.taskQuietResetReasons['evidence-gap'], undefined,
            'there was no positive old quiet history yet; zero history is not counted as a reset');
        assert.equal(b.inventory.progress.longestQuietSeconds, gap);
        assert.equal(current.store.diagnostics.taskQuietResetReasons['evidence-gap'], undefined);
        assert.equal(current.store.tasks.get('a').seedSeconds, gap);
        assert.equal(b.inventory.qualified, 0);
    });
}

test('v18 protects already accumulated quiet evidence, not merely a zero-history warmup', () => {
    const old = context({}, true), current = context();
    for (const x of [old, current]) { x.step(0); x.step(60); x.step(20); x.step(19); }
    const a = old.step(60), b = current.step(60);
    assert.equal(a.inventory.progress.longestQuietSeconds, 0);
    assert.equal(a.inventory.diagnostics.taskQuietResetReasons['evidence-gap'], 4);
    assert.equal(b.inventory.progress.longestQuietSeconds, 159);
    assert.equal(b.inventory.diagnostics.taskQuietResetReasons['evidence-gap'], undefined);
});

for (const gap of [90.001, 91, 98, 99, 600]) {
    test('v18 still resets a genuine unsupported endpoint gap: ' + gap + 's', () => {
        const x = context(); x.step(0); x.step(40); const r = x.step(gap);
        assert.equal(r.inventory.progress.longestQuietSeconds, 0);
        assert.ok([...x.store.tasks.values()].every(t => t.quietSeconds === 0 && t.seedSeconds === 0));
        assert.equal(x.store.diagnostics.taskQuietResetReasons['evidence-gap'], 4);
    });
}

test('v18 the original90s endpoint bound remains inclusive, without tolerance or clock rounding', () => {
    const x = context(); x.step(0); x.step(40);
    const r = x.step(90);
    assert.equal(r.inventory.progress.longestQuietSeconds, 130);
    assert.equal(x.store.diagnostics.taskQuietResetReasons['evidence-gap'], undefined);
});

for (const [maxGap, target] of [[30, 10], [60, 20], [90, 30], [180, 40], [300, 40]]) {
    test('v18 scheduling headroom scales without changing hard evidence bound: ' + maxGap, () => {
        const r = context({ inventoryRetirement: { maxEvidenceGapSeconds: maxGap } }).step(0);
        assert.equal(r.inventory.evidenceIntervalSeconds, target);
        assert.equal(r.inventory.maxEvidenceGapSeconds, maxGap);
        assert.equal(r.inventory.evidenceHeadroomSeconds, maxGap - target);
    });
}

test('v18 arbitrary healthy resource gaps up to60s cannot create a self-inflicted >90s evidence gap', () => {
    const x = context(); x.step(0); let rng = 1234567, last = x.store.lastEvaluationAt, largest = 0;
    const started = last;
    for (let i = 0; i < 200; i++) {
        rng = (rng * 16807) % 2147483647;
        const r = x.step(1 + rng % 60);
        if (r.inventory.evaluated) {
            largest = Math.max(largest, x.store.lastEvaluationAt - last);
            last = x.store.lastEvaluationAt;
        }
        assert.equal(x.store.tasks.get('a').quietSeconds, last - started);
        assert.equal(x.store.diagnostics.taskQuietResetReasons['evidence-gap'], undefined);
    }
    assert.ok(largest <= 90);
});

for (const [name, options] of [['unhealthy', { healthy: false }], ['stale', { age: 21 }], ['future-clock', { age: -1 }]]) {
    test('v18 ' + name + ' input still clears evidence immediately on a skipped round, preserving attempts', () => {
        const x = context(); x.step(0); x.step(40);
        x.store.issuedAt.push(x.h.time); x.store.lastIssuedAt = x.h.time;
        const r = x.step(20, undefined, options);
        assert.equal(r.inventory.evaluated, false); assert.equal(r.inventory.stockKnown, false);
        assert.equal(r.inventory.managedCompleted, null); assert.equal(r.inventory.progress, null);
        assert.equal(x.store.tasks.size, 0); assert.equal(x.store.issuedAt.length, 1);
        assert.equal(x.store.diagnostics.globalResetEvents, 1);
        const next = x.step(20);
        assert.equal(next.inventory.progress.longestQuietSeconds, 0);
        assert.equal(next.inventory.qualified, 0);
    });
}

for (const [reason, change] of [
    ['activity', { uploaded: 1 }], ['activity', { downloaded: GiB + 1 }],
    ['activity', { uploadSpeed: 1 }], ['activity', { downloadSpeed: 1 }],
    ['counter-rollback', { downloaded: 0 }], ['identity-changed', { category: 'FREE|other' }],
    ['identity-changed', { savePath: '/changed' }], ['identity-changed', { completedTime: 1799950000 }]]) {
    test('v18 retains task-specific reset for ' + JSON.stringify(change), () => {
        const x = context(); x.step(0); x.step(40);
        const ts = tasks().map(t => ({ ...t, ...change }));
        const r = x.step(40, ts);
        assert.equal(r.inventory.progress.longestQuietSeconds, 0);
        assert.equal(x.store.diagnostics.taskQuietResetReasons[reason], 4);
        assert.equal(x.store.diagnostics.globalResetEvents, 0);
    });
}

test('v18 a byte transferred on an intervening skipped input is detected at the next earlier endpoint', () => {
    const x = context(); x.step(0); x.step(40);
    const ts = tasks().map(t => ({ ...t, uploaded: 1 }));
    assert.equal(x.step(20, ts).inventory.evaluated, false);
    const r = x.step(20, ts);
    assert.equal(r.inventory.progress.longestQuietSeconds, 0);
    assert.equal(x.store.diagnostics.taskQuietResetReasons.activity, 4);
});

test('v18 duplicate timestamps cannot accrue quiet/seed time or trigger extra evidence rounds', () => {
    const x = context(); x.step(0); x.step(40); const stamp = x.store.lastEvaluationAt;
    for (let i = 0; i < 4; i++) assert.equal(x.step(0).inventory.evaluated, false);
    assert.equal(x.store.lastEvaluationAt, stamp); assert.equal(x.store.tasks.get('a').quietSeconds, 40);
});

test('v18 cadence-only hot reload preserves strict-cold-v2 signature, quiet history, pending and issued budget', () => {
    const x = context({}, true); x.step(0); x.step(60); x.step(60);
    const store = x.store, signature = store.signature;
    store.issuedAt.push(x.h.time); store.lastIssuedAt = x.h.time; store.pending.set('a', x.h.time);
    x.reload(); const cached = x.step(20);
    assert.equal(x.store, store); assert.equal(store.signature, signature);
    assert.equal(cached.inventory.evaluated, false); assert.equal(store.tasks.get('a').quietSeconds, 120);
    const next = x.step(20);
    assert.equal(next.inventory.progress.longestQuietSeconds, 160);
    assert.equal(store.diagnostics.globalResetEvents, 0);
    assert.equal(store.issuedAt.length, 1); assert.equal(store.pending.size, 1);
});

test('v18 faster evidence does not qualify before a real24h quiet window and15h effective seed time', () => {
    const x = context(); let r = x.step(0, tasks().map(t => ({ ...t, originProp: undefined })));
    for (let i = 1; i <= 4320; i++) {
        r = x.step(20, tasks().map(t => ({ ...t, originProp: undefined })));
        if (i < 4320) { assert.equal(r.inventory.qualified, 0); assert.equal(r.state.decision.length, 0); }
    }
    assert.equal(r.inventory.progress.longestQuietSeconds, 86400);
    assert.equal(r.inventory.qualified, 4);
    const c = r.state.decision[0];
    assert.equal(c.reason, 'inventory-cold-completed');
    assert.equal(c.inventoryRetirement.seedingSeconds, 54000);
    assert.equal(c.inventoryRetirement.requiredQuietSeconds, 86400);
    assert.equal(x.issue(r), true); assert.equal(x.issue(r), true); assert.equal(x.store.issuedAt.length, 1);
    assert.equal(r.state.window.inventoryReturns, 1);
});

test('v18 skipping unused keepers is equivalent to full keeper selection through warmup, qualification and true', () => {
    const patch = { inventoryRetirement: { coldSeconds: 80, ratioBonusSeconds: 0 } };
    const fast = context(patch), ref = context(patch, false, 'delete', true);
    let ts = tasks(), sawWarmup = false, sawQualified = false, issued = 0;
    for (let i = 0; i < 12; i++) {
        if (i === 2) ts = ts.map(t => t.hash === 'b' ? { ...t, uploadSpeed: 2 * 2 ** 20, uploaded: 1 } : t);
        if (i === 3) ts = ts.map(t => t.hash === 'b' ? { ...t, uploadSpeed: 0 } : t);
        const a = fast.step(i ? 20 : 0, ts), b = ref.step(i ? 20 : 0, ts);
        assert.equal(JSON.stringify(a.inventory), JSON.stringify(b.inventory));
        assert.equal(JSON.stringify(a.state.decision), JSON.stringify(b.state.decision));
        sawWarmup = sawWarmup || a.inventory.qualified === 0;
        sawQualified = sawQualified || a.inventory.qualified > 0;
        if (a.state.decision.length) {
            assert.equal(fast.issue(a), ref.issue(b));
            assert.equal(fast.store.issuedAt.length, ref.store.issuedAt.length);
            ts = ts.filter(t => t.hash !== a.state.decision[0].hash); issued++;
        }
    }
    assert.ok(sawWarmup && sawQualified && issued > 0);
});

test('v18 original production thresholds, resource priority and observe attempt semantics are unchanged', () => {
    const cfg = render(optIn).config.inventoryRetirement;
    assert.equal(cfg.maxCompleted, 300); assert.equal(cfg.resumeCompleted, 280);
    assert.equal(cfg.minSeedSeconds, 54000); assert.equal(cfg.coldSeconds, 86400);
    assert.equal(cfg.intervalSeconds, 1800); assert.equal(cfg.maxPerDay, 24);
    assert.equal(cfg.maxEvidenceGapSeconds, 90);
    const x = context({}, false, 'observe'); x.step(0); const r = x.step(40);
    assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
    const pressure = x.step(40, undefined, { data: { freeSpaceOnDisk: 34 * GiB } });
    assert.ok(pressure.state.decision.every(c => c.reason !== 'inventory-cold-completed'));
});
