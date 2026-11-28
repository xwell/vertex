const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, render, merge } = require('./policy-tools.cjs');
const optIn = require('./inventory-v15-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = merge(optIn, {
    inventoryRetirement: { maxCompleted: 3, resumeCompleted: 1, coldSeconds: 120,
        ratioBonusSeconds: 0, maxRatioBonusSeconds: 60, intervalSeconds: 60,
        maxPerDay: 2, maxEvidenceGapSeconds: 30 },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 },
    logging: { intervalSeconds: 0 }
});
const seed = (hash, name = hash, extra = {}) => fixture(hash, { name, category: 'FREE',
    state: 'stalledUP', size: GiB, completed: GiB, uploaded: 0, downloaded: GiB,
    addedTime: 1800000000 - 172800, completedTime: 1800000000 - 86400,
    savePath: '/private/inventory', originProp: { seeding_time: 86400 }, ...extra });
const tasks = () => [seed('a', 'one'), seed('b', 'one'), seed('c', 'two'), seed('d', 'two')];
const sentinel = seed('sentinel', 'sentinel', { category: 'keep' });
const pick = r => r.state.decision[0];
function context(current = tasks(), patch = {}, mode = 'delete') {
    const config = merge(base, patch), h = harness(config, mode);
    let batch = 0, policy = h.policy;
    function step(ts = current, options = {}) {
        h.step([], { advance: options.advance ?? 20 });
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...ts.map(t => ({ ...t, originProp: t.originProp ? { ...t.originProp } : undefined }))],
            freeSpaceOnDisk: 100 * GiB, uploadSpeed: 10 * MiB, downloadSpeed: 0,
            queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0, ...options.data };
        h.context.global.runningClient = { 'test-client': { maindata: md,
            lastMaindataSuccessTime: h.time - (options.age ?? 0), status: options.healthy ?? true } };
        assert.equal(policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { state, latest: state.latest, maindata: md };
    }
    function warm(ts = current, n = 8, options = {}) { let r; for (let i = 0; i < n; i++) r = step(ts, options); return r; }
    function issue(r) { const t = r.maindata.torrents.find(t => t.hash === pick(r)?.hash); return t ? policy(r.maindata, t) : false; }
    return { h, step, warm, issue, config,
        reload(patch, nextMode = mode) { policy = new vm.Script(render(merge(config, patch), nextMode).code).runInContext(h.context); },
        get store() { return h.context.global._vertexBufferV4.inventoryV1.get('test-client:test-rule:' + mode); } };
}

test('v15 opt-in exposes configurable 300/280 completed counts and 15h minimum, default template stays disabled', () => {
    const cfg = render().config;
    assert.equal(cfg.inventoryRetirement.enabled, false);
    assert.equal(cfg.inventoryRetirement.maxCompleted, 300);
    assert.equal(cfg.inventoryRetirement.resumeCompleted, 280);
    assert.equal(cfg.inventoryRetirement.minSeedSeconds, 54000);
    assert.equal(cfg.inventoryRetirement.coldSeconds, 86400);
    assert.equal(cfg.inventoryRetirement.maxRatioBonusSeconds, 43200);
    assert.equal(cfg.inventoryRetirement.intervalSeconds, 1800);
    assert.equal(cfg.inventoryRetirement.maxPerDay, 24);
    assert.equal(cfg.observation.minSeedAgeSeconds, 600);
    assert.equal(render(optIn).config.inventoryRetirement.enabled, true);
    const r = context(tasks(), { inventoryRetirement: { enabled: false } }).warm();
    assert.equal(pick(r), undefined); assert.equal(r.latest.inventoryRetirement, undefined);
});

test('v15 inclusive entry and lower exit hysteresis count managed complete tasks, not just deletion candidates', () => {
    const ts = tasks(), x = context(ts);
    assert.equal(x.step(ts.slice(0, 2)).latest.inventoryRetirement.active, false);
    let r = x.step(ts.slice(0, 3)); assert.equal(r.latest.inventoryRetirement.active, true);
    assert.equal(r.latest.inventoryRetirement.managedCompleted, 3);
    r = x.step(ts.slice(0, 2)); assert.equal(r.latest.inventoryRetirement.active, true);
    r = x.step(ts.slice(0, 1)); assert.equal(r.latest.inventoryRetirement.active, false);
    const ys = ts.map(t => ({ ...t, uploadSpeed: MiB, completedTime: 1800000000 - 60 }));
    r = x.step(ys); assert.equal(r.latest.inventoryRetirement.managedCompleted, 4);
    assert.equal(r.latest.inventoryRetirement.qualified, 0);
});

test('v15 permanent exclusions do not count, category-required and active tasks still occupy managed inventory', () => {
    const ts = [seed('a', 'one', { category: 'keep' }), seed('b', 'one', { tracker: 'none.exists' }),
        seed('c', 'two', { category: 'FREE|100H' }), seed('d', 'two', { uploadSpeed: MiB })];
    const r = context(ts).warm();
    assert.equal(r.latest.inventoryRetirement.completedCount, 5);
    assert.equal(r.latest.inventoryRetirement.managedCompleted, 2);
    assert.equal(r.latest.inventoryRetirement.active, false);
});

test('v15 completed stock includes unsafe or incomplete-metadata completed tasks without granting deletion eligibility', () => {
    const ts = [seed('a', 'one'), seed('b', 'one'), seed('missing-data', 'missing', { uploaded: undefined }),
        seed('checking', 'checking', { state: 'checkingUP' })];
    const r = context(ts).warm();
    assert.equal(r.latest.inventoryRetirement.managedCompleted, 4);
    assert.equal(r.latest.inventoryRetirement.qualified, 2);
    assert.equal(pick(r).hash, 'a');
});

test('v15 entry counts exactly 300 completed tasks and rejects duplicate hashes', () => {
    const ts = Array.from({ length: 300 }, (_, i) => seed('h' + i, 'g' + Math.floor(i / 2)));
    const x = context(ts, { inventoryRetirement: { maxCompleted: 300, resumeCompleted: 280 } });
    assert.equal(x.step(ts.slice(0, 299)).latest.inventoryRetirement.active, false);
    const r = x.step([...ts, ts[0]]);
    assert.equal(r.latest.inventoryRetirement.managedCompleted, 300);
    assert.equal(r.latest.inventoryRetirement.active, true);
});

test('v15 strict quiet evidence warms from new observations, not historical age or a zero-speed snapshot', () => {
    const x = context(); let r = x.warm(undefined, 6);
    assert.equal(pick(r), undefined); assert.equal(r.latest.inventoryRetirement.qualified, 0);
    r = x.step(); assert.equal(pick(r).reason, 'inventory-cold-completed');
    assert.equal(pick(r).inventoryRetirement.quietSeconds, 120);
    assert.equal(pick(r).storage.directReclaimBytes, 0);
    assert.equal(pick(r).storage.deleteFilesPlanned, false);
    assert.equal(x.issue(r), true);
});

test('v15 respects actual 15h seed counter and completion age; added age is not a fallback', () => {
    for (const patch of [{ originProp: { seeding_time: 53999 } }, { completedTime: 1800000000 - 1000 },
        { completedTime: 0 }, { completedTime: undefined }, { originProp: { seeding_time: -1 } },
        { originProp: { seeding_time: NaN } }]) {
        const ts = tasks().map(t => ({ ...t, ...patch }));
        assert.equal(pick(context(ts).warm()), undefined, JSON.stringify(patch));
    }
    const ts = tasks().map(t => ({ ...t, originProp: { seeding_time: 54000 } }));
    assert.equal(pick(context(ts).warm()).reason, 'inventory-cold-completed');
});

test('v15 unknown reported seed time uses only its own effective seeding observations', () => {
    const ts = tasks().map(t => ({ ...t, originProp: undefined }));
    assert.equal(pick(context(ts).warm()), undefined);
    const r = context(ts, { inventoryRetirement: { minSeedSeconds: 100 } }).warm();
    assert.equal(pick(r).inventoryRetirement.seedingSeconds, 100);
});

test('v15 log-shaped historical ratio grace is bounded and uses uploaded/full size', () => {
    for (const [ratio, required] of [[0, 120], [1, 140], [3, 160], [7, 180], [100, 180]]) {
        const ts = tasks().map(t => ({ ...t, uploaded: ratio * GiB, downloaded: 1, originProp: { seeding_time: 86400, ratio: 999999 } }));
        const x = context(ts, { inventoryRetirement: { ratioBonusSeconds: 20 } });
        let r = x.warm(ts, required / 20);
        assert.equal(pick(r), undefined, String(ratio));
        r = x.step(); assert.equal(pick(r).inventoryRetirement.requiredQuietSeconds, required);
        assert.equal(pick(r).inventoryRetirement.historicalUploadOverSize, ratio);
    }
});

test('v15 even one byte of renewed upload, changed counters or nonzero instantaneous activity resets quiet evidence', () => {
    for (const patch of [{ uploadSpeed: 1 }, { downloadSpeed: 1 }, { uploaded: 1 }, { downloaded: GiB + 1 }]) {
        const ts = tasks(), x = context(ts); x.warm(ts, 6);
        const changed = ts.map(t => ({ ...t, ...patch }));
        const r = x.step(changed); assert.equal(pick(r), undefined);
        assert.ok([...x.store.tasks.values()].every(s => s.quietSeconds === 0));
    }
});

test('v15 identity, completion, category, tracker, storage path and counter rollback invalidate quiet history', () => {
    for (const patch of [{ addedTime: 1799000000 }, { completedTime: 1799900000 }, { completed: GiB - 1 },
        { category: 'FREE|other' }, { tracker: 'other.invalid' }, { savePath: '/changed' }, { size: 2 * GiB },
        { uploaded: 0, downloaded: 0 }, { originProp: { seeding_time: 100 } }]) {
        const ts = tasks().map(t => ({ ...t, uploaded: GiB })), x = context(ts); x.warm(ts);
        const r = x.step(ts.map(t => ({ ...t, ...patch })));
        assert.equal(pick(r), undefined, JSON.stringify(patch));
    }
});

test('v15 paused, stopped, checking, missing, downloading and hard-protected tasks never become inventory candidates', () => {
    for (const patch of [{ state: 'pausedUP' }, { state: 'stoppedUP' }, { state: 'queuedUP' }, { state: 'checkingUP' },
        { state: 'missingFiles' }, { state: 'error' }, { state: 'downloading', progress: .9 },
        { category: 'FREE|keep' }, { tracker: 'none.exists' }, { tracker: '' }, { category: 'FREE|100H' }]) {
        const ts = tasks().map(t => ({ ...t, ...patch }));
        assert.equal(pick(context(ts).warm()), undefined, JSON.stringify(patch));
    }
});

test('v15 gaps, stale or unhealthy snapshots cannot credit the cold window', () => {
    for (const options of [{ advance: 31 }, { age: 21 }, { healthy: false }, { advance: -1 }]) {
        const x = context(); x.warm(); const r = x.step(undefined, options);
        assert.equal(pick(r), undefined, JSON.stringify(options));
        assert.ok([...x.store.tasks.values()].every(s => s.quietSeconds === 0));
    }
    const x = context(), r = x.warm();
    const seconds = pick(r).inventoryRetirement.quietSeconds;
    x.step(undefined, { advance: 0 });
    assert.ok([...x.store.tasks.values()].every(s => s.quietSeconds === seconds));
});

test('v18 production evidence targets30s, samples every40s on20s rounds and catches intervening counters', () => {
    const ts = tasks(), x = context(ts, { inventoryRetirement: { maxEvidenceGapSeconds: 90 } });
    assert.equal(x.step().latest.inventoryRetirement.evaluated, true);
    assert.equal(x.step().latest.inventoryRetirement.evaluated, false);
    let r = x.step(); assert.equal(r.latest.inventoryRetirement.evaluated, true);
    assert.equal(r.latest.inventoryRetirement.evidenceIntervalSeconds, 30);
    assert.ok([...x.store.tasks.values()].every(s => s.quietSeconds === 40));
    const changed = ts.map(t => ({ ...t, uploaded: 1 }));
    assert.equal(x.step(changed).latest.inventoryRetirement.evaluated, false);
    r = x.step(changed); assert.equal(r.latest.inventoryRetirement.evaluated, true);
    assert.ok([...x.store.tasks.values()].every(s => s.quietSeconds === 0));
    assert.equal(pick(r), undefined);
});

test('v15 skipped low-frequency evidence rounds cannot bridge an unhealthy snapshot', () => {
    const x = context(tasks(), { inventoryRetirement: { maxEvidenceGapSeconds: 90 } });
    x.step(); x.step(); x.step();
    assert.ok([...x.store.tasks.values()].every(s => s.quietSeconds === 40));
    const bad = x.step(undefined, { healthy: false });
    assert.equal(bad.latest.inventoryRetirement.evaluated, false);
    assert.equal(x.store.tasks.size, 0);
    const next = x.step(); assert.equal(next.latest.inventoryRetirement.evaluated, true);
    assert.ok([...x.store.tasks.values()].every(s => s.quietSeconds === 0));
});

test('v15 removal prunes bounded evidence and a reappearing task must warm again', () => {
    const ts = tasks(), x = context(ts); x.warm();
    x.step(ts.slice(2)); assert.equal(x.store.tasks.size, 2);
    const r = x.step(ts.slice(0, 2)); assert.equal(x.store.tasks.size, 2);
    assert.equal(pick(r), undefined);
});

test('v15 shared-only trial requires true native group identity and retains one normal completed companion', () => {
    for (const ts of [tasks().map(t => ({ ...t, name: t.hash })), tasks().map(t => ({ ...t, savePath: undefined })),
        tasks().map(t => ({ ...t, savePath: undefined, originProp: { seeding_time: 86400, bufferStorage: { known: true, sharedPeers: 1 } } }))]) {
        const r = context(ts).warm(); assert.ok(r.latest.inventoryRetirement.qualified > 0);
        assert.equal(pick(r), undefined);
    }
    const ts = [seed('a', 'one'), seed('b', 'one', { category: 'keep' })];
    const x = context(ts, { inventoryRetirement: { maxCompleted: 1, resumeCompleted: 0 } });
    const r = x.warm(); assert.equal(pick(r).hash, 'a');
    assert.equal(pick(r).inventoryRetirement.companionHash, 'b');
    assert.equal(x.issue(r), true);
});

test('v15 shared trial never removes a group last member or launches a multi-step file-reclaim plan', () => {
    const ts = tasks(), x = context(ts), r = x.warm(); assert.equal(x.issue(r), true);
    assert.equal(pick(r).groupReclaim, undefined); assert.equal(r.state.activeGroup, null);
    const left = ts.filter(t => t.hash !== pick(r).hash);
    const next = x.warm(left, 4);
    assert.equal(pick(next).hash, 'c');
    assert.equal(pick(next).inventoryRetirement.companionHash, 'd');
    assert.equal(x.issue(next), true);
    const last = x.warm(left.filter(t => t.hash !== 'c'), 4);
    assert.equal(last.latest.inventoryRetirement.qualified, 2);
    assert.equal(last.latest.inventoryRetirement.eligible, 0);
    assert.equal(pick(last), undefined);
});

test('v15 optional unique-file retirement still ranks equally cold shared task first', () => {
    const ts = [...tasks(), seed('unique')];
    const r = context(ts, { inventoryRetirement: { sharedOnly: false } }).warm();
    assert.equal(pick(r).hash, 'a'); assert.equal(pick(r).storage.directReclaimBytes, 0);
    const x = context([seed('unique'), seed('other')], { inventoryRetirement: { sharedOnly: false, maxCompleted: 2, resumeCompleted: 0 } });
    assert.equal(pick(x.warm()).reason, 'inventory-cold-completed');
});

test('v15 deterministic ranking and retained companion do not depend on input order', () => {
    const a = context(tasks()).warm(), b = context(tasks().reverse()).warm();
    assert.equal(pick(a).hash, pick(b).hash);
    assert.equal(pick(a).inventoryRetirement.companionHash, pick(b).inventoryRetirement.companionHash);
});

test('v15 space, critical, IO, bandwidth pressure and unknown inputs keep inventory out of the original resource chain', () => {
    for (const data of [{ freeSpaceOnDisk: 49 * GiB }, { freeSpaceOnDisk: 30 * GiB },
        { freeSpaceOnDisk: undefined }, { downloadSpeed: 100 * MiB },
        { queuedIO: 200, readCacheOverload: 20 }, { queuedIO: undefined }]) {
        const x = context(); x.warm(); const r = x.step(undefined, { data });
        assert.notEqual(pick(r)?.reason, 'inventory-cold-completed', JSON.stringify(data));
    }
});

test('v15 stalled-zero-progress cleanup is not displaced by inventory retirement', () => {
    const dead = fixture('dead', { state: 'stalledDL', category: 'FREE', progress: 0, completed: 0,
        uploaded: 0, downloaded: 0, completedTime: 0 });
    const r = context([...tasks(), dead], { stalledCleanup: { enabled: true,
        minAgeSeconds: 1000, minObservedSeconds: 120, maxEvidenceGapSeconds: 30 } }).warm();
    assert.equal(pick(r).reason, 'stalled-zero-progress');
    assert.equal(r.latest.inventoryRetirement.selected, false);
});

test('v15 pending space or shared group plan yields no inventory action', () => {
    for (const type of ['space', 'group']) {
        const x = context(); const r = x.warm();
        if (type === 'space') r.state.pendingSpace.set('a', { at: x.h.time, batch: -1 });
        else r.state.activeGroup = { key: 'missing', id: 'synthetic', identities: new Map([['a', 1]]), until: x.h.time + 100 };
        if (type === 'space') assert.equal(pick(x.step()), undefined);
        else assert.equal(x.issue(r), false);
    }
});

test('v15 unique true consumes inventory budget once even with logging disabled and repeated cached calls', () => {
    const x = context(tasks(), { logging: { enabled: false } }), r = x.warm();
    assert.equal(x.issue(r), true); assert.equal(x.issue(r), true);
    assert.equal(x.store.issuedAt.length, 1); assert.equal(x.store.pending.size, 1);
    assert.equal(r.state.window.inventoryReturns, 1);
    assert.equal(x.h.logs.length, 0);
    assert.equal(pick(x.step()), undefined);
});

test('v15 per-action interval, pending and rolling24h attempt budget are independent of the ordinary30s cooldown', () => {
    const ts = tasks(), x = context(ts), first = x.warm(); x.issue(first);
    const remaining = ts.filter(t => t.hash !== pick(first).hash);
    assert.equal(pick(x.step(remaining)), undefined);
    assert.equal(pick(x.step(remaining)), undefined);
    const second = x.step(remaining); assert.equal(pick(second).reason, 'inventory-cold-completed'); x.issue(second);
    const third = x.warm(ts, 4); assert.equal(third.latest.inventoryRetirement.budgetReady, false);
    assert.equal(pick(third), undefined); assert.equal(x.store.issuedAt.length, 2);
    // A new rolling-day cutoff, not a calendar-midnight reset.
    x.store.issuedAt = [x.h.time - 86400 + 50, x.h.time - 86400 + 50];
    assert.equal(pick(x.step(ts)), undefined); assert.equal(pick(x.step(ts)), undefined);
    const expired = x.step(ts, { advance: 20 });
    assert.equal(pick(expired).reason, 'inventory-cold-completed');
});

test('v15 observe shows candidates but never issues a plan, pending item or deletion budget', () => {
    const x = context(tasks(), {}, 'observe'), r = x.warm();
    assert.equal(pick(r).reason, 'inventory-cold-completed');
    assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
    assert.equal(x.store.pending.size, 0); assert.equal(r.state.activeGroup, null);
    assert.equal(x.h.logs.filter(s => s.startsWith('BUFFER_POLICY_EVENT ')).length, 0);
});

test('v15 return guard rejects renewed upload, counters, minimum seed, completion, state or identity changes', () => {
    const changes = [t => { t.uploadSpeed = 1; }, t => { t.uploaded++; }, t => { t.downloaded++; },
        t => { t.downloadSpeed = 1; }, t => { t.originProp.seeding_time = 1; },
        t => { t.completedTime++; }, t => { t.progress = .99; }, t => { t.state = 'pausedUP'; },
        t => { t.completed--; }, t => { t.category = 'keep'; }, t => { t.tracker = 'none.exists'; }];
    for (const change of changes) {
        const x = context(), r = x.warm(); change(r.maindata.torrents.find(t => t.hash === pick(r).hash));
        assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
    }
});

test('v15 return guard rejects stale/unhealthy data, recovered count, companion changes and current resource pressure', () => {
    const changes = [
        (x, r) => { x.h.context.global.runningClient['test-client'].lastMaindataSuccessTime -= 21; },
        (x, r) => { x.h.context.global.runningClient['test-client'].status = false; },
        (x, r) => { r.maindata.torrents.splice(2); },
        (x, r) => { r.maindata.torrents.find(t => t.hash === pick(r).inventoryRetirement.companionHash).addedTime++; },
        (x, r) => { r.maindata.freeSpaceOnDisk = 59 * GiB; },
        (x, r) => { r.maindata.downloadSpeed = 110 * MiB; },
        (x, r) => { r.maindata.queuedIO = 200; },
        (x, r) => { r.maindata.writeCacheOverload = 20; },
        (x, r) => { r.state.pendingSpace.set('a', { at: x.h.time, batch: -1 }); }
    ];
    for (const change of changes) {
        const x = context(), r = x.warm(); change(x, r);
        assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
    }
});

test('v15 compatible build reload preserves quiet evidence and attempt ledger, changed protection resets only evidence', () => {
    const x = context(), first = x.warm(); x.issue(first);
    const store = x.store, issued = store.issuedAt.slice(), quiet = store.tasks.get('c').quietSeconds;
    x.reload({ logging: { intervalSeconds: 1 } });
    x.warm(undefined, 4);
    assert.equal(x.store, store); assert.ok(store.tasks.get('c').quietSeconds > quiet);
    assert.deepEqual(store.issuedAt, issued);
    x.reload({ protection: { excludeCategories: ['keep', 'never-delete'] } });
    x.step(); assert.equal(store.tasks.get('c').quietSeconds, 0);
    assert.deepEqual(store.issuedAt, issued);
});

test('v15 stale/state-limit rejection resets inventory evidence but never clears issued budget', () => {
    for (const options of [{ age: 1000 }, { data: { torrents: Array(20001).fill(sentinel) } }]) {
        const x = context(), r = x.warm(); x.issue(r);
        const next = x.step(undefined, options);
        assert.equal(next.state.decision.length, 0); assert.equal(x.store.tasks.size, 0);
        assert.equal(x.store.issuedAt.length, 1);
    }
});

test('v15 evaluation error clears quiet evidence without erasing a previous attempt ledger', () => {
    const x = context(), r = x.warm(); x.issue(r);
    x.reload({ inventoryRetirement: { maxPerDay: 0 } });
    const next = x.step(); assert.equal(next.latest.reason, 'error');
    assert.equal(x.store.tasks.size, 0); assert.equal(x.store.issuedAt.length, 1);
});

test('v15 inventory cooldown never becomes an additional space cooldown', () => {
    const ts = tasks(), x = context(ts), r = x.warm(); x.issue(r);
    const next = x.step([...ts.filter(t => t.hash !== pick(r).hash), seed('direct')],
        { advance: 40, data: { freeSpaceOnDisk: 30 * GiB } });
    assert.ok(['space-critical', 'space-low'].includes(pick(next).reason));
    assert.equal(x.issue(next), true);
});

test('v15 telemetry separates candidates/true from successes and leaks neither group path nor hidden guards', () => {
    const x = context(), r = x.warm(); assert.equal(x.store.issuedAt.length, 0);
    assert.ok(r.latest.inventoryRetirement.selected); x.issue(r);
    const events = x.h.logs.filter(s => s.startsWith('BUFFER_POLICY_EVENT ')).map(s => JSON.parse(s.slice(20)));
    assert.equal(events.length, 1); assert.equal(events[0].candidate.reason, 'inventory-cold-completed');
    assert.equal(events[0].inventoryRetirement.maxCompleted, 3);
    assert.equal(events[0].candidate.inventoryRetirement.requiredQuietSeconds, 120);
    assert.ok(!JSON.stringify(events).includes('/private/'));
    assert.ok(!JSON.stringify(events).includes('inventoryGuard'));
    assert.ok(!JSON.stringify(events).includes('guardIdentity'));
});

test('v15 production 300/15h/24h/30min/24-per-day settings survive a full50h simulated execute lifecycle', () => {
    const ts = Array.from({ length: 350 }, (_, i) => seed('s' + String(i).padStart(3, '0'), 'g' + Math.floor(i / 2)));
    const x = context(ts, merge(optIn, { logging: { enabled: false }, inventoryRetirement: {
        coldSeconds: 86400, ratioBonusSeconds: 14400, maxRatioBonusSeconds: 43200,
        intervalSeconds: 1800, maxPerDay: 24, maxEvidenceGapSeconds: 90 } }));
    let live = ts, begun = null, latest; const issued = [];
    for (let i = 0; i <= 50 * 60; i++) {
        latest = x.step(live, { advance: 60 });
        if (begun === null) begun = x.h.time;
        if (pick(latest)) {
            assert.equal(pick(latest).reason, 'inventory-cold-completed');
            assert.ok(x.h.time - begun >= 86400);
            assert.ok(pick(latest).inventoryRetirement.seedingSeconds >= 15 * 3600);
            assert.equal(pick(latest).storage.directReclaimBytes, 0);
            assert.equal(x.issue(latest), true);
            issued.push(x.h.time);
            live = live.filter(t => t.hash !== pick(latest).hash);
        }
    }
    latest = x.step(live, { advance: 60 }); // Confirm the last issued member's disappearance in a separate snapshot.
    assert.ok(issued.length > 24, 'rolling budget must resume after a whole day');
    assert.equal(issued[0] - begun, 86400);
    assert.ok(issued.every((t, i) => !i || t - issued[i - 1] >= 1800));
    assert.ok(issued.every(t => issued.filter(u => u <= t && t - u < 86400).length <= 24));
    assert.equal(latest.state.window.inventoryReturns, issued.length);
    assert.equal(live.length, 350 - issued.length);
    assert.equal(x.store.tasks.size, live.length);
});

test('v15 null inventory configuration fails closed rather than throwing from the error handler', () => {
    const x = context(tasks(), { inventoryRetirement: null });
    const r = x.step(); assert.equal(r.latest.reason, 'error');
    assert.equal(pick(r), undefined);
});

test('v15 malformed config or missing prerequisites fail closed; valid zero ratio bonus remains supported', () => {
    for (const patch of [{ maxCompleted: 1.5 }, { maxCompleted: 0 }, { resumeCompleted: 3 }, { resumeCompleted: -1 },
        { minSeedSeconds: 0 }, { coldSeconds: 0 }, { maxRatioBonusSeconds: 8 * 86400 },
        { enabled: 'yes' }, { sharedOnly: 'yes' }, { maxPerDay: 0 }, { maxPerDay: 257 },
        { intervalSeconds: 0 }, { maxEvidenceGapSeconds: 301 }]) {
        const r = context(tasks(), { inventoryRetirement: patch }).step();
        assert.equal(r.latest.reason, 'error', JSON.stringify(patch)); assert.equal(pick(r), undefined);
    }
    for (const patch of [{ executionGuard: { enabled: false } }, { maxDelete: 2 }, { sharedDataReclaim: { enabled: false } }])
        assert.equal(context(tasks(), patch).step().latest.reason, 'error');
    assert.equal(context().warm().latest.inventoryRetirement.qualified, 4);
});
