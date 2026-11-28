const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, render, merge } = require('./policy-tools.cjs');
const profile = require('./inventory-old-seed-v21-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = merge(merge(require('./inventory-v15-profile.cjs'), profile), {
    inventoryRetirement: { maxCompleted: 3, resumeCompleted: 1, coldSeconds: 120, ratioBonusSeconds: 0 },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { enabled: false }
});
const seed = (hash, patch = {}) => fixture(hash, { name: hash, category: 'FREE', state: 'stalledUP',
    size: GiB, completed: GiB, uploaded: 0, downloaded: GiB, addedTime: 1800000000 - 10 * 86400,
    completedTime: 1800000000 - 5 * 86400, savePath: '/private/inventory-v21',
    originProp: { seeding_time: 5 * 86400 }, ...patch });
const tasks = () => ['a', 'b', 'c', 'd'].map(h => seed(h));
const sentinel = seed('sentinel', { category: 'keep' });
function context(patch = {}, mode = 'delete') {
    const cfg = merge(base, patch), h = harness(cfg, mode); let policy = h.policy, batch = 0;
    function step(advance = 40, ts = tasks(), options = {}) {
        h.step([], { advance, clientId: 'clock-only' });
        const md = { clientId: 'old-seed-test', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...ts.map(t => ({ ...t, originProp: t.originProp ? { ...t.originProp } : undefined }))],
            freeSpaceOnDisk: 100 * GiB, uploadSpeed: MiB, downloadSpeed: 0, queuedIO: 0,
            readCacheOverload: 0, writeCacheOverload: 0, ...options.data };
        h.context.global.runningClient = { 'old-seed-test': { maindata: md,
            lastMaindataSuccessTime: h.time - (options.age ?? 0), status: options.healthy ?? true } };
        assert.equal(policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('old-seed-test:test-rule');
        return { state, md, inventory: state.latest.inventoryRetirement, selected: state.decision[0] };
    }
    function warm(ts = tasks(), options = {}, seconds = 240) {
        let r = step(0, ts, options); for (let at = 0; at < seconds; at += 40) r = step(40, ts, options); return r;
    }
    function issue(r) { const t = r.md.torrents.find(t => t.hash === r.selected?.hash); return t ? policy(r.md, t) : false; }
    function reload(patch) { policy = new vm.Script(render(merge(cfg, patch), mode).code).runInContext(h.context); }
    return { h, step, warm, issue, reload, cfg,
        get store() { return h.context.global._vertexBufferV4.inventoryV1.get('old-seed-test:test-rule:' + mode); } };
}

test('v21 opt-in keeps template/legacy behavior and pending P1/P2 disabled', () => {
    const legacy = render().config, cfg = render(profile).config;
    assert.equal(legacy.inventoryRetirement.enabled, false); assert.equal(legacy.inventoryRetirement.oldSeedMode, false);
    assert.equal(cfg.inventoryRetirement.oldSeedMode, true); assert.equal(cfg.inventoryRetirement.oldSeedSeconds, 172800);
    assert.equal(cfg.inventoryRetirement.minSeedSeconds, 54000); assert.equal(cfg.inventoryRetirement.coldSeconds, 86400);
    assert.equal(cfg.inventoryRetirement.maxCompleted, 300); assert.equal(cfg.inventoryRetirement.resumeCompleted, 280);
    assert.equal(cfg.inventoryRetirement.intervalSeconds, 300); assert.equal(cfg.inventoryRetirement.maxPerDay, 100);
    assert.equal(cfg.inventoryRetirement.sharedOnly, false);
    assert.equal(cfg.recoveryTailReclaim?.enabled ?? false, false); assert.equal(cfg.groupStartAdmission?.enabled ?? false, false);
});

test('v21 count-driven branch selects unique old cold tasks without claiming torrent-only reclaim', () => {
    const x = context(), r = x.warm();
    assert.equal(r.inventory.policy, 'count-old-low-value'); assert.equal(r.inventory.minSeedSeconds, 172800);
    assert.equal(r.inventory.completedCount, 5); assert.equal(r.inventory.excludedCompleted, 1);
    assert.equal(r.inventory.managedCompleted, 4); assert.equal(r.inventory.remainingToResume, 3);
    assert.equal(r.inventory.eligibleUnique, 4); assert.equal(r.inventory.eligibleShared, 0);
    assert.equal(r.selected.reason, 'inventory-cold-completed'); assert.equal(r.selected.storage.deleteFilesPlanned, true);
    assert.equal(r.selected.storage.directReclaimBytes, GiB); assert.equal(x.issue(r), true);
    assert.equal(x.issue(r), true); assert.equal(x.store.issuedAt.length, 1, 'same cached true charged once');
});

test('v21 remains soft managed-count hysteresis: young/active/HR occupy count, keep does not', () => {
    const ts = [seed('young', { completedTime: 1800000000 - 3600 }), seed('hr', { category: 'FREE|999H' }),
        seed('active', { uploadSpeed: MiB }), seed('manual', { category: 'keep' })];
    const r = context().warm(ts);
    assert.equal(r.inventory.managedCompleted, 3); assert.equal(r.inventory.active, true);
    assert.equal(r.inventory.excludedCompleted, 2); assert.equal(r.inventory.eligible, 0);
    assert.equal(r.selected, undefined);
});

for (const [label, patch] of [
    ['reported seed below48h', { originProp: { seeding_time: 172799 } }],
    ['completed below48h', { completedTime: 1800000000 - 172000 }],
    ['only old added time', { completedTime: 0 }],
    ['negative reported seed', { originProp: { seeding_time: -1 } }],
    ['NaN reported seed', { originProp: { seeding_time: NaN } }],
    ['manual protection', { category: 'keep' }], ['HR', { category: 'FREE|999H' }],
    ['explicit HR token', { category: 'FREE|HR' }],
    ['paused', { state: 'pausedUP' }], ['checking', { state: 'checkingUP' }],
    ['upload activity', { uploadSpeed: 1 }], ['download activity', { downloadSpeed: 1 }]
]) test('v21 refuses ' + label, () => {
    assert.equal(context().warm(tasks().map(t => ({ ...t, ...patch }))).selected, undefined);
});

test('v21 numeric HR requires actual seed evidence or its configured ratio alternative, not old completion alone', () => {
    const ts = tasks().map(t => ({ ...t, category: 'FREE|100H', originProp: { seeding_time: 172800 } }));
    const blocked = context().warm(ts); assert.equal(blocked.selected, undefined);
    assert.equal(blocked.inventory.progress.blocked.protectionOrHistory, 4);
    const met = ts.map(t => ({ ...t, originProp: { seeding_time: 100 * 3600 } }));
    assert.ok(context().warm(met).selected);
    const ratio = ts.map(t => ({ ...t, category: 'FREE|100H|R1', uploaded: GiB }));
    assert.ok(context().warm(ratio).selected, 'retain the existing configured hours OR ratio semantics');
});

test('v21 cached numeric-HR proof cannot disappear into the shorter default48h observation fallback', () => {
    const ts = tasks().map(t => ({ ...t, category: 'FREE|100H', originProp: { seeding_time: 100 * 3600 } }));
    const x = context(), r = x.warm(ts); assert.equal(r.selected.inventoryRetirement.minSeedSeconds, 100 * 3600);
    x.store.tasks.get(r.selected.hash).seedSeconds = 172800; // Guard-only fixture: observed48h is insufficient for100H.
    delete r.md.torrents.find(t => t.hash === r.selected.hash).originProp.seeding_time;
    assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
});

test('v21 unknown seed fallback can accumulate a per-category requirement above the base cap', () => {
    // Unit-duration gate:1H category above the intentionally shortened100s base; production48h gates remain tested below.
    const x = context({ inventoryRetirement: { minSeedSeconds: 100, oldSeedSeconds: 100 } });
    const ts = tasks().map(t => ({ ...t, category: 'FREE|1H', originProp: undefined })); let r = x.step(0, ts);
    for (let at = 40; at <= 3600; at += 40) { r = x.step(40, ts); if (at < 3600) assert.equal(r.selected, undefined); }
    assert.equal(r.selected.inventoryRetirement.seedingSeconds, 3600);
    assert.equal(r.selected.inventoryRetirement.minSeedSeconds, 3600); assert.equal(x.issue(r), true);
});

test('v21 inclusive48h gate uses max(base minimum, old seed minimum)', () => {
    const ts = tasks().map(t => ({ ...t, originProp: { seeding_time: 172800 } }));
    assert.ok(context().warm(ts).selected);
    assert.equal(context({ inventoryRetirement: { minSeedSeconds: 200000 } }).warm(ts).selected, undefined);
});

test('v21 full production-duration fallback requires48h fresh observed seed, without backfill', () => {
    const x = context({ inventoryRetirement: { coldSeconds: 86400, ratioBonusSeconds: 14400, maxRatioBonusSeconds: 43200 } });
    const ts = tasks().map(t => ({ ...t, category: 'FREE|24H', originProp: undefined }));
    let r = x.step(0, ts);
    for (let at = 40; at <= 172800; at += 40) {
        r = x.step(40, ts);
        if (at < 172800) assert.equal(r.selected, undefined, 'no early qualification at ' + at);
    }
    assert.equal(r.inventory.progress.longestQuietSeconds, 172800);
    assert.equal(r.selected.inventoryRetirement.seedingSeconds, 172800);
    assert.equal(r.selected.inventoryRetirement.requiredQuietSeconds, 86400);
    assert.equal(x.issue(r), true);
});

test('v21 full production cold requirement remains24h plus bounded historical ratio grace', () => {
    const x = context({ inventoryRetirement: { coldSeconds: 86400, ratioBonusSeconds: 14400, maxRatioBonusSeconds: 43200 } });
    const ts = tasks().map(t => ({ ...t, uploaded: 7 * GiB })); let r = x.step(0, ts);
    for (let at = 40; at <= 129600; at += 40) {
        r = x.step(40, ts);
        if (at < 129600) assert.equal(r.selected, undefined);
    }
    assert.equal(r.selected.inventoryRetirement.requiredQuietSeconds, 129600);
    assert.equal(x.issue(r), true);
});

for (const [label, change] of [['one uploaded byte', { uploaded: 1 }], ['one downloaded byte', { downloaded: GiB + 1 }],
    ['speed', { uploadSpeed: 1 }], ['counter rollback', { downloaded: 0 }], ['path', { savePath: '/changed' }]])
    test('v21 real evidence reset still applies to ' + label, () => {
        const x = context(); x.warm(); const r = x.step(40, tasks().map(t => ({ ...t, ...change })));
        assert.equal(r.selected, undefined); assert.equal(r.inventory.progress.longestQuietSeconds, 0);
    });

for (const [label, options] of [['stale', { age: 21 }], ['future', { age: -1 }], ['unhealthy', { healthy: false }]])
    test('v21 ' + label + ' evidence invalidates stock but not the attempt ledger', () => {
        const x = context(); x.warm(); x.store.issuedAt.push(x.h.time);
        const r = x.step(20, tasks(), options);
        assert.equal(r.inventory.stockKnown, false); assert.equal(r.selected, undefined);
        assert.equal(x.store.tasks.size, 0); assert.equal(x.store.issuedAt.length, 1);
    });

test('v21 genuine91s observation gap still resets, even after old-mode migration', () => {
    const x = context(); x.warm(); const r = x.step(91);
    assert.equal(r.selected, undefined); assert.equal(r.inventory.progress.longestQuietSeconds, 0);
});

test('v21 shared-only remains an explicit override and each shared group keeps a companion', () => {
    const ts = tasks().map(t => ({ ...t, name: t.hash < 'c' ? 'shared' : t.name }));
    const x = context({ inventoryRetirement: { sharedOnly: true } }), r = x.warm(ts);
    assert.equal(r.inventory.eligibleShared, 1); assert.equal(r.inventory.eligibleUnique, 0);
    assert.equal(r.selected.storage.deleteFilesPlanned, false); assert.ok(r.selected.inventoryRetirement.companionHash);
    assert.equal(x.issue(r), true);
    const left = ts.filter(t => t.hash !== r.selected.hash); let next;
    for (let i = 0; i < 8; i++) next = x.step(40, left);
    assert.equal(next.selected, undefined, 'last shared member is not removed under sharedOnly');
});

test('v21 colder unique task outranks much less cold shared duplicates; size never ranks quantity candidates', () => {
    const ts = [seed('unique'), seed('shared-a', { name: 'shared', size: 100 * GiB, completed: 100 * GiB }),
        seed('shared-b', { name: 'shared', size: 100 * GiB, completed: 100 * GiB }), seed('other')];
    const x = context(); x.warm(ts);
    // Ranking-only fixture: all underlying evidence gates are already met; change accumulated quiet to isolate ordering.
    x.store.tasks.get('unique').quietSeconds = 8 * 3600;
    const r = x.step(40, ts); assert.equal(r.selected.hash, 'unique');
});

test('v21 same cold band prefers safe duplicate then older completion among equal quiet unique seeds', () => {
    const ts = [seed('old', { completedTime: 1800000000 - 8 * 86400 }), seed('new'),
        seed('share-a', { name: 'shared' }), seed('share-b', { name: 'shared' })];
    const x = context(), r = x.warm(ts); assert.equal(r.selected.storage.sharedPeers, 1);
    const unique = context().warm(ts.slice(0, 2).concat(seed('third'))); assert.equal(unique.selected.hash, 'old');
});

for (const [label, data] of [['low disk', { freeSpaceOnDisk: 34 * GiB }], ['queued IO', { queuedIO: 999999 }],
    ['write overload', { writeCacheOverload: 99 }], ['missing IO', { queuedIO: undefined }],
    ['unknown download rate', { downloadSpeed: undefined }], ['unknown upload rate', { uploadSpeed: undefined }]])
    test('v21 resource precedence still blocks inventory: ' + label, () => {
        const x = context(), r = x.warm(tasks(), { data });
        assert.ok(r.state.decision.every(c => c.reason !== 'inventory-cold-completed'));
    });

test('v21 background bandwidth alone no longer starves count cleanup, while old mode stays idle-only', () => {
    const data = { downloadSpeed: 120 * MiB };
    const x = context(), r = x.warm(tasks(), { data });
    assert.equal(r.state.latest.bandwidthPressure, true); assert.ok(r.selected); assert.equal(x.issue(r), true);
    const legacy = context({ inventoryRetirement: { oldSeedMode: false } });
    assert.equal(legacy.warm(tasks().map(t => ({ ...t, name: 'shared' })), { data }).selected, undefined);
});

test('v21 original recovery watermark remains mandatory, even after build reset loses a prior pressure latch', () => {
    const x = context(), r = x.warm(tasks(), { data: { freeSpaceOnDisk: 55 * GiB } });
    assert.equal(r.selected, undefined); assert.equal(x.issue(r), false);
    const latched = context(); latched.warm(tasks(), { data: { freeSpaceOnDisk: 49 * GiB } });
    const next = latched.step(40, tasks(), { data: { freeSpaceOnDisk: 55 * GiB } });
    assert.equal(next.state.latest.spacePressure, true);
    assert.ok(next.state.decision.every(c => c.reason !== 'inventory-cold-completed'));
    latched.reload({ logging: { intervalSeconds: 61 } });
    const rebuilt = latched.warm(tasks(), { data: { freeSpaceOnDisk: 55 * GiB } });
    assert.equal(rebuilt.selected, undefined, 'never turn build reset into an inventory bypass');
});

for (const [label, mutate] of [['active group', r => { r.state.activeGroup = { key: 'other' }; }],
    ['space pending', r => { r.state.pendingSpace.set('other', { at: r.state.latest.time, batch: 'other' }); }]])
    test('v21 cached return never overrides ' + label, () => {
        const x = context(), r = x.warm(); mutate(r);
        assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
    });

test('v21 actual higher-priority resource candidates still win under background bandwidth', () => {
    const x = context(); const bad = seed('download', { progress: .5, completed: GiB / 2, state: 'downloading',
        downloadSpeed: 120 * MiB, downloaded: GiB / 2, originProp: { connected_seeders: 10, num_complete: 10 } });
    const r = x.warm([...tasks(), bad], { data: { downloadSpeed: 120 * MiB } }, 600);
    assert.ok(r.selected); assert.notEqual(r.selected.reason, 'inventory-cold-completed');
});

for (const [label, mutate] of [
    ['new sharing peer', r => r.md.torrents.push({ ...r.md.torrents.find(t => t.hash === r.selected.hash), hash: 'new-peer' })],
    ['renewed upload', r => { r.md.torrents.find(t => t.hash === r.selected.hash).uploadSpeed = 1; }],
    ['counter changed', r => { r.md.torrents.find(t => t.hash === r.selected.hash).uploaded++; }],
    ['seed counter rollback', r => { r.md.torrents.find(t => t.hash === r.selected.hash).originProp.seeding_time = 172799; }],
    ['disk drops', r => { r.md.freeSpaceOnDisk = 49 * GiB; }],
    ['IO rises', r => { r.md.queuedIO = 999999; }],
    ['count recovers', r => { r.md.torrents = r.md.torrents.filter(t => t.hash === r.selected.hash || t.hash === 'sentinel'); }]
]) test('v21 cached true rechecks ' + label, () => {
    const x = context(), r = x.warm(); mutate(r); assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
});

test('v21 cached shared selection rechecks companion state', () => {
    const x = context(), r = x.warm(tasks().map(t => ({ ...t, name: 'shared' })));
    r.md.torrents.find(t => t.hash === r.selected.inventoryRetirement.companionHash).state = 'checkingUP';
    assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
});

test('v21 execution requires native path; observe hints remain shadow-only and never consume budget', () => {
    const ts = tasks().map(t => ({ ...t, savePath: undefined, originProp: { ...t.originProp,
        bufferStorage: { known: true, sharedPeers: 0 } } }));
    const actual = context(), a = actual.warm(ts); assert.equal(a.selected, undefined);
    assert.equal(a.inventory.eligible, 0);
    const shadow = context({}, 'observe'), b = shadow.warm(ts);
    assert.ok(b.selected); assert.equal(shadow.issue(b), false); assert.equal(shadow.store.issuedAt.length, 0);
});

test('v21 pending,5min spacing and rolling100 attempts all remain enforced', () => {
    const x = context(), r = x.warm(); assert.equal(x.issue(r), true);
    let next = x.step(40); assert.equal(next.selected, undefined, 'pending and interval');
    x.store.pending.clear(); next = x.step(40); assert.equal(next.selected, undefined, 'interval survives pending clear');
    for (let i = 0; i < 6; i++) next = x.step(40); assert.ok(next.selected);
    x.store.issuedAt = Array.from({ length: 100 }, (_, i) => x.h.time - 4000 - i);
    x.store.lastIssuedAt = x.h.time - 4000; next = x.step(40);
    assert.equal(next.selected, undefined); assert.equal(next.inventory.budgetReady, false);
});

test('v21 count lifecycle350 to280 uses one existing branch and stops before protected tasks', () => {
    // Unit-duration cold gate only; production48h/24-36h gates are tested above without shortening them.
    let ts = Array.from({ length: 350 }, (_, i) => seed('h' + String(i).padStart(3, '0')));
    const x = context({ inventoryRetirement: { maxCompleted: 300, resumeCompleted: 280 } });
    let r = x.warm(ts), issued = 0;
    for (let slot = 0; slot < 80; slot++) {
        if (r.selected) { assert.equal(x.issue(r), true); issued++; ts = ts.filter(t => t.hash !== r.selected.hash); }
        for (let i = 0; i < 8; i++) r = x.step(40, ts);
    }
    assert.equal(issued, 70); assert.equal(ts.length, 280); assert.equal(r.inventory.active, false);
    assert.equal(x.store.issuedAt.length, 70); assert.equal(r.inventory.remainingToResume, 0);
});

function asActualLegacySignature(store) {
    const signature = JSON.parse(store.signature); delete signature[1].oldSeedMode; delete signature[1].oldSeedSeconds;
    store.signature = JSON.stringify(signature);
}

test('v21 actual-v18-shaped migration preserves evidence identity, diagnostics, pending and100 ledger without backfill', () => {
    const x = context({ inventoryRetirement: { oldSeedMode: false, sharedOnly: true, intervalSeconds: 1800 } });
    const ts = tasks().map(t => ({ ...t, name: 'shared', originProp: undefined })); x.warm(ts);
    const store = x.store, record = store.tasks.get('a'), quiet = record.quietSeconds, diag = store.diagnostics;
    record.seedSeconds = 54000; asActualLegacySignature(store);
    store.issuedAt = Array.from({ length: 24 }, (_, i) => x.h.time - 3600 - i); store.lastIssuedAt = x.h.time - 3600;
    store.pending.set('a', x.h.time); const ledger = [...store.issuedAt];
    x.reload(profile); const r = x.step(0, ts);
    assert.equal(x.store, store); assert.equal(store.tasks.get('a'), record); assert.equal(record.quietSeconds, quiet);
    assert.equal(record.seedSeconds, 54000, 'do not backfill old capped seed evidence'); assert.equal(store.diagnostics, diag);
    assert.equal(diag.globalResetEvents, 0); assert.equal(store.pending.size, 1); assert.deepEqual([...store.issuedAt], ledger);
    assert.equal(r.inventory.evaluated, true); assert.equal(r.inventory.minSeedSeconds, 172800);
    assert.equal(r.inventory.qualified, 0, 'current48h gate must apply immediately');
});

test('v21 rollback through compatible code retains ledger and quiet evidence', () => {
    const x = context(); x.warm(); const store = x.store, record = store.tasks.get('a'), quiet = record.quietSeconds;
    store.issuedAt = Array.from({ length: 80 }, (_, i) => x.h.time - 4000 - i); store.lastIssuedAt = x.h.time - 4000;
    x.reload({ inventoryRetirement: { oldSeedMode: false, sharedOnly: true, intervalSeconds: 1800, maxPerDay: 24 } });
    const r = x.step(0); assert.equal(x.store, store); assert.equal(store.tasks.get('a'), record);
    assert.equal(record.quietSeconds, quiet); assert.equal(store.issuedAt.length, 80);
    assert.equal(r.inventory.budgetReady, false); assert.equal(store.diagnostics.globalResetEvents, 0);
});

for (const patch of [{ inventoryRetirement: { coldSeconds: 121 } }, { inventoryRetirement: { minSeedSeconds: 55000 } },
    { inventoryRetirement: { ratioBonusSeconds: 1 } }, { inventoryRetirement: { maxEvidenceGapSeconds: 80 } },
    { protection: { excludeCategories: ['keep', 'extra'] } }, { executionGuard: { maxSnapshotAgeSeconds: 19 } }])
    test('v21 action migration never forgives evidence/protection change ' + JSON.stringify(patch), () => {
        const x = context(); x.warm(); x.store.issuedAt.push(x.h.time - 1000);
        x.reload(merge(profile, patch)); const r = x.step(0);
        assert.equal(r.inventory.progress.longestQuietSeconds, 0);
        assert.equal(x.store.diagnostics.globalResetReasons['configuration-changed'], 1); assert.equal(x.store.issuedAt.length, 1);
    });

test('v21 unknown evidence keys cannot be erased by the action-only compatibility whitelist', () => {
    const x = context(); x.warm(); const sig = JSON.parse(x.store.signature); sig[1].unknownEvidenceField = 1;
    x.store.signature = JSON.stringify(sig); x.reload(profile); const r = x.step(0);
    assert.equal(r.inventory.progress.longestQuietSeconds, 0);
    assert.equal(x.store.diagnostics.globalResetReasons['configuration-changed'], 1);
});

for (const signature of ['bad-json', '[]', '["strict-cold-v1",{}, {},20]', '["strict-cold-v2",null,{},20]'])
    test('v21 unknown signature fails closed: ' + signature, () => {
        const x = context(); x.warm(); x.store.signature = signature; x.reload(profile);
        const r = x.step(0); assert.equal(r.inventory.progress.longestQuietSeconds, 0);
        assert.equal(x.store.diagnostics.globalResetReasons['configuration-changed'], 1);
    });

for (const patch of [{ oldSeedMode: 'true' }, { oldSeedSeconds: 0 }, { oldSeedSeconds: Infinity },
    { oldSeedSeconds: 31 * 86400 }, { maxPerDay: 257 }])
    test('v21 invalid config fails closed ' + JSON.stringify(patch), () => {
        const x = context({ inventoryRetirement: patch }); const r = x.step(0);
        assert.equal(r.state.latest.reason, 'error'); assert.equal(r.selected, undefined);
    });
