const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, render, merge, source } = require('./policy-tools.cjs');
const profile = require('./inventory-low-activity-v22-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20, KiB = 1024;
const base = merge(merge(require('./inventory-v15-profile.cjs'), profile), {
    inventoryRetirement: { maxCompleted: 3, resumeCompleted: 1, coldSeconds: 120, ratioBonusSeconds: 0, maxRatioBonusSeconds: 0,
        lowActivity: { recentSeconds: 300 } }, // Unit-only shortened windows; production36h/1h is tested explicitly below.
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { enabled: false }
});
const seed = (hash, patch = {}) => fixture(hash, { name: hash, category: 'FREE', state: 'stalledUP',
    size: GiB, completed: GiB, uploaded: 0, downloaded: GiB, addedTime: 1800000000 - 10 * 86400,
    completedTime: 1800000000 - 5 * 86400, savePath: '/private/inventory-v22', originProp: { seeding_time: 5 * 86400 }, ...patch });
const tasks = (seconds = 0, up = KiB, down = 8, patch = {}) => ['a', 'b', 'c', 'd'].map(h => seed(h, {
    uploaded: seconds * up, downloaded: GiB + seconds * down, uploadSpeed: up, downloadSpeed: down, ...patch }));
const sentinel = seed('sentinel', { category: 'keep' });
function context(patch = {}, mode = 'delete') {
    const cfg = merge(base, patch), h = harness(cfg, mode), start = h.time; let policy = h.policy, batch = 0;
    function step(advance = 40, ts, options = {}) {
        h.step([], { advance, clientId: 'clock-only' });
        ts = typeof ts === 'function' ? ts(h.time - start) : ts || tasks(h.time - start);
        const md = { clientId: 'low-activity-test', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...ts.map(t => ({ ...t, originProp: t.originProp ? { ...t.originProp } : undefined }))],
            freeSpaceOnDisk: 100 * GiB, uploadSpeed: 10 * MiB, downloadSpeed: 0, queuedIO: 0,
            readCacheOverload: 0, writeCacheOverload: 0, ...options.data };
        h.context.global.runningClient = { 'low-activity-test': { maindata: md,
            lastMaindataSuccessTime: h.time - (options.age ?? 0), status: options.healthy ?? true } };
        assert.equal(policy(md, sentinel), false);
        const state = h.context.global._vertexBufferV4.contexts.get('low-activity-test:test-rule');
        return { state, md, inventory: state.latest.inventoryRetirement, selected: state.decision[0] };
    }
    function warm(ts, options = {}, seconds = 400) { let r = step(0, ts, options); for (let at = 0; at < seconds; at += 40) r = step(40, ts, options); return r; }
    function issue(r) { const t = r.md.torrents.find(t => t.hash === r.selected?.hash); return t ? policy(r.md, t) : false; }
    return { h, cfg, step, warm, issue, reload(patch) { policy = new vm.Script(render(merge(cfg, patch), mode).code).runInContext(h.context); },
        get store() { return h.context.global._vertexBufferV4.inventoryV1.get('low-activity-test:test-rule:' + mode); } };
}
const helpers = source.split('// V22_ACTIVITY_HELPERS_START')[1].split('// V22_ACTIVITY_HELPERS_END')[0];
const { window: activityWindow, allowed: activityAllowed } = vm.runInNewContext(
    helpers.slice(helpers.indexOf('\n')) + '\n({window: inventoryActivityWindow, allowed: inventoryActivityAllowed})');
const low = render(profile).config.inventoryRetirement.lowActivity;
function evidence(patch = {}) { return { schema: 'bounded-transfer-v1', at: 1800000000,
    coverageSeconds: 86400, windowSeconds: 86400, recentSeconds: 3600,
    uploadedBytes: 0, downloadedBytes: 0, recentUploadedBytes: 0, recentDownloadedBytes: 0,
    uploadedCounter: 0, downloadedCounter: GiB, ...patch }; }

// Direct tests isolate arithmetic/boundaries; integration below also covers actual policy/return guards.
test('v22 opt-in changes low-value evidence only and keeps the v21 profile strict for comparison', () => {
    const legacy = render(require('./inventory-old-seed-v21-profile.cjs')).config;
    const cfg = render(profile).config;
    assert.equal(legacy.inventoryRetirement.lowActivity.enabled, false);
    assert.equal(cfg.inventoryRetirement.lowActivity.enabled, true);
    assert.deepEqual(cfg.inventoryRetirement.lowActivity, low);
    assert.equal(low.maxUploadMiBPerDay, 10240); assert.equal(low.maxDownloadMiBPerDay, 160);
    assert.equal(low.maxRecentUploadMiB, 640); assert.equal(low.maxRecentDownloadMiB, 10);
    assert.equal(low.maxUploadKiB, 128); assert.equal(low.maxDownloadKiB, 4);
    assert.equal(cfg.inventoryRetirement.maxCompleted, 300); assert.equal(cfg.inventoryRetirement.resumeCompleted, 280);
    assert.equal(cfg.inventoryRetirement.oldSeedSeconds, 172800); assert.equal(cfg.inventoryRetirement.maxPerDay, 100);
    assert.equal(cfg.inventoryRetirement.intervalSeconds, 300); assert.equal(cfg.inventoryRetirement.sharedOnly, false);
    assert.equal(cfg.recoveryTailReclaim?.enabled ?? false, false); assert.equal(cfg.groupStartAdmission?.enabled ?? false, false);
    cfg.inventoryRetirement.lowActivity = legacy.inventoryRetirement.lowActivity; assert.deepEqual(cfg, legacy);
});

for (const [label, patch, uploaded, downloaded, up, down] of [
    ['small positive counters/rates', {}, 100, GiB + 10, KiB, 8],
    ['exact day upload limit', { uploadedBytes: 10 * GiB }, 0, GiB, 0, 0],
    ['exact day download limit', { downloadedBytes: 160 * MiB }, 0, GiB, 0, 0],
    ['exact recent upload limit', { recentUploadedBytes: 640 * MiB }, 0, GiB, 0, 0],
    ['exact recent download limit', { recentDownloadedBytes: 10 * MiB }, 0, GiB, 0, 0],
    ['exact instantaneous caps', {}, 0, GiB, 128 * KiB, 4 * KiB],
    ['36h scaled long quota', { windowSeconds: 129600, coverageSeconds: 129600, uploadedBytes: 15 * GiB }, 0, GiB, 0, 0]
]) test('v22 inclusive bounded-window arithmetic accepts ' + label, () => {
    assert.equal(activityAllowed(evidence(patch), uploaded, downloaded, up, down, low), true);
});

for (const [label, patch, uploaded, downloaded, up, down] of [
    ['one byte over day upload', { uploadedBytes: 10 * GiB }, 1, GiB, 0, 0],
    ['one byte over day download', { downloadedBytes: 160 * MiB }, 0, GiB + 1, 0, 0],
    ['one byte over recent upload', { recentUploadedBytes: 640 * MiB }, 1, GiB, 0, 0],
    ['one byte over recent download', { recentDownloadedBytes: 10 * MiB }, 0, GiB + 1, 0, 0],
    ['renewed upload rate', {}, 0, GiB, 128 * KiB + 1, 0],
    ['renewed download rate', {}, 0, GiB, 0, 4 * KiB + 1],
    ['insufficient real coverage', { coverageSeconds: 86399 }, 0, GiB, 0, 0],
    ['shortened long window cannot fake recent-hour coverage', { coverageSeconds: 600, windowSeconds: 120 }, 0, GiB, 0, 0],
    ['counter rollback', {}, 0, GiB - 1, 0, 0],
    ['invalid speed', {}, 0, GiB, NaN, 0],
    ['invalid totals', { uploadedBytes: Infinity }, 0, GiB, 0, 0]
]) test('v22 bounded-window arithmetic refuses ' + label, () => {
    assert.equal(activityAllowed(evidence(patch), uploaded, downloaded, up, down, low), false);
});

test('v22 tenfold byte limits admit measured8GiB/day while the former limits reject it', () => {
    const former = { ...low, maxUploadMiBPerDay: 1024, maxDownloadMiBPerDay: 16,
        maxRecentUploadMiB: 64, maxRecentDownloadMiB: 1 };
    const e = evidence({ uploadedBytes: 8 * GiB, downloadedBytes: 100 * MiB,
        recentUploadedBytes: 512 * MiB, recentDownloadedBytes: 8 * MiB });
    assert.equal(activityAllowed(e, 0, GiB, 100 * KiB, 80, low), true);
    assert.equal(activityAllowed(e, 0, GiB, 100 * KiB, 80, former), false);
    for (const key of ['maxUploadMiBPerDay', 'maxDownloadMiBPerDay', 'maxRecentUploadMiB', 'maxRecentDownloadMiB'])
        assert.equal(low[key], former[key] * 10);
    for (const key of ['recentSeconds', 'maxUploadKiB', 'maxDownloadKiB']) assert.equal(low[key], former[key]);
});

test('v22 tenfold threshold reload preserves existing buckets, diagnostics, pending and issued ledger', () => {
    const x = context({ inventoryRetirement: { lowActivity: { maxUploadMiBPerDay: 1024, maxDownloadMiBPerDay: 16,
        maxRecentUploadMiB: 64, maxRecentDownloadMiB: 1 } } });
    x.warm(); const store = x.store, record = store.tasks.get('a'), window = record.activityWindow;
    store.issuedAt.push(x.h.time - 3600); store.pending.set('a', x.h.time); const ledger = [...store.issuedAt];
    x.reload({ inventoryRetirement: { lowActivity: low } }); x.step(0);
    assert.equal(x.store, store); assert.equal(store.tasks.get('a'), record); assert.equal(record.activityWindow, window);
    assert.equal(record.activityEvidence.coverageSeconds, 400); assert.equal(store.diagnostics.globalResetEvents, 0);
    assert.deepEqual([...store.issuedAt], ledger); assert.equal(store.pending.size, 1);
});

test('v22 sparse bucket accounting never undercounts exact endpoint windows across random boundaries', () => {
    const record = { at: 1800000000, quietSeconds: 7200, uploaded: 0, downloaded: GiB };
    const events = []; let at = record.at, up = 0, down = GiB, rng = 12345;
    for (let i = 0; i < 1800; i++) {
        rng = rng * 16807 % 2147483647; at += 1 + rng % 90;
        const du = rng % 10000, dd = rng % 10; up += du; down += dd; events.push([at, du, dd]);
        const e = activityWindow(record, at, up, down, 5400, 7200, 900, true, false);
        for (const [span, prefix] of [[5400, ''], [900, 'recent']]) {
            const exact = events.filter(x => x[0] > at - span).reduce((a, x) => [a[0] + x[1], a[1] + x[2]], [0, 0]);
            assert.ok(e[prefix ? 'recentUploadedBytes' : 'uploadedBytes'] >= exact[0]);
            assert.ok(e[prefix ? 'recentDownloadedBytes' : 'downloadedBytes'] >= exact[1]);
        }
        assert.ok(record.activityWindow.long.length <= 4); assert.ok(record.activityWindow.recent.length <= 14);
        record.at = at; record.uploaded = up; record.downloaded = down; record.quietSeconds = 0;
    }
});

test('v22 an exact bucket boundary is conservative, not free transfer credit', () => {
    const record = { at: 3590, quietSeconds: 86400, uploaded: 0, downloaded: GiB };
    let e = activityWindow(record, 3600, MiB, GiB, 86400, 129600, 3600, true, false);
    assert.equal(e.uploadedBytes, MiB); assert.equal(e.recentUploadedBytes, MiB);
    record.at = 3600; record.uploaded = MiB;
    e = activityWindow(record, 7200, MiB, GiB, 86400, 129600, 3600, true, false);
    assert.equal(e.recentUploadedBytes, MiB, 'retain the boundary bucket conservatively for another5min');
    record.at = 7200;
    e = activityWindow(record, 7500, MiB, GiB, 86400, 129600, 3600, true, false);
    assert.equal(e.recentUploadedBytes, 0); assert.equal(e.uploadedBytes, MiB);
});

test('v22 tiny ongoing upload/download qualify without mislabeling strict quiet or refilling budget', () => {
    const x = context(), r = x.warm(); assert.ok(r.selected);
    assert.equal(r.inventory.evidenceMode, 'bounded-transfer-v1');
    assert.equal(r.inventory.progress.longestQuietSeconds, 0);
    assert.equal(r.inventory.progress.longestLowContributionSeconds, 400);
    assert.equal(r.selected.inventoryRetirement.quietSeconds, 0);
    assert.equal(r.selected.inventoryRetirement.trafficEvidence.uploadedBytes, 400 * KiB);
    assert.equal(r.selected.inventoryRetirement.trafficEvidence.downloadedBytes, 400 * 8);
    assert.equal(r.selected.storage.deleteFilesPlanned, true);
    assert.equal(x.issue(r), true); assert.equal(x.issue(r), true); assert.equal(x.store.issuedAt.length, 1);
});

test('v22 small completed-transfer bursts between zero-speed endpoints no longer reset evidence', () => {
    const x = context(); x.warm(seconds => tasks(0, 0, 0, { uploaded: Math.floor(seconds / 80) * 32768 }));
    const r = x.step(40, seconds => tasks(0, 0, 0, { uploaded: Math.floor(seconds / 80) * 32768 }));
    assert.ok(r.selected); assert.equal(r.selected.inventoryRetirement.lowContributionSeconds, 440);
});

test('v22 full36h production grace accepts ongoing100KiB/s upload and80B/s download, without backfilling coverage', () => {
    const x = context({ inventoryRetirement: { coldSeconds: 86400, ratioBonusSeconds: 14400, maxRatioBonusSeconds: 43200,
        lowActivity: { recentSeconds: 3600 } } });
    const ts = seconds => tasks(seconds, 100 * KiB, 80).map(t => ({ ...t, uploaded: t.uploaded + 7 * GiB }));
    let r = x.step(0, ts);
    for (let at = 40; at <= 129600; at += 40) {
        r = x.step(40, ts); if (at < 129600) assert.equal(r.selected, undefined, 'no fake36h at ' + at);
    }
    assert.equal(r.selected.inventoryRetirement.requiredQuietSeconds, 129600);
    assert.equal(r.selected.inventoryRetirement.lowContributionSeconds, 129600);
    assert.equal(r.selected.inventoryRetirement.trafficEvidence.uploadedBytes, 129600 * 100 * KiB);
    assert.equal(r.inventory.progress.longestQuietSeconds, 0); assert.equal(x.issue(r), true);
    for (const record of x.store.tasks.values()) {
        assert.ok(record.activityWindow.long.length <= 38); assert.ok(record.activityWindow.recent.length <= 14);
    }
});

for (const [label, change] of [
    ['HR token', { category: 'FREE|HR' }], ['numeric HR unmet', { category: 'FREE|200H' }],
    ['manual keep', { category: 'keep' }], ['young actual seed', { originProp: { seeding_time: 172799 } }],
    ['young completion', { completedTime: 1800000000 - 3600 }], ['paused', { state: 'pausedUP' }],
    ['unknown native path', { savePath: undefined }], ['upload recovered', { uploadSpeed: 129 * KiB }],
    ['download recovered', { downloadSpeed: 4 * KiB + 1 }]
]) test('v22 low nonzero traffic never bypasses ' + label, () => {
    const x = context(), r = x.warm(s => tasks(s, KiB, 8, change)); assert.equal(r.selected, undefined);
});

for (const [label, options] of [
    ['stale input', { age: 21 }], ['unhealthy input', { healthy: false }],
    ['space not recovered', { data: { freeSpaceOnDisk: 55 * GiB } }], ['high IO', { data: { queuedIO: 99999 } }]
]) test('v22 low nonzero traffic still respects ' + label, () => {
    const x = context(), r = x.warm(undefined, options); assert.equal(r.selected, undefined);
});

for (const [label, mutate] of [
    ['small uploaded counter change', (r, t) => { t.uploaded += 100; }],
    ['small downloaded counter change', (r, t) => { t.downloaded += 10; }],
    ['current low nonzero rate', (r, t) => { t.uploadSpeed = 5 * KiB; t.downloadSpeed = 16; }]
]) test('v22 cached return accepts ' + label + ' within frozen evidence budgets', () => {
    const x = context(), r = x.warm(), t = r.md.torrents.find(t => t.hash === r.selected.hash);
    mutate(r, t); assert.equal(x.issue(r), true); assert.equal(x.store.issuedAt.length, 1);
});

for (const [label, mutate] of [
    ['upload rate recovered', (r, t) => { t.uploadSpeed = 129 * KiB; }],
    ['download rate recovered', (r, t) => { t.downloadSpeed = 5 * KiB; }],
    ['large cached counter delta', (r, t) => { t.uploaded += (low.maxRecentUploadMiB + 1) * MiB; }],
    ['counter rollback', (r, t) => { t.uploaded = 0; }],
    ['new sharing peer', (r, t) => { r.md.torrents.push({ ...t, hash: 'new-peer' }); }],
    ['seed proof rollback', (r, t) => { t.originProp.seeding_time = 172799; }],
    ['IO recovered pressure', r => { r.md.queuedIO = 99999; }],
    ['count recovers', r => { r.md.torrents.splice(2); }]
]) test('v22 cached return refuses ' + label, () => {
    const x = context(), r = x.warm(), t = r.md.torrents.find(t => t.hash === r.selected.hash);
    mutate(r, t); assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
});

test('v22 repeated small cached changes cannot each reuse a fresh transfer allowance', () => {
    const x = context(), r = x.warm(), t = r.md.torrents.find(t => t.hash === r.selected.hash);
    const guard = r.selected.inventoryGuard;
    const limit = x.cfg.inventoryRetirement.lowActivity.maxUploadMiBPerDay * MiB * 120 / 86400;
    const left = limit - guard.activityEvidence.uploadedBytes;
    t.uploaded += left - 1; assert.equal(x.issue(r), true);
    t.uploaded += 2; assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 1);
});

test('v22 higher contribution between zero-speed samples is protected by actual deltas, not rates', () => {
    const x = context(); x.warm();
    const r = x.step(40, s => tasks(s, 0, 0, { uploaded: 2 * GiB, downloaded: GiB + s * 8 }));
    assert.equal(r.selected, undefined); assert.equal(r.inventory.progress.blocked.transferBudgetOrRate, 4);
    assert.ok(r.inventory.progress.longestLowContributionSeconds > 0, 'do not disguise a budget failure as missing coverage');
});

test('v22 ranking retires the lowest recent upload contribution, even if another candidate is shared', () => {
    const ts = s => [seed('unique-zero'), seed('shared-a', { name: 'shared', uploaded: s * KiB, uploadSpeed: KiB }),
        seed('shared-b', { name: 'shared', uploaded: s * 2 * KiB, uploadSpeed: 2 * KiB }), seed('other', { uploaded: s * KiB, uploadSpeed: KiB })];
    const r = context().warm(ts); assert.equal(r.selected.hash, 'unique-zero');
});

test('v22 shared keeper favors higher actual contribution; a safe companion still remains', () => {
    const ts = s => tasks(s, KiB, 0).map(t => ({ ...t, name: 'shared', uploaded: s * KiB * (t.hash.charCodeAt(0) - 96) }));
    const x = context(), r = x.warm(ts); assert.equal(r.selected.hash, 'a');
    assert.equal(r.selected.inventoryRetirement.companionHash, 'd'); assert.equal(r.selected.storage.deleteFilesPlanned, false);
    assert.equal(x.issue(r), true);
});

test('v22 strict zero prefix migrates to bounded evidence but unknown prehistory does not', () => {
    for (const zero of [true, false]) {
        const x = context({ inventoryRetirement: { lowActivity: { enabled: false } } });
        x.warm(zero ? () => tasks(0, 0, 0) : undefined);
        const store = x.store, record = store.tasks.get('a'), diag = store.diagnostics;
        store.issuedAt.push(x.h.time - 3600); store.pending.set('a', x.h.time);
        x.reload({ inventoryRetirement: { lowActivity: { enabled: true } } });
        const r = x.step(40); assert.equal(x.store, store); assert.equal(store.tasks.get('a'), record);
        assert.equal(store.diagnostics, diag); assert.equal(diag.globalResetEvents, 0); assert.equal(store.issuedAt.length, 1);
        assert.equal(record.activityEvidence.coverageSeconds, zero ? 440 : 40);
        assert.equal(activityAllowed(record.activityEvidence, record.uploaded, record.downloaded, KiB, 8, low), zero);
        assert.equal(r.inventory.qualified, 0, 'ordinary-history warmup is still required after a build change');
        if (zero) { x.step(40); assert.equal(x.step(40).inventory.qualified, 4); }
    }
});

test('v22 threshold tightening/reopening reuses measured buckets but never forgives attempts or pending', () => {
    const x = context(); x.warm(); const store = x.store, record = store.tasks.get('a'), window = record.activityWindow;
    store.issuedAt.push(x.h.time - 3600); store.pending.set('a', x.h.time);
    x.reload({ inventoryRetirement: { lowActivity: { maxUploadMiBPerDay: 1 } } }); let r = x.step(0);
    assert.equal(store.tasks.get('a'), record); assert.equal(record.activityWindow, window);
    assert.equal(r.inventory.qualified, 0); assert.equal(store.diagnostics.globalResetEvents, 0);
    assert.equal(store.issuedAt.length, 1); assert.equal(store.pending.size, 1);
    x.reload({ inventoryRetirement: { lowActivity: { maxUploadMiBPerDay: low.maxUploadMiBPerDay } } }); r = x.step(0);
    assert.equal(activityAllowed(record.activityEvidence, record.uploaded, record.downloaded, KiB, 8, low), true);
    assert.equal(x.issue(r), false); assert.equal(store.issuedAt.length, 1);
    x.step(40); assert.equal(x.step(40).inventory.qualified, 4);
});

test('v22 same-timestamp off/on reload cannot reuse a window that missed counter changes while disabled', () => {
    const x = context(); x.warm(); const record = x.store.tasks.get('a'), stamp = record.at;
    const burst = s => tasks(s).map(t => ({ ...t, uploaded: t.uploaded + 65 * MiB }));
    x.reload({ inventoryRetirement: { lowActivity: { enabled: false } } }); x.step(0, burst);
    assert.equal(record.at, stamp); assert.notEqual(record.activityWindow.uploadedCounter, record.uploaded);
    x.reload({ inventoryRetirement: { lowActivity: { enabled: true } } }); const r = x.step(0, burst);
    assert.equal(record.activityEvidence.coverageSeconds, 0, 'restart from known current evidence, never credit stale coverage');
    assert.equal(r.inventory.qualified, 0); assert.equal(r.selected, undefined);
});

test('v22 bounded-to-strict rollback uses independently maintained zero evidence, not low-traffic coverage', () => {
    const x = context(); x.warm(); const store = x.store, record = store.tasks.get('a');
    store.issuedAt.push(x.h.time - 3600);
    x.reload({ inventoryRetirement: { lowActivity: { enabled: false } } });
    const r = x.step(0); assert.equal(store.tasks.get('a'), record); assert.equal(record.quietSeconds, 0);
    assert.equal(r.inventory.qualified, 0); assert.equal(r.selected, undefined); assert.equal(store.issuedAt.length, 1);
    assert.equal(store.diagnostics.globalResetEvents, 0);
});

for (const [label, change, advance] of [
    ['counter rollback', { downloaded: 0 }, 40], ['identity change', { savePath: '/changed' }, 40],
    ['true observation gap', {}, 91]
]) test('v22 still resets evidence for ' + label, () => {
    const x = context(); x.warm(); const r = x.step(advance, s => tasks(s, KiB, 8, change));
    assert.equal(r.selected, undefined); assert.equal(x.store.tasks.get('a').activityEvidence.coverageSeconds, 0);
});

test('v22 unrecognized previous activity schema/evidence keys reset rather than fabricating history', () => {
    for (const badSchema of [true, false]) {
        const x = context(); x.warm(); x.store.issuedAt.push(x.h.time - 1000);
        if (badSchema) x.store.activitySchema = 'unknown';
        else { const sig = JSON.parse(x.store.signature); sig[1].lowActivity.unknownField = 1; x.store.signature = JSON.stringify(sig); }
        x.reload({ inventoryRetirement: { lowActivity: { maxUploadMiBPerDay: 512 } } });
        const r = x.step(0); assert.equal(r.inventory.qualified, 0);
        assert.equal(x.store.diagnostics.globalResetReasons['configuration-changed'], 1); assert.equal(x.store.issuedAt.length, 1);
    }
});

for (const patch of [{ lowActivity: { enabled: 'true' } }, { oldSeedMode: false },
    { lowActivity: { maxUploadMiBPerDay: -1 } }, { lowActivity: { maxDownloadMiBPerDay: Infinity } },
    { lowActivity: { recentSeconds: 299 } }, { lowActivity: { recentSeconds: 3601 } },
    { lowActivity: { maxUploadKiB: 1025 } }, { lowActivity: { unknownField: 1 } }])
    test('v22 invalid policy fails closed ' + JSON.stringify(patch), () => {
        const r = context({ inventoryRetirement: patch }).step(0);
        assert.equal(r.state.latest.reason, 'error'); assert.equal(r.selected, undefined);
    });

test('v22 parent inventory kill switch stays valid without separately disabling its low-activity option', () => {
    const r = context({ inventoryRetirement: { enabled: false } }).warm();
    assert.notEqual(r.state.latest.reason, 'error'); assert.equal(r.inventory, undefined); assert.equal(r.selected, undefined);
});

test('v22 observe-only low-positive unique hints never become true attempts', () => {
    const x = context({}, 'observe'); const r = x.warm(s => tasks(s).map(t => ({ ...t, savePath: undefined,
        originProp: { ...t.originProp, bufferStorage: { known: true, sharedPeers: 0 } } })));
    assert.ok(r.selected); assert.equal(x.issue(r), false); assert.equal(x.store.issuedAt.length, 0);
});

test('v22 five-minute spacing/pending/rolling100 budget remain independent of small transfer allowances', () => {
    const x = context(); let r = x.warm(); assert.equal(x.issue(r), true);
    r = x.step(40); assert.equal(r.selected, undefined);
    x.store.pending.clear(); r = x.step(40); assert.equal(r.selected, undefined);
    x.store.issuedAt = Array.from({ length: 100 }, (_, i) => x.h.time - 4000 - i); x.store.lastIssuedAt = x.h.time - 4000;
    r = x.step(40); assert.equal(r.selected, undefined); assert.equal(r.inventory.budgetReady, false);
});
