const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge, render } = require('./policy-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = { maxDelete: 1, executionGuard: { enabled: true },
    criticalDownloadedReclaim: { enabled: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { intervalSeconds: 0 } };
const seed = (hash, gib, extra = {}) => fixture(hash, { name: hash, category: 'FREE',
    state: 'stalledUP', size: gib * GiB, completed: gib * GiB, downloaded: gib * GiB,
    uploaded: 0, savePath: '/private/v17', ...extra });
const partial = (hash = 'partial', gib = 40, extra = {}) => seed(hash, gib, {
    size: 200 * GiB, progress: gib / 200, state: 'stalledDL', completedTime: 0, ...extra });
const tiny = () => seed('tiny', .2);
const pick = r => r.state.decision[0];
function context(patch = {}, mode = 'delete') {
    const h = harness(merge(base, patch), mode); let batch = 0;
    function step(tasks, free = 34, seconds = 20, age = 0, data = {}) {
        h.step([], { advance: seconds });
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [seed('sentinel', 1, { category: 'keep' }), ...tasks.map(t => ({ ...t }))],
            freeSpaceOnDisk: free * GiB, uploadSpeed: 100 * MiB, downloadSpeed: 0,
            queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0, ...data };
        h.context.global.runningClient = { 'test-client': { maindata: md,
            lastMaindataSuccessTime: h.time - age, status: true } };
        assert.equal(h.policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { state, latest: state.latest, maindata: md };
    }
    function issue(r) {
        const t = r.maindata.torrents.find(t => t.hash === pick(r)?.hash);
        return t ? h.policy(r.maindata, t) : false;
    }
    function warm(tasks, n = 5) { let r; for (let i = 0; i < n; i++) r = step(tasks, 100); return r; }
    return { h, step, issue, warm };
}

test('v17 is default-off, explicit opt-in and does not replace the live profile', () => {
    assert.equal(render().config.criticalDownloadedReclaim.enabled, false);
    const p = require('./v17-profile.cjs');
    assert.equal(p.criticalDownloadedReclaim.enabled, true);
    assert.equal(p.criticalCapacityReclaim.enabled, false);
    assert.equal(p.groupPhaseGuard.enabled, false);
});

test('v17 immediately compares completed and downloading bytes without 60/120s or floor forecast gates', () => {
    const x = context(), r = x.step([tiny(), partial()]);
    assert.equal(pick(r).hash, 'partial');
    assert.equal(r.latest.criticalDownloadedReclaim.active, true);
    assert.equal(pick(r).criticalDownloadedReclaim.downloadedBytes, 40 * GiB);
    assert.equal(x.issue(r), true);
});

test('v17 merges low recent upload, not complete/incomplete or historical EMA safety tiers', () => {
    const tasks = [tiny(), seed('quiet', 20, { uploadSpeed: .5 * MiB }), partial()];
    const x = context(); x.warm(tasks);
    const r = x.step(tasks); assert.equal(pick(r).hash, 'partial');
    assert.equal(pick(r).emergency.rank, 2);
});

test('v17 ranks actual completed bytes, never full size, total downloaded traffic or progress rounding', () => {
    const r = context().step([partial('huge-package', 1, { size: 10000 * GiB, downloaded: 8000 * GiB }), partial()]);
    assert.equal(pick(r).hash, 'partial');
});

test('v17 raw direct downloaded size remains primary even above the current recovery deficit', () => {
    const r = context().step([seed('enough', 30), seed('larger', 100)]);
    assert.equal(pick(r).hash, 'larger');
});

test('v17 significant current upload is a fallback, not an absolute hard exemption', () => {
    const busy = partial('busy', 150, { uploadSpeed: 20 * MiB });
    const x = context(), r = x.step([tiny(), busy]);
    assert.equal(pick(r).hash, 'tiny'); assert.equal(r.latest.eligible, 2);
    const y = context(), only = y.step([busy]);
    assert.equal(pick(only).hash, 'busy'); assert.equal(y.issue(only), true);
});

test('v17 uses fresh interval upload as well as current speed', () => {
    const x = context(), tasks = [tiny(), partial()]; x.warm(tasks);
    const r = x.step([tiny(), partial('partial', 40, { uploaded: 200 * MiB })]);
    assert.equal(pick(r).hash, 'tiny');
});

test('v17 old upload EMA does not hide a currently quiet large target', () => {
    const x = context(), busy = partial('partial', 40, { uploadSpeed: 30 * MiB });
    x.warm([tiny(), busy], 20);
    const r = x.step([tiny(), partial()]);
    assert.equal(pick(r).hash, 'partial'); assert.ok(pick(r).longUploadBps > MiB);
    assert.equal(pick(r).criticalDownloadedReclaim.uploadEvidence, 'fresh-counter-and-speed');
});

test('v17 young, low-history and near-finish soft ranks no longer starve large low-upload targets', () => {
    for (const patch of [{ addedTime: 1800000000 },
        { size: 40.5 * GiB, progress: .99, downloadSpeed: 100 * MiB }]) {
        const x = context(), r = x.step([tiny(), partial('partial', 40, patch)]);
        assert.equal(pick(r).hash, 'partial'); assert.equal(x.issue(r), true);
    }
});

for (const [label, patch] of Object.entries({ up: { category: 'FREE|up' }, keep: { category: 'keep' },
    hrLabel: { category: 'FREE|HR' }, hrDownload: { category: 'FREE|72H|R1' },
    tracker: { tracker: 'none.exists' }, skipCar: { tracker: 'on.springsunday.net' },
    missingTracker: { tracker: '' }, checking: { state: 'checkingDL' }, error: { state: 'error' },
    missingFiles: { state: 'missingFiles' }, allocating: { state: 'allocating' } })) {
    test('v17 hard protection cannot be outranked by downloaded size: ' + label, () => {
        const r = context().step([tiny(), partial('protected', 150, patch)]);
        assert.equal(pick(r).hash, 'tiny');
    });
}

test('v17 preserves completed HR time-or-ratio rules and never borrows partial download age for seeding HR', () => {
    const protectedSeed = seed('hr', 100, { category: 'FREE|72H|R1', completedTime: 1800000000 - 1000 });
    assert.equal(pick(context().step([tiny(), protectedSeed])).hash, 'tiny');
    assert.equal(pick(context().step([tiny(), { ...protectedSeed, uploaded: 100 * GiB }])).hash, 'hr');
    assert.equal(pick(context().step([tiny(), { ...protectedSeed, completedTime: 1800000000 - 73 * 3600 }])).hash, 'hr');
});

for (const [label, patch] of Object.entries({ missing: { completed: undefined }, negative: { completed: -1 },
    nan: { completed: NaN }, oversize: { completed: 201 * GiB }, uploadUnknown: { uploadSpeed: undefined },
    downloadUnknown: { downloadSpeed: NaN }, uploadNegative: { uploadSpeed: -1 }, pathUnknown: { savePath: undefined } })) {
    test('v17 unknown or invalid release/rate/storage data fails closed: ' + label, () => {
        const r = context().step([tiny(), partial('invalid', 150, patch)]);
        assert.equal(pick(r).hash, 'tiny');
    });
}

test('v17 shared logical bytes cannot beat a smaller immediate physical-release estimate', () => {
    const shared = [seed('a', 150, { name: 'shared' }), seed('b', 150, { name: 'shared' })];
    const r = context().step([...shared, partial('direct', 8)]);
    assert.equal(pick(r).hash, 'direct');
    assert.equal(pick(context().step(shared)).storage.directReclaimBytes, 0);
});

test('v17 equal bytes use recent upload then deterministic identity, not input order', () => {
    const tasks = [partial('b', 40), partial('a', 40, { uploadSpeed: 1024 })];
    assert.equal(pick(context().step(tasks)).hash, 'b');
    assert.equal(pick(context().step(tasks.slice().reverse())).hash, 'b');
    assert.equal(pick(context().step([partial('b'), partial('a')])).hash, 'a');
});

test('v17 exits exactly at critical and does not leak permission into ordinary/precritical/recovery', () => {
    const tasks = [tiny(), partial()]; const x = context(); x.warm(tasks);
    const old = context({ criticalDownloadedReclaim: { enabled: false } }); old.warm(tasks);
    const boundary = x.step(tasks, 35);
    assert.equal(boundary.latest.criticalDownloadedReclaim.active, false);
    assert.equal(pick(boundary).hash, pick(old.step(tasks, 35)).hash);
    assert.equal(pick(x.step(tasks, 34.999)).hash, 'partial');
    const recovered = x.step(tasks, 36);
    assert.equal(recovered.latest.criticalDownloadedReclaim.active, false);
    assert.equal(pick(recovered).hash, 'tiny');
});

for (const mutation of ['age', 'runtime', 'snapshot', 'critical-exit', 'free-unknown', 'upload', 'counters',
    'downloaded', 'completed', 'completion-time', 'hr-category', 'state', 'new-peer', 'global-upload', 'global-download']) {
    test('v17 cached true rejects changed safety/evidence: ' + mutation, () => {
        const x = context(), r = x.step([tiny(), partial()]);
        const t = r.maindata.torrents.find(t => t.hash === 'partial');
        const live = x.h.context.global.runningClient['test-client'];
        if (mutation === 'age') live.lastMaindataSuccessTime -= 21;
        if (mutation === 'runtime') live.status = false;
        if (mutation === 'snapshot') live.maindata = { torrents: [] };
        if (mutation === 'critical-exit') r.maindata.freeSpaceOnDisk = 35 * GiB;
        if (mutation === 'free-unknown') r.maindata.freeSpaceOnDisk = NaN;
        if (mutation === 'upload') t.uploadSpeed = 20 * MiB;
        if (mutation === 'counters') t.uploaded++;
        if (mutation === 'downloaded') t.downloaded++;
        if (mutation === 'completed') t.completed++;
        if (mutation === 'completion-time') t.completedTime++;
        if (mutation === 'hr-category') t.category = 'FREE|HR';
        if (mutation === 'state') t.state = 'checkingDL';
        if (mutation === 'new-peer') r.maindata.torrents.push({ ...t, hash: 'peer' });
        if (mutation === 'global-upload') r.maindata.uploadSpeed = NaN;
        if (mutation === 'global-download') r.maindata.downloadSpeed = NaN;
        assert.equal(x.issue(r), false);
    });
}

test('v17 never uses stale-critical grace even for an ordinary-eligible completed target', () => {
    const x = context(); x.warm([tiny()]);
    assert.equal(x.issue(x.step([tiny()], 34, 20, 21)), false);
});

test('v17 preserves cooldown, unique attempt count and pending same-target guard with logging disabled', () => {
    const x = context({ logging: { enabled: false } }), tasks = [tiny(), partial()];
    const r = x.step(tasks); assert.equal(x.issue(r), true); assert.equal(x.issue(r), true);
    assert.equal(r.state.window.criticalDownloadedReturns, 1);
    assert.equal(x.issue(x.step(tasks, 33)), false);
    assert.equal(x.issue(x.step(tasks, 32, 20)), false);
    assert.equal(x.issue(x.step(tasks, 31, 21)), true);
});

test('v17 observe never returns true, issues pending or exposes private guard identity', () => {
    const x = context({}, 'observe'), r = x.step([tiny(), partial()]);
    assert.equal(pick(r).hash, 'partial'); assert.equal(x.issue(r), false);
    assert.equal(r.state.pendingSpace.size, 0);
    assert.ok(!JSON.stringify(r.latest).includes('/private/'));
    const y = context(), real = y.step([partial()]); y.issue(real);
    assert.ok(!y.h.logs.join('').includes('/private/'));
    const event = y.h.logs.find(s => s.startsWith('BUFFER_POLICY_EVENT '));
    assert.equal(JSON.parse(event.slice(20)).criticalDownloadedReclaim.active, true);
});

test('v17 critical space priority does not inherit black-car rate/confirmation return guards', () => {
    const x = context({ lowReturnEvidence: { enabled: true } }); let r;
    for (let i = 0; i < 12; i++) r = x.step([tiny(), partial('partial', 40, {
        state: 'downloading', downloadSpeed: 100 * MiB, seeder: 8,
        downloaded: 40 * GiB + i * 2000 * MiB })], 34, 20, 0, { downloadSpeed: 100 * MiB });
    assert.equal(pick(r).hash, 'partial'); assert.equal(pick(r).reason, 'space-critical');
    assert.equal(pick(r).lowReturnGuard, undefined); assert.equal(x.issue(r), true);
});

test('v17 ordering supersedes delayed P0 even if both flags are set', () => {
    const x = context(merge(require('./v12-profile.cjs'), {
        criticalCapacityReclaim: { enabled: true, safetyFloorGiB: 5 },
        precriticalReclaim: { enabled: true }, criticalLargeReclaim: { enabled: true } }));
    x.warm([tiny(), partial()]); let r;
    for (let i = 0; i < 23; i++) r = x.step([tiny(), partial()], 34 - i);
    assert.equal(pick(r).hash, 'partial'); assert.equal(r.latest.criticalCapacityReclaim.active, false);
    assert.equal(r.latest.criticalDownloadedReclaim.active, true);
});

test('v17 missing global rates cannot manufacture a low-upload candidate', () => {
    for (const data of [{ uploadSpeed: NaN }, { downloadSpeed: undefined }])
        assert.equal(pick(context().step([partial()], 34, 20, 0, data)), undefined);
});

test('v17 invalid flags or missing prerequisites fail closed', () => {
    for (const patch of [{ criticalDownloadedReclaim: null }, { criticalDownloadedReclaim: { enabled: 1 } },
        { executionGuard: { enabled: false } }, { emergencyReclaim: { enabled: false } },
        { sharedDataReclaim: { enabled: false } }, { maxDelete: 2 }]) {
        const r = context(patch).step([partial()]);
        assert.equal(r.latest.reason, 'error'); assert.equal(pick(r), undefined);
    }
});
