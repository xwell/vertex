const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge, render } = require('./policy-tools.cjs');
const v12 = require('./v12-profile.cjs');
const optIn = require('./critical-capacity-v16-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = merge(merge({ maxDelete: 1, executionGuard: { enabled: true },
    precriticalReclaim: { enabled: true }, criticalLargeReclaim: { enabled: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { intervalSeconds: 0 } }, v12), optIn);
const seed = (hash, gib, extra = {}) => fixture(hash, { name: hash, category: 'FREE',
    state: 'stalledUP', size: gib * GiB, completed: gib * GiB, uploaded: 0,
    downloaded: gib * GiB, savePath: '/private/capacity', ...extra });
const tiny = () => seed('tiny', .2);
const idle = () => seed('idle', 40, { size: 80 * GiB, progress: .5,
    completedTime: 0, state: 'stalledDL' });
const sentinel = seed('sentinel', 1, { category: 'keep' });
const pick = r => r.state.decision[0];
function context(tasks = [tiny(), idle()], patch = {}, mode = 'delete') {
    const h = harness(merge(base, patch), mode); let batch = 0;
    function step(current = tasks, free = 100, seconds = 20, age = 0, healthy = true, data = {}) {
        h.step([], { advance: seconds });
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [sentinel, ...current.map(t => ({ ...t }))], freeSpaceOnDisk: free * GiB,
            uploadSpeed: 100 * MiB, downloadSpeed: 0, queuedIO: 0,
            readCacheOverload: 0, writeCacheOverload: 0, ...data };
        h.context.global.runningClient = { 'test-client': { maindata: md, lastMaindataSuccessTime: h.time - age, status: healthy } };
        assert.equal(h.policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { state, latest: state.latest, maindata: md };
    }
    function warm(current = tasks, n = 10) { let r; for (let i = 0; i < n; i++) r = step(current); return r; }
    function danger(current = tasks, n = 23, from = 34, decline = 1) {
        let r; for (let i = 0; i < n; i++) r = step(current, from - i * decline); return r;
    }
    function issue(r) { const t = r.maindata.torrents.find(t => t.hash === pick(r)?.hash); return t ? h.policy(r.maindata, t) : false; }
    warm(); return { h, step, warm, danger, issue };
}

test('v16 is a separate default-off critical-only option with bounded production durations', () => {
    assert.equal(render().config.criticalCapacityReclaim.enabled, false);
    assert.equal(render().config.criticalCapacityReclaim.lowUploadSeconds, 120);
    const x = context(undefined, { criticalCapacityReclaim: { enabled: false } });
    assert.equal(pick(x.danger()).hash, 'tiny');
});

test('v16 insufficient small safe releases can upgrade an already-eligible known idle direct target', () => {
    const x = context(), r = x.danger();
    assert.equal(r.latest.criticalCapacityReclaim.selected, true);
    assert.equal(pick(r).hash, 'idle'); assert.equal(pick(r).emergency.rank, 2);
    assert.equal(pick(r).reason, 'space-critical'); assert.equal(pick(r).storage.directReclaimBytes, 40 * GiB);
    assert.equal(r.latest.criticalCapacityReclaim.maxSafeCompletedDirectEstimateGiB, .2);
    assert.ok(Math.abs(r.latest.criticalCapacityReclaim.consumptionPerSlotGiB - 2) < 1e-6);
    assert.equal(x.issue(r), true);
    const events = x.h.logs.filter(s => s.startsWith('BUFFER_POLICY_EVENT ')).map(s => JSON.parse(s.slice(20)));
    assert.equal(events.length, 1); assert.equal(events[0].criticalCapacityReclaim.selected, true);
    assert.equal(events[0].candidate.criticalCapacityReclaim.originalRiskRank, 2);
    assert.ok(!JSON.stringify(events).includes('/private/'));
});

test('v16 does not upgrade until verified physical trend, low upload and critical duration are ready', () => {
    const x = context(), r = x.danger(undefined, 2, 8);
    assert.equal(r.latest.criticalCapacityReclaim.selected, false);
    assert.equal(pick(r).hash, 'tiny');
    const y = context(); let last;
    for (let i = 0; i < 8; i++) last = y.step(undefined, 6);
    assert.equal(last.latest.criticalCapacityReclaim.selected, false);
});

test('v16 ordinary and precritical pressure never borrow new critical risk permissions', () => {
    const x = context(); let r;
    for (let i = 0; i < 23; i++) r = x.step(undefined, 49 - i * .5);
    assert.equal(r.latest.critical, false); assert.equal(r.latest.criticalCapacityReclaim.selected, false);
    assert.notEqual(pick(r)?.hash, 'idle');
});

test('v16 ample time above the safety floor retains safe small-target ordering', () => {
    const r = context().danger(undefined, 10, 34, .1);
    assert.equal(r.latest.criticalCapacityReclaim.selected, false);
    assert.equal(pick(r).hash, 'tiny');
});

test('v16 a sufficient safe completed target prevents escalation', () => {
    const r = context([tiny(), idle(), seed('safe', 5)]).danger();
    assert.equal(r.latest.criticalCapacityReclaim.selected, false);
    assert.equal(pick(r).hash, 'safe');
});

test('v16 at least a doubled cadence demand and a material improvement are required', () => {
    const small = idle(); small.size = GiB; small.completed = .5 * GiB; small.downloaded = .5 * GiB;
    const r = context([tiny(), small]).danger();
    assert.equal(r.latest.criticalCapacityReclaim.selected, false); assert.equal(pick(r).hash, 'tiny');
});

test('v16 no suitable alternate preserves the old safety ordering and reports the shortage', () => {
    const r = context([tiny()]).danger();
    assert.equal(r.latest.criticalCapacityReclaim.active, true);
    assert.equal(r.latest.criticalCapacityReclaim.qualified, 0);
    assert.equal(pick(r).hash, 'tiny');
});

for (const [label, patch] of Object.entries({ hardCategory: { category: 'FREE|keep' },
    hardTracker: { tracker: 'none.exists' }, unsafe: { state: 'error' }, young: { addedTime: 1800000600 },
    nearFinish: { size: 40.5 * GiB, progress: .99, downloadSpeed: 100 * MiB },
    currentUpload: { uploadSpeed: MiB }, missingSpeed: { uploadSpeed: undefined },
    missingCompleted: { completed: undefined }, negativeCompleted: { completed: -1 }, nanCompleted: { completed: NaN },
    unknownStorage: { savePath: undefined }, shared: { name: 'tiny' } })) {
    test('v16 higher-risk target protection: ' + label, () => {
        const big = { ...idle(), ...patch };
        const current = label === 'shared' ? [tiny(), { ...big, size: .2 * GiB, completed: .1 * GiB, progress: .5 }] : [tiny(), big];
        const r = context(current).danger();
        assert.equal(r.latest.criticalCapacityReclaim.selected, false);
        assert.notEqual(pick(r)?.criticalCapacityReclaim?.selected, true);
    });
}

test('v16 a recently quiet completed target can be considered without globally discarding its long EMA', () => {
    const big = seed('past-uploader', 40, { uploadSpeed: 30 * MiB });
    const x = context([tiny(), big]); x.warm([tiny(), big], 20);
    const quiet = { ...big, uploadSpeed: 0 };
    const r = x.danger([tiny(), quiet]);
    assert.equal(pick(r).hash, 'past-uploader');
    assert.ok(pick(r).longUploadBps > MiB);
    assert.deepEqual([...pick(r).emergency.softReasons], ['active-upload']);
    assert.equal(x.issue(r), true);
});

test('v16 recent upload, rollback and identity changes reset the new low-upload confirmation', () => {
    for (const patch of [{ uploaded: 100 * MiB }, { name: 'changed' }, { tracker: 'changed.invalid' },
        { category: 'FREE|other' }, { savePath: '/changed' }, { downloaded: 0 }]) {
        const x = context(); x.danger();
        const r = x.step([tiny(), { ...idle(), ...patch }], 11);
        assert.equal(r.latest.criticalCapacityReclaim.selected, false, JSON.stringify(patch));
    }
});

for (const [label, args] of Object.entries({ gap: [undefined, 10, 100], stale: [undefined, 10, 20, 21],
    unhealthy: [undefined, 10, 20, 0, false], unknownSpace: [undefined, 10, 20, 0, true, { freeSpaceOnDisk: NaN }],
    rising: [undefined, 20] })) {
    test('v16 invalid consumption evidence: ' + label, () => {
        const x = context(); x.danger(); const r = x.step(...args);
        assert.equal(r.latest.criticalCapacityReclaim.selected, false);
    });
}

test('v16 pending direct release blocks a new upgrade but is not credited as actual free space', () => {
    const x = context(), r = x.danger(); x.issue(r);
    const next = x.step(undefined, 11);
    assert.equal(next.latest.criticalCapacityReclaim.pending, true);
    assert.equal(next.latest.criticalCapacityReclaim.selected, false);
    assert.equal(next.latest.freeGiB, 11);
});

for (const mutation of ['stale', 'unhealthy', 'recovered', 'upload', 'global-upload', 'global-download', 'counters', 'completed', 'completion-time', 'sharing', 'state', 'pending']) {
    test('v16 return-time mutation blocks the planned upgrade: ' + mutation, () => {
        const x = context(), r = x.danger(), t = r.maindata.torrents.find(t => t.hash === 'idle');
        const live = x.h.context.global.runningClient['test-client'];
        if (mutation === 'stale') live.lastMaindataSuccessTime -= 21;
        if (mutation === 'unhealthy') live.status = false;
        if (mutation === 'recovered') r.maindata.freeSpaceOnDisk = 40 * GiB;
        if (mutation === 'upload') t.uploadSpeed = MiB;
        if (mutation === 'global-upload') r.maindata.uploadSpeed = NaN;
        if (mutation === 'global-download') r.maindata.downloadSpeed = NaN;
        if (mutation === 'counters') t.uploaded++;
        if (mutation === 'completed') t.completed++;
        if (mutation === 'completion-time') t.completedTime++;
        if (mutation === 'sharing') r.maindata.torrents.push({ ...t, hash: 'new-peer' });
        if (mutation === 'state') t.state = 'error';
        if (mutation === 'pending') r.state.pendingSpace.set('tiny', { at: x.h.time, batch: -1 });
        assert.equal(x.issue(r), false);
    });
}

test('v16 repeated true has a single unique upgrade count even when logging is disabled', () => {
    const x = context(undefined, { logging: { enabled: false } }), r = x.danger();
    assert.equal(x.issue(r), true); assert.equal(x.issue(r), true);
    assert.equal(r.state.window.criticalCapacityReturns, 1);
});

test('v16 observe has candidates but never true/pending and input order does not change the choice', () => {
    const tasks = [tiny(), idle()];
    const x = context(tasks, {}, 'observe'), r = x.danger();
    assert.equal(pick(r).hash, 'idle'); assert.equal(x.issue(r), false); assert.equal(r.state.pendingSpace.size, 0);
    assert.equal(pick(context(tasks.slice().reverse()).danger()).hash, pick(r).hash);
});

test('v16 an insufficient lower-risk alternate cannot hide a sufficiently effective quiet historical-uploader target', () => {
    const big = seed('past-uploader', 40, { uploadSpeed: 30 * MiB });
    const small = { ...idle(), size: GiB, completed: .5 * GiB, downloaded: .5 * GiB };
    const x = context([tiny(), small, big]); x.warm([tiny(), small, big], 20);
    const r = x.danger([tiny(), small, { ...big, uploadSpeed: 0 }]);
    assert.equal(pick(r).hash, 'past-uploader'); assert.equal(x.issue(r), true);
});

test('v16 a target that becomes close to completion before cached return is protected', () => {
    const big = { ...idle(), size: 41 * GiB }, x = context([tiny(), big]), r = x.danger();
    assert.equal(pick(r).hash, 'idle');
    r.maindata.torrents.find(t => t.hash === 'idle').downloadSpeed = 100 * MiB;
    assert.equal(x.issue(r), false);
});

test('v16 malformed settings and missing prerequisites fail closed', () => {
    for (const patch of [{ executionGuard: { enabled: false } }, { lowReturnEvidence: { enabled: false } },
        { precriticalReclaim: { enabled: false } }, { criticalLargeReclaim: { enabled: false } },
        { sharedDataReclaim: { enabled: false } }, { maxDelete: 2 },
        { criticalCapacityReclaim: null }, { criticalCapacityReclaim: { minCriticalSeconds: 0 } },
        { criticalCapacityReclaim: { minImprovementFactor: 1 } },
        { criticalCapacityReclaim: { safetyFloorGiB: 35 } },
        { criticalCapacityReclaim: { lowUploadSeconds: 119 } },
        { criticalCapacityReclaim: { maxRecentUploadKiB: 129 } }]) {
        const r = context(undefined, patch).danger();
        assert.equal(r.latest.reason, 'error', JSON.stringify(patch)); assert.equal(pick(r), undefined);
    }
});
