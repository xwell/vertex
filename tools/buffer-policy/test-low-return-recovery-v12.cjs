const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge, render } = require('./policy-tools.cjs');
const patch = require('./v12-profile.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = merge({ maxDelete: 1, executionGuard: { enabled: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { intervalSeconds: 0 },
    criticalLargeReclaim: { enabled: true }, reclaimPlanning: { enabled: true },
    smallDeficitPlanning: { enabled: true }, sharedGroupReclaim: { enabled: true },
    precriticalReclaim: { enabled: true } }, patch);
const pick = r => r.state.decision[0];
function trace(overrides = {}, extra = {}, mode = 'observe') {
    const h = harness(merge(base, overrides), mode);
    let t = fixture('task', { name: 'task', category: 'FREE|cola', tracker: 'tracker.example.test',
        size: 500 * GiB, completed: 10 * GiB, progress: .02, downloaded: 10 * GiB, uploaded: 0,
        state: 'downloading', completedTime: 0, seeder: 4, totalSeeder: 8,
        uploadSpeed: .2 * MiB, downloadSpeed: 100 * MiB, ...extra });
    const step = (seconds = 20, changes = {}, options = {}) => {
        const up = changes.uploadSpeed === undefined ? t.uploadSpeed : changes.uploadSpeed;
        const down = changes.downloadSpeed === undefined ? t.downloadSpeed : changes.downloadSpeed;
        const completed = t.completed + Math.max(0, down || 0) * seconds;
        t = { ...t, completed, progress: completed / t.size,
            uploaded: t.uploaded + Math.max(0, up || 0) * seconds,
            downloaded: t.downloaded + Math.max(0, down || 0) * seconds, ...changes };
        return h.step([t], { advance: seconds, timestamp: 'now',
            data: { uploadSpeed: 1.6 * MiB, downloadSpeed: 110 * MiB }, ...options });
    };
    const first = step(0);
    return { h, step, first, get t() { return t; } };
}
function run(x, n, changes = {}, options = {}) { let r; for (let i = 0; i < n; i++) r = x.step(20, changes, options); return r; }
const black = r => r.latest.blackCarWatch.find(x => x.hash === 'task');
const bandwidth = r => r.latest.bandwidthWatch.find(x => x.hash === 'task');

test('v12 fast confirmation is 40 evidence seconds but cannot bypass 60s task/history floor', () => {
    const x = trace({}, { addedTime: 1800000000 }, 'delete');
    assert.equal(x.step().results[0], false); assert.equal(x.step().results[0], false);
    const r = x.step(); assert.equal(r.results[0], true);
    assert.equal(black(r).fastSustainedSeconds, 40); assert.equal(x.h.time - x.t.addedTime, 60);
    assert.equal(pick(r).lowReturnEvidence.protectionMode, 'recent-absolute-upload');
});

test('v12 normal and unknown routes shorten to 60/120 without changing seeder eligibility', () => {
    for (const [seeder, swarm, n, required] of [[2, 2, 4, 60], [undefined, undefined, 7, 120]]) {
        const x = trace({ highLoadLowReturn: { enabled: false }, bandwidthCompetition: { enabled: false } }, { seeder, totalSeeder: swarm }, 'delete');
        assert.equal(run(x, n - 1).results[0], false);
        const r = x.step(); assert.equal(r.results[0], true); assert.equal(black(r).requiredSeconds, required);
    }
});

test('independent low-return route covers known single seeder at 30MiB/s and 8 percent after 90s', () => {
    const x = trace({ bandwidthCompetition: { enabled: false } }, { seeder: 1, totalSeeder: 1, downloadSpeed: 40 * MiB, uploadSpeed: 2 * MiB }, 'delete');
    assert.equal(run(x, 4).results[0], false);
    const r = x.step(); assert.equal(r.results[0], true);
    assert.equal(pick(r).reason, 'bandwidth-low-return'); assert.equal(bandwidth(r).confirmationPath, 'high-load-recent');
    assert.equal(bandwidth(r).requiredSeconds, 90); assert.equal(pick(r).blackCar, null);
});

test('global pressure route uses counter evidence and 120s instead of old EMA plus 180s', () => {
    const x = trace({ blackCar: { enabled: false }, highLoadLowReturn: { enabled: false } }, { downloadSpeed: 10 * MiB, uploadSpeed: .1 * MiB }, 'delete');
    assert.equal(run(x, 6).results[0], false);
    const r = x.step(); assert.equal(r.results[0], true);
    assert.equal(bandwidth(r).confirmationPath, 'global-pressure'); assert.equal(bandwidth(r).requiredSeconds, 120);
});

test('both qualified branches cannot fall back to old EMA relative-share protection', () => {
    const x = trace({}, { uploadSpeed: 30 * MiB }, 'delete'); run(x, 15);
    const r = run(x, 5, { uploadSpeed: .2 * MiB });
    assert.equal(black(r).qualified, true); assert.equal(bandwidth(r).highLoad.qualified, true);
    assert.ok(r.state.stats.get('task').shortUp > 8 * MiB);
    assert.equal(r.results[0], true); assert.equal(pick(r).lowReturnEvidence.legacyProtectionBypassed, true);
});

test('low global upload or high relative contribution alone cannot protect confirmed waste', () => {
    const x = trace({}, { uploadSpeed: 2 * MiB }, 'delete');
    const r = run(x, 3, {}, { data: { uploadSpeed: 2.1 * MiB, downloadSpeed: 110 * MiB } });
    assert.equal(r.results[0], true); assert.equal(pick(r).lowReturnEvidence.uploadBps, 2 * MiB);
});

test('material real upload at 8MiB/s remains protected, independent of global share', () => {
    for (const speed of [8, 9]) {
        const x = trace({}, { uploadSpeed: speed * MiB }, 'delete');
        const r = run(x, 8, {}, { data: { uploadSpeed: 110 * MiB, downloadSpeed: 110 * MiB } });
        assert.equal(r.results[0], false); assert.ok(black(r).qualified);
        assert.ok(black(r).blockers.includes('active-upload'));
    }
});

test('current upload recovery and counter-backed interval upload both reset qualification', () => {
    for (const changes of [{ uploadSpeed: 20 * MiB }, { uploaded: 20 * MiB * 20 }]) {
        const x = trace(); run(x, 2);
        const change = { ...changes }; if ('uploaded' in change) change.uploaded += x.t.uploaded;
        const r = x.step(20, change); assert.equal(r.state.stats.get('task').blackSeconds, 0);
        assert.equal(r.state.stats.get('task').highLoadSeconds, 0); assert.equal(r.state.decision.length, 0);
    }
});

test('reported download without increasing counters cannot establish v12 low-return evidence', () => {
    const x = trace();
    for (let i = 0; i < 12; i++) {
        const r = x.step(20, { downloaded: x.t.downloaded });
        assert.equal(r.state.decision.length, 0); assert.equal(r.state.stats.get('task').blackSeconds, 0);
    }
});

test('stale, future, missing and unhealthy runtime cannot qualify any v12 low-return path', () => {
    for (const kind of ['stale', 'future', 'missing', 'unhealthy']) {
        const x = trace(); run(x, 2);
        const at = x.h.time + 20;
        if (kind === 'missing') delete x.h.context.global.runningClient;
        const r = x.step(20, {}, { timestamp: kind === 'stale' || kind === 'unhealthy' ? at - 21 : kind === 'future' ? at + 1 : undefined });
        if (kind === 'unhealthy') {
            const md = { ...r.maindata, torrents: [{ ...x.t }], deleteRuleExecutionId: 99 };
            x.h.context.global.runningClient['test-client'] = { maindata: md, lastMaindataSuccessTime: at, status: false };
            x.h.policy(md, md.torrents[0]);
        }
        assert.equal(r.state.decision.length, 0, kind); assert.equal(r.state.stats.get('task').blackSeconds, 0, kind);
        assert.equal(x.step().state.stats.get('task').blackSeconds, 0, 'both fresh endpoints required');
    }
});

test('long gap, missing rates, re-add and counter rollback rebuild low-return evidence', () => {
    for (const [seconds, changes, options] of [[61, {}, {}], [20, { uploadSpeed: undefined }, {}],
        [20, { addedTime: 1800000030 }, {}], [20, { uploaded: 0, downloaded: 0 }, {}],
        [20, {}, { data: { downloadSpeed: undefined } }]]) {
        const x = trace(); run(x, 2); const r = x.step(seconds, changes, options);
        assert.equal(r.state.stats.get('task').blackSeconds, 0); assert.equal(r.state.decision.length, 0);
    }
});

test('cached low-return permission rechecks counters, global rates, material upload and load', () => {
    for (const kind of ['upload', 'download', 'counters', 'completed', 'globalUnknown', 'absoluteUpload']) {
        const x = trace({}, {}, 'delete'), r = run(x, 3); assert.equal(r.results[0], true);
        const t = r.maindata.torrents[0];
        if (kind === 'upload') t.uploadSpeed = 20 * MiB;
        if (kind === 'download') t.downloadSpeed = 0;
        if (kind === 'counters') t.downloaded++;
        if (kind === 'completed') t.completed++;
        if (kind === 'globalUnknown') r.maindata.uploadSpeed = undefined;
        if (kind === 'absoluteUpload') t.uploadSpeed = 8 * MiB;
        assert.equal(x.h.policy(r.maindata, t), false, kind);
        assert.ok(!JSON.stringify(r.state.decision).includes('lowReturnGuard'));
    }
});

test('global route cached permission fails when pressure has disappeared', () => {
    const x = trace({ blackCar: { enabled: false }, highLoadLowReturn: { enabled: false } }, { downloadSpeed: 10 * MiB, uploadSpeed: .1 * MiB }, 'delete');
    const r = run(x, 7); assert.equal(r.results[0], true);
    r.maindata.downloadSpeed = 10 * MiB; assert.equal(x.h.policy(r.maindata, r.maindata.torrents[0]), false);
});

test('hard protection, completed/rechecked torrents and inactive states never become low-return targets', () => {
    for (const extra of [{ category: 'FREE|keep' }, { tracker: 'on.springsunday.net' }, { tracker: '' },
        { state: 'checkingDL' }, { state: 'stoppedDL' }, { state: 'queuedDL' },
        { state: 'uploading', progress: 1, size: 500 * GiB, completed: 500 * GiB, downloadSpeed: 0 }]) {
        const x = trace({}, extra, 'delete'); assert.equal(run(x, 12).results[0], false, JSON.stringify(extra));
    }
});

test('one-per-round cooldown and observe mode remain unchanged', () => {
    const x = trace({}, {}, 'delete'); const r = run(x, 3); assert.equal(r.results[0], true);
    assert.equal(x.step().results[0], false); assert.equal(x.step().results[0], true);
    assert.equal(run(trace(), 8).results[0], false);
});

const seed = (hash, size, extra = {}) => fixture(hash, { name: hash, category: 'FREE', size: size * GiB, completed: size * GiB,
    savePath: '/synthetic', uploadSpeed: 0, ...extra });
function seeds(patch = {}, mode = 'observe', torrents = [seed('tiny', .2), seed('large', 30, { uploadSpeed: .3 * MiB })]) {
    const h = harness(merge(base, patch), mode);
    const step = (free, options = {}) => h.step(torrents.map(t => ({ ...t })), { timestamp: 'now', data: { freeSpaceOnDisk: free * GiB }, ...options });
    for (let i = 0; i < 5; i++) step(100);
    return { h, step, torrents };
}

test('critical exit retains effective completed reclaim until recovery instead of cold-tiny queue', () => {
    const x = seeds(); x.step(30); const r = x.step(40);
    assert.equal(r.latest.critical, false); assert.equal(r.latest.recoveryLargeReclaim.active, true);
    assert.equal(pick(r).hash, 'large'); assert.equal(pick(r).emergency.tier, 'quiet-completed');
    assert.equal(r.latest.recoveryLargeReclaim.baselineHash, 'tiny'); assert.equal(pick(r).reclaimPlanning, undefined);
});

test('ordinary sustained pressure enables effective recovery only after 120 fresh seconds', () => {
    const x = seeds(); let r = x.step(45);
    assert.equal(r.latest.recoveryLargeReclaim.active, false);
    for (let i = 0; i < 5; i++) { r = x.step(45); assert.equal(r.latest.recoveryLargeReclaim.active, false); }
    r = x.step(45); assert.equal(r.latest.recoveryLargeReclaim.active, true); assert.equal(pick(r).hash, 'large');
});

test('small deficits retain cost mode, and recovered space disables effective recovery', () => {
    const x = seeds(); x.step(30);
    let r = x.step(58); assert.equal(r.latest.recoveryLargeReclaim.active, false);
    assert.equal(pick(r).hash, 'tiny'); assert.ok(pick(r).reclaimPlanning);
    r = x.step(65); assert.equal(r.latest.recoveryLargeReclaim.active, false); assert.equal(r.state.decision.length, 0);
});

test('effective recovery caps useful reclaim rather than preferring arbitrary giant files', () => {
    const ts = [seed('tiny', .1), seed('enough', 21, { uploadSpeed: .2 * MiB }), seed('giant', 100, { uploadSpeed: .2 * MiB })];
    const x = seeds({}, 'observe', ts); x.step(30); assert.equal(pick(x.step(40)).hash, 'enough');
});

test('effective recovery cannot bypass upload, age, history, hard-category or required-seeding protection', () => {
    for (const change of [{ uploadSpeed: 20 * MiB }, { completedTime: 1800000000 }, { category: 'FREE|keep' },
        { category: 'FREE|26H', completedTime: 1800000000 - 1000 }, { tracker: 'none.exists' }]) {
        const x = seeds({}, 'observe', [seed('tiny', .2), seed('large', 40, change)]);
        x.step(30); assert.equal(pick(x.step(40)).hash, 'tiny', JSON.stringify(change));
    }
});

test('shared logical size cannot beat immediate release and effective recovery does not start groups', () => {
    const ts = [seed('a', 100, { name: 'shared' }), seed('b', 100, { name: 'shared' }), seed('direct', 8)];
    const x = seeds({}, 'observe', ts); x.step(30); const r = x.step(40);
    assert.equal(pick(r).hash, 'direct'); assert.equal(pick(r).groupReclaim, undefined);
});

test('cached recovery target is rechecked for current upload recovery', () => {
    const x = seeds({}, 'delete'); x.step(30); x.step(40); const r = x.step(40, { advance: 60 });
    assert.ok(r.results.some(Boolean)); const t = r.maindata.torrents.find(t => t.hash === pick(r).hash);
    t.uploadSpeed = 20 * MiB; assert.equal(x.h.policy(r.maindata, t), false);
});

test('invalid v12 configurations fail closed and features are disabled by default', () => {
    assert.equal(render().config.lowReturnEvidence.enabled, false); assert.equal(render().config.recoveryLargeReclaim.enabled, false);
    for (const overrides of [{ executionGuard: { enabled: false } }, { lowReturnEvidence: { enabled: 'yes' } },
        { lowReturnEvidence: { maxEvidenceGapSeconds: 61 } }, { lowReturnEvidence: { materialUploadMiB: .5 } },
        { recoveryLargeReclaim: { minTargetGiB: 0 } }, { recoveryLargeReclaim: { minPressureSeconds: 0 } }]) {
        assert.equal(trace(overrides).first.latest.reason, 'error', JSON.stringify(overrides));
    }
});
