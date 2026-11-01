const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture } = require('./policy-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const profile = { maxDelete: 1, disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 },
    observation: { minSamples: 2, minObservedSeconds: 20, shortSeconds: 1, longSeconds: 1 },
    logging: { intervalSeconds: 0 } };
const seed = (hash, gib, extra = {}) => fixture(hash, { name: hash, category: 'FREE',
    size: gib * GiB, completed: gib * GiB, ...extra });
const hashes = r => Array.from(r.state.decision, c => c.hash);
function frame(h, tasks, free, advance = 20) {
    const elapsed = h.time + advance - 1800000000;
    return h.step(tasks.map(t => ({ ...t, uploaded: t.uploaded + elapsed * t.uploadSpeed,
        downloaded: t.downloaded + elapsed * t.downloadSpeed })),
    { advance, data: { freeSpaceOnDisk: free * GiB, uploadSpeed: 100 * MiB } });
}
function warm(tasks, overrides = {}, mode = 'observe') {
    const h = harness({ ...profile, ...overrides }, mode);
    frame(h, tasks, 100); frame(h, tasks, 100);
    return h;
}

test('v8 recovery ranking stays latched through 35-60 GiB, exits at recover and does not re-enter on ordinary low', () => {
    const tasks = [seed('tiny', .1), seed('large', 24, { uploadSpeed: 1024 })];
    const h = warm(tasks);
    assert.equal(frame(h, tasks, 34).latest.emergencyReclaim.phase, 'critical');
    const recovery = frame(h, tasks, 57.5);
    assert.equal(recovery.latest.emergencyReclaim.phase, 'recovering');
    assert.deepEqual(hashes(recovery), ['large']);
    assert.equal(frame(h, tasks, 60).latest.emergencyReclaim.active, false);
    const low = frame(h, tasks, 45);
    assert.equal(low.latest.emergencyReclaim.active, false);
    assert.deepEqual(hashes(low), ['tiny']);
});

test('v8 retention switch isolates the old critical-only behavior', () => {
    const tasks = [seed('tiny', .1), seed('large', 24, { uploadSpeed: 1024 })];
    const h = warm(tasks, { emergencyReclaim: { retainUntilRecovered: false } });
    frame(h, tasks, 34);
    const low = frame(h, tasks, 45);
    assert.equal(low.latest.emergencyReclaim.active, false);
    assert.deepEqual(hashes(low), ['tiny']);
});

test('v8 latched sorting never extends critical soft-protection bypass', () => {
    const tasks = [seed('cold', 1), seed('active', 80, { uploadSpeed: 10 * MiB }),
        seed('fresh', 80, { completedTime: 1800000000 }), seed('keep', 100, { category: 'keep' })];
    const h = warm(tasks);
    frame(h, tasks, 34);
    const r = frame(h, tasks, 45);
    assert.deepEqual(hashes(r), ['cold']);
    assert.equal(r.latest.eligible, 1);
    assert.equal(r.latest.emergencyReclaim.phase, 'recovering');
});

test('v8 missing space and observation gaps clear the recovery phase', () => {
    const tasks = [seed('tiny', .1), seed('large', 24, { uploadSpeed: 1024 })];
    for (const gap of [false, true]) {
        const h = warm(tasks); frame(h, tasks, 34);
        if (!gap) h.step(tasks.map(t => ({ ...t })), { data: { freeSpaceOnDisk: undefined } });
        const r = frame(h, tasks, 45, gap ? 1000 : 20);
        assert.equal(r.latest.emergencyReclaim.active, false);
    }
});

test('v8 stale repeated snapshot clears the latch before a later fresh snapshot', () => {
    const tasks = [seed('a', 20)];
    const h = warm(tasks); const r = frame(h, tasks, 34);
    const stale = h.step(r.maindata.torrents, { advance: 1000 });
    assert.equal(stale.latest.reason, 'stale-snapshot');
    assert.equal(stale.state.reclaimEpisode, false);
    assert.equal(frame(h, tasks, 45).latest.emergencyReclaim.active, false);
});

test('v8 identical name/size/path peers get zero direct reclaim, including protected peers', () => {
    const tasks = [seed('shared', 50, { name: 'same', savePath: '/private/data' }),
        seed('protected-peer', 50, { name: 'same', savePath: '/private/data', category: 'keep' }),
        seed('direct', 2, { savePath: '/private/data', uploadSpeed: 1024 })];
    const h = warm(tasks); const r = frame(h, tasks, 34);
    assert.deepEqual(hashes(r), ['direct']);
    const shared = r.latest.watchList.completed.find(c => c.hash === 'shared');
    assert.equal(shared.storage.sharedPeers, 1);
    assert.equal(shared.storage.deleteFilesPlanned, false);
    assert.equal(shared.storage.logicalReclaimBytes, 50 * GiB);
    assert.equal(shared.storage.directReclaimBytes, 0);
    assert.equal(r.latest.sharedData.sharedTasks, 2);
    assert.ok(!JSON.stringify(h.logs).includes('/private/'));
});

test('v8 ordinary space ranking also avoids torrent-only targets without changing value watch ranking', () => {
    const tasks = [seed('shared', 50, { name: 'same', savePath: '/x' }),
        seed('peer', 50, { name: 'same', savePath: '/x', category: 'keep' }),
        seed('direct', 2, { savePath: '/x', uploadSpeed: 1024 })];
    const r = frame(warm(tasks), tasks, 45);
    assert.equal(r.latest.emergencyReclaim.active, false);
    assert.deepEqual(hashes(r), ['direct']);
    assert.notEqual(r.latest.watchList.completed[0].hash, 'direct');
});

test('v8 same name alone, different paths, sizes or names do not invent shared data', () => {
    const tasks = [seed('a', 20, { name: 'same', savePath: '/a' }),
        seed('b', 20, { name: 'same', savePath: '/b' }),
        seed('c', 21, { name: 'same', savePath: '/a' }), seed('d', 20, { name: 'other', savePath: '/a' })];
    const r = frame(warm(tasks), tasks, 34);
    assert.equal(r.latest.sharedData.known, 4);
    assert.equal(r.latest.sharedData.sharedTasks, 0);
    assert.equal(r.state.decision[0].storage.deleteFilesPlanned, true);
});

test('v8 repeated same hash is not counted as another data user', () => {
    const task = seed('a', 20, { savePath: '/x' });
    const tasks = [task, { ...task }];
    const r = frame(warm(tasks), tasks, 34);
    assert.equal(r.latest.valid, 1);
    assert.equal(r.state.decision[0].storage.sharedPeers, 0);
});

test('v8 missing paths remain explicitly unknown rather than claiming verified file deletion', () => {
    const tasks = [seed('a', 20, { name: 'same' }), seed('b', 20, { name: 'same' })];
    const r = frame(warm(tasks), tasks, 34);
    assert.equal(r.latest.sharedData.unknown, 2);
    assert.equal(r.state.decision[0].storage.deleteFilesPlanned, null);
    assert.equal(r.state.decision[0].storage.estimateSource, 'logical-upper-bound-unknown-sharing');
});

test('v8 all-shared fallback makes bounded progress and the final remaining member becomes directly reclaimable', () => {
    const tasks = [seed('a', 40, { name: 'same', savePath: '/x' }), seed('b', 40, { name: 'same', savePath: '/x' })];
    const h = warm(tasks, {}, 'delete');
    const r = frame(h, tasks, 34);
    assert.deepEqual(r.results, [true, false]);
    assert.equal(r.latest.reclaimGiB, 0);
    assert.equal(r.latest.logicalReclaimGiB, 40);
    assert.equal(r.latest.sharedData.selectedTorrentOnly, 1);
    assert.equal(r.state.decision[0].emergency.usefulReclaimBytes, 0);
    assert.deepEqual(frame(h, tasks, 34).results, [false, false]); // unchanged cooldown
    const last = frame(h, [tasks[1]], 34);
    assert.deepEqual(last.results, [true]);
    assert.equal(last.state.decision[0].storage.deleteFilesPlanned, true);
    assert.equal(last.latest.reclaimGiB, 40);
});

test('v8 direct last-resort reclaim outranks a cold shared zero-reclaim target only in actual critical space', () => {
    const tasks = [seed('a', 40, { name: 'same', savePath: '/x' }),
        seed('b', 40, { name: 'same', savePath: '/x', category: 'keep' }),
        seed('active', 2, { uploadSpeed: 10 * MiB, savePath: '/x' })];
    const h = warm(tasks); const r = frame(h, tasks, 34);
    assert.deepEqual(hashes(r), ['active']);
    assert.equal(r.state.decision[0].emergency.tier, 'soft-protected-fallback');
    assert.deepEqual(hashes(frame(h, tasks, 45)), ['a']); // active protected again, shared fallback still allowed
});

test('v8 top-k never counts torrent-only logical bytes as covering the deficit', () => {
    const tasks = [seed('a', 40, { name: 'same', savePath: '/x' }), seed('b', 40, { name: 'same', savePath: '/x' })];
    const r = frame(warm(tasks, { maxDelete: 2 }), tasks, 34);
    assert.equal(r.latest.candidateCount, 2);
    assert.equal(r.latest.reclaimGiB, 0);
    assert.equal(r.latest.logicalReclaimGiB, 80);
});

test('v8 shared-data feature switch preserves legacy candidate selection', () => {
    const tasks = [seed('shared', 50, { name: 'same', savePath: '/x' }),
        seed('peer', 50, { name: 'same', savePath: '/x', category: 'keep' }),
        seed('direct', 2, { savePath: '/x', uploadSpeed: 1024 })];
    const r = frame(warm(tasks, { sharedDataReclaim: { enabled: false } }), tasks, 45);
    assert.deepEqual(hashes(r), ['shared']);
    assert.equal(r.state.decision[0].storage.known, false);
});

test('v8 replay consumes derived peer counts without paths and validates malformed counts', () => {
    const a = seed('a', 40, { originProp: { bufferStorage: { known: true, sharedPeers: 1 } } });
    const b = seed('b', 2, { uploadSpeed: 1024, originProp: { bufferStorage: { known: true, sharedPeers: 0 } } });
    assert.deepEqual(hashes(frame(warm([a, b]), [a, b], 34)), ['b']);
    for (const sharedPeers of [-1, 2, 1.5, '1']) {
        const tasks = [{ ...a, originProp: { bufferStorage: { known: true, sharedPeers } } }, b];
        const r = frame(warm(tasks), tasks, 34);
        const watched = r.latest.watchList.completed.find(c => c.hash === 'a');
        assert.equal(watched.storage.known, false);
    }
});

test('v8 native fields take precedence over replay hints and preserve strict path comparison', () => {
    const tasks = [seed('a', 40, { name: 'same', savePath: '/x', originProp: { bufferStorage: { known: true, sharedPeers: 0 } } }),
        seed('b', 40, { name: 'same', savePath: '/x', category: 'keep' })];
    const r = frame(warm(tasks), tasks, 34);
    assert.equal(r.state.decision[0].storage.deleteFilesPlanned, false);
});

test('v8 telemetry records phase, logical/direct reclaim, runtime and no private path', () => {
    const tasks = [seed('a', 40, { name: 'same', savePath: '/secret/path' }), seed('b', 40, { name: 'same', savePath: '/secret/path' })];
    const h = warm(tasks, {}, 'delete'); frame(h, tasks, 34); frame(h, tasks, 45);
    const logs = h.logs.filter(x => x.startsWith('BUFFER_POLICY ')).map(x => JSON.parse(x.split('BUFFER_POLICY ')[1]));
    const latest = logs[logs.length - 1];
    assert.equal(latest.telemetryVersion, 10);
    assert.equal(latest.window.recoveryRankingEvaluations, 1);
    assert.equal(latest.emergencyReclaim.phase, 'recovering');
    const returned = JSON.parse(h.logs.find(x => x.startsWith('BUFFER_POLICY_EVENT ')).split('BUFFER_POLICY_EVENT ')[1]);
    assert.equal(returned.runtimeId, latest.runtimeId);
    assert.equal(returned.candidate.storage.directReclaimBytes, 0);
    assert.ok(!h.logs.join('').includes('/secret/path'));
});

test('v8 shared downloads can still be removed for bandwidth relief without space pressure', () => {
    const h = harness({ ...profile, observation: { minSamples: 2, minObservedSeconds: 20,
        shortSeconds: 1, longSeconds: 1, newDownloadGraceSeconds: 60 },
        blackCar: { enabled: false }, bandwidthCompetition: { pressureSeconds: 20, lowReturnSeconds: 40 } });
    const task = seed('download', 100, { name: 'same', savePath: '/x', completed: 10 * GiB,
        progress: .1, state: 'downloading', completedTime: 0, downloadSpeed: 2 * MiB });
    const peer = { ...task, hash: 'protected', category: 'keep' };
    let r;
    for (let i = 0; i < 4; i++) r = h.step([task, peer].map(t => ({ ...t,
        downloaded: t.downloaded + i * 20 * t.downloadSpeed })),
    { data: { freeSpaceOnDisk: 100 * GiB, downloadSpeed: 105 * MiB } });
    assert.deepEqual(hashes(r), ['download']);
    assert.equal(r.state.decision[0].reason, 'bandwidth-low-return');
    assert.equal(r.state.decision[0].storage.directReclaimBytes, 0);
});

test('v8 context rebuild gets a new runtime ID and cannot inherit the recovery stage', () => {
    const tasks = [seed('a', 20)];
    const h = warm(tasks); const before = frame(h, tasks, 34);
    const runtime = before.latest.runtimeId;
    before.state.build = 'force-rebuild';
    const after = frame(h, tasks, 45);
    assert.notEqual(after.latest.runtimeId, runtime);
    assert.equal(after.latest.emergencyReclaim.active, false);
    assert.equal(after.latest.generation, 1);
});

test('v8 new flags validate strictly and malformed config fails closed', () => {
    for (const patch of [{ emergencyReclaim: { retainUntilRecovered: 'yes' } }, { sharedDataReclaim: { enabled: 1 } }]) {
        const h = harness(patch, 'delete');
        assert.equal(frame(h, [seed('a', 40)], 34).latest.reason, 'error');
    }
});
