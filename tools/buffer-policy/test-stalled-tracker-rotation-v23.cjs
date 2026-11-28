const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge, render } = require('./policy-tools.cjs');
const GiB = 2 ** 30;
const trackers = ['first.example.invalid', 'second.other.invalid', 'https://THIRD.unrelated.invalid/announce?synthetic=1'];
const base = { maxDelete: 1, executionGuard: { enabled: true }, logging: { intervalSeconds: 0 },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 },
    stalledCleanup: { enabled: true, minAgeSeconds: 86400, minObservedSeconds: 21600,
        maxEvidenceGapSeconds: 90, maxResumeGapSeconds: 900 } };
const zero = (patch = {}) => fixture('dead', { name: 'synthetic-zero', category: 'FREE|multi', tracker: trackers[0],
    state: 'stalledDL', size: GiB, progress: 0, completed: 0, downloaded: 0, uploaded: 0,
    uploadSpeed: 0, downloadSpeed: 0, completedTime: 0, addedTime: 1800000000 - 3 * 86400, ...patch });
function context(patch = {}, mode = 'observe', t = zero()) {
    const h = harness(merge(base, patch), mode);
    function step(change = {}, advance = 20, options = {}) {
        return h.step([zero({ ...t, ...change })], { advance, timestamp: 'now', ...options });
    }
    step({}, 0);
    return { h, step, store: () => h.context.global._vertexBufferV4.stalledV1.get('test-client:test-rule'),
        record: () => h.context.global._vertexBufferV4.stalledV1.get('test-client:test-rule').tasks.get('dead') };
}
const info = r => r.latest.stalledCleanup.watch.find(x => x.hash === 'dead');
const pick = r => r.state.decision[0];

test('v23 arbitrary unprotected multi-tracker rotation reaches unchanged full six-hour observation at production durations', () => {
    const x = context(); let r;
    for (let i = 1; i <= 1080; i++) {
        r = x.step({ tracker: trackers[i % trackers.length] });
        if (i < 1080) assert.equal(info(r).qualified, false);
    }
    assert.equal(info(r).observedSeconds, 21600);
    assert.equal(info(r).qualified, true); assert.equal(pick(r).reason, 'stalled-zero-progress');
    assert.equal(r.results[0], false); // Observe never authorizes deletion.
});

test('v23 production age remains24h despite six hours of rotating-tracker evidence', () => {
    const x = context({}, 'delete', zero({ addedTime: 1800000000 - 12 * 3600 })); let r;
    for (let i = 1; i <= 1080; i++) r = x.step({ tracker: trackers[i % trackers.length] });
    assert.equal(info(r).observedSeconds, 21600); assert.equal(info(r).qualified, false);
    assert.equal(r.results[0], false); assert.equal(r.state.decision.length, 0);
});

test('v23 legacy records with any stored tracker preserve object identity and measured seconds without backfill', () => {
    for (const previous of [trackers[0], trackers[1], undefined]) {
        const x = context(); x.step(); x.step(); const record = x.record();
        record.tracker = previous; const before = record.seconds;
        const r = x.step({ tracker: trackers[2] });
        assert.equal(x.record(), record); assert.equal(record.seconds, before + 20);
        assert.equal(info(r).qualified, false); assert.equal(record.seconds, 60);
        assert.equal(record.tracker, 'third.unrelated.invalid');
    }
});

for (const tracker of ['other.invalid', 'subdomain.other.invalid', 'https://different.invalid/announce',
    'http://UDP-LIKE.invalid/announce?synthetic=2'])
    test('v23 unprotected tracker endpoint is not stable torrent identity: ' + tracker, () => {
        const x = context(); x.step(); x.step(); const record = x.record();
        x.step({ tracker }); assert.equal(x.record(), record); assert.equal(x.record().seconds, 60);
    });

for (const protection of [
    { excludeTrackers: ['second.other.invalid'] },
    { excludeTrackers: ['other.invalid'] },
    { skipCarLimits: [{ tracker: 'second.other.invalid', limit: 0 }] },
    { skipCarLimits: [{ tracker: 'other.invalid', limit: 0 }] }
]) test('v23 protection is rechecked against the CURRENT tracker, not ignored: ' + JSON.stringify(protection), () => {
    const x = context({ protection }, 'delete'); x.step();
    assert.ok(x.record()); const r = x.step({ tracker: trackers[1] });
    assert.equal(x.record(), undefined); assert.equal(r.results[0], false); assert.equal(r.state.decision.length, 0);
    x.step(); assert.equal(x.record().seconds, 0);
});

for (const patch of [{ addedTime: 1799800000 }, { size: 2 * GiB }, { category: 'FREE|other' }])
    test('v23 real identity change still resets: ' + JSON.stringify(patch), () => {
        const x = context(); x.step(); const record = x.record();
        x.step(patch); assert.notEqual(x.record(), record); assert.equal(x.record().seconds, 0);
    });

for (const patch of [{ uploaded: 1 }, { downloaded: 1 }, { completed: 1 }, { uploadSpeed: 1 },
    { downloadSpeed: 1 }, { progress: .000001 }, { state: 'pausedDL' }, { state: 'queuedDL' },
    { state: 'checkingDL' }, { category: 'FREE|keep' }, { category: 'FREE|48H' }, { tracker: '' },
    { tracker: 'http://[bad' }])
    test('v23 activity, inactive state or hard protection clears evidence: ' + JSON.stringify(patch), () => {
        const x = context(); x.step(); assert.ok(x.record());
        x.step(patch); assert.equal(x.record(), undefined);
        x.step(); assert.equal(x.record().seconds, 0);
    });

test('v23 freshness, repeated stamps and unsupported gaps never manufacture missing observation', () => {
    const x = context(); x.step(); const record = x.record();
    x.step({ tracker: trackers[1] }, 0); assert.equal(record.seconds, 20);
    x.step({ tracker: trackers[2] }, 100); assert.equal(record.seconds, 20);
    x.step(); assert.equal(record.seconds, 40);
    x.step({ tracker: trackers[1] }, 901); assert.equal(x.record().seconds, 0);
    x.step(); assert.equal(x.record().seconds, 20);
    const r = x.step({ tracker: trackers[2] }, 40, { timestamp: x.h.time + 1 });
    assert.equal(r.results[0], false); assert.equal(x.record().seconds, 20); assert.equal(x.record().fresh, false);
    x.step(); assert.equal(x.record().seconds, 20);
});

test('v23 tracker changes between selection and cached true still fail the exact target guard', () => {
    const x = context({ stalledCleanup: { minObservedSeconds: 120 } }, 'delete'); let r;
    for (let i = 0; i < 6; i++) r = x.step();
    assert.equal(r.results[0], true);
    r.maindata.torrents[0].tracker = trackers[1];
    assert.equal(x.h.policy(r.maindata, r.maindata.torrents[0]), false);
    assert.equal(r.state.lastReturnGuard.result, 'target-changed');
});

test('v23 zero-byte cleanup retains space/resource priority and unchanged default configuration', () => {
    const x = context({ stalledCleanup: { minObservedSeconds: 120 } }, 'delete');
    for (let i = 0; i < 5; i++) x.step();
    const r = x.step({ tracker: trackers[1] }, 20, { data: { freeSpaceOnDisk: 40 * GiB } });
    assert.equal(info(r).qualified, true); assert.equal(info(r).resourcePriorityBlocked, true);
    assert.equal(r.results[0], false); assert.equal(pick(r), undefined);
    assert.equal(render().config.stalledCleanup.minAgeSeconds, 86400);
    assert.equal(render().config.stalledCleanup.minObservedSeconds, 21600);
    assert.equal(render().config.stalledCleanup.enabled, false);
});
