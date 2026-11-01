const test = require('node:test');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const { harness, fixture, render } = require('./policy-tools.cjs');
const GiB = 2 ** 30;
const MiB = 2 ** 20;
const critical = { freeSpaceOnDisk: GiB };
const quick = { observation: { minSamples: 2, minObservedSeconds: 20, lowBenefitSeconds: 40,
    shortSeconds: 1, longSeconds: 1 }, logging: { intervalSeconds: 0 } };
const candidateHashes = result => Array.from(result.state.decision, x => x.hash);
const downloading = (hash, extra = {}) => fixture(hash, {
    size: 100 * GiB, completed: 10 * GiB, progress: 0.1, state: 'downloading',
    completedTime: 0, downloaded: 10 * GiB, uploadSpeed: 0, downloadSpeed: 5 * MiB, ...extra
});

test('observation never returns true, including critical space', () => {
    const h = harness();
    const r = h.step([fixture('a'), fixture('b')], { data: critical });
    assert.deepEqual(r.results, [false, false]);
    assert.ok(r.state.decision.length > 0);
});

test('cache hit does not rescan, update statistics or log per torrent', () => {
    const h = harness();
    const torrents = Array.from({ length: 1000 }, (_, i) => fixture(String(i)));
    const r = h.step(torrents);
    assert.equal(r.state.evaluations, 1);
    assert.equal(h.logs.length, 1);
    const again = h.step(torrents, { sameBatch: true });
    assert.equal(again.state.evaluations, 1);
    assert.equal(h.logs.length, 1);
});

test('same snapshot in a different batch is not an independent sample', () => {
    const h = harness();
    const torrents = [fixture()];
    h.step(torrents);
    for (let i = 0; i < 10; i++) h.step(torrents);
    const s = h.step(torrents).state;
    assert.equal(s.generation, 1);
    assert.equal(s.stats.get('seed').samples, 1);
    assert.ok(s.batches.size <= 4);
});

test('new snapshot refreshes the plan even within the same execution batch', () => {
    const h = harness();
    h.step([fixture()], { data: critical });
    const r = h.step([fixture('new')], { sameBatch: true, data: critical });
    assert.equal(r.state.evaluations, 2);
    assert.deepEqual(candidateHashes(r), ['new']);
});

test('credited deltas distinguish FREE tokens from NOTFREE', () => {
    const h = harness();
    const a = downloading('a', { category: 'free|Rousi|26H' });
    const b = downloading('b', { category: 'NOTFREE' });
    h.step([a, b]);
    const r = h.step([a, b].map(t => ({ ...t, uploaded: t.uploaded + 2 * MiB, downloaded: t.downloaded + 10 * MiB })));
    assert.equal(r.latest.sampleUploadBytes, 4 * MiB);
    assert.equal(r.latest.samplePaidDownloadBytes, 10 * MiB);
    assert.equal(r.latest.observedBufferBytes, -6 * MiB);
});

test('completed free and paid torrents have the same retention value', () => {
    const h = harness();
    const r = h.step([fixture('free', { category: 'FREE' }), fixture('paid')], { data: critical });
    assert.equal(r.state.decision[0].value, r.state.decision[1].value);
    assert.equal(r.state.decision[0].futureBenefitBytes, r.state.decision[1].futureBenefitBytes);
});

test('counter reset and long observation gaps rebuild baseline', () => {
    const h = harness(quick);
    const t = fixture();
    h.step([t]);
    h.step([{ ...t, uploaded: t.uploaded + 100 }]);
    const reset = h.step([{ ...t, uploaded: 0 }]);
    assert.equal(reset.state.stats.get(t.hash).samples, 1);
    assert.equal(reset.latest.sampleUploadBytes, 0);
    assert.equal(reset.latest.observedBufferBytes, 100);
    const gap = h.step([{ ...t, uploaded: 1000 }], { advance: 1000 });
    assert.equal(gap.state.stats.get(t.hash).samples, 1);
    assert.equal(gap.latest.sampleUploadBytes, 0);
});

test('new snapshot with unchanged counters is a real zero-rate sample', () => {
    const h = harness(quick);
    const t = fixture('seed', { uploadSpeed: MiB });
    h.step([t]);
    const r = h.step([{ ...t }]);
    assert.equal(r.state.stats.get(t.hash).samples, 2);
    assert.ok(r.state.stats.get(t.hash).shortUp < 1);
});

test('newly completed torrent uses completedTime, not addedTime', () => {
    const h = harness(quick, 'delete');
    const t = fixture('seed', { completedTime: h.time });
    h.step([t], { data: { freeSpaceOnDisk: 15 * GiB } });
    const r = h.step([{ ...t }], { data: { freeSpaceOnDisk: 15 * GiB } });
    assert.deepEqual(r.results, [false]);
    assert.equal(r.latest.candidateCount, 0);
});

test('hard category/tracker/skip-car protections survive critical space', () => {
    const h = harness();
    const r = h.step([
        fixture('keep', { category: 'keep' }),
        fixture('excluded', { tracker: 'none.exists' }),
        fixture('hnr', { category: 'FREE|Rousi|26H' }),
        downloading('skip', { tracker: 'tracker.torrentleech.org' }),
        fixture('checking', { state: 'checkingUP' })
    ], { data: critical });
    assert.equal(r.latest.candidateCount, 0);
    assert.equal(r.latest.hardProtected, 5);
});

test('legacy category ratio can satisfy the time-or-ratio requirement', () => {
    const h = harness();
    const r = h.step([fixture('seed', { category: 'FREE|26H|R1', uploaded: 20 * GiB })], { data: critical });
    assert.equal(r.latest.candidateCount, 1);
});

test('missing critical torrent fields cannot become deletion candidates', () => {
    const h = harness();
    const r = h.step([
        fixture('no-download', { downloaded: undefined }), fixture('nan', { progress: NaN }),
        fixture('bad-time', { addedTime: 0 }), fixture('no-tracker', { tracker: '' })
    ], { data: critical });
    assert.equal(r.latest.candidateCount, 0);
});

test('candidate selection is ordered by value, not input traversal order', () => {
    const h = harness();
    const r = h.step([
        fixture('a', { uploadSpeed: 3 * MiB }), fixture('b', { uploadSpeed: 2 * MiB }),
        fixture('c', { uploadSpeed: 0 })
    ], { data: critical });
    assert.deepEqual(candidateHashes(r), ['c', 'b']);
});

test('space target stops selection once sufficient estimated bytes are found', () => {
    const h = harness();
    const r = h.step([fixture('large', { size: 100 * GiB, completed: 100 * GiB }), fixture('small')], { data: critical });
    assert.deepEqual(candidateHashes(r), ['large']);
});

test('duplicate hashes are counted and selected only once', () => {
    const h = harness();
    const t = fixture();
    const r = h.step([t, { ...t }], { data: critical });
    assert.equal(r.latest.valid, 1);
    assert.equal(r.latest.candidateCount, 1);
});

test('zero maxDelete is respected', () => {
    const h = harness({ maxDelete: 0 }, 'delete');
    const r = h.step([fixture()], { data: critical });
    assert.deepEqual(r.results, [false]);
    assert.equal(r.latest.candidateCount, 0);
});

test('invalid configuration fails closed and warning is throttled', () => {
    const h = harness({ disk: { recoverGiB: 1 } }, 'delete');
    assert.equal(h.step([fixture()], { data: critical }).latest.reason, 'error');
    const r = h.step([fixture()], { data: critical });
    assert.deepEqual(r.results, [false]);
    assert.equal(h.logs.length, 1);
});

test('errors reach the persistent info log instead of the console-only warn channel', () => {
    const h = harness({ disk: { recoverGiB: 1 } });
    h.context.logger.warn = () => { throw new Error('warn must not be used'); };
    const r = h.step([fixture()], { data: critical });
    assert.deepEqual(r.results, [false]);
    assert.equal(h.logs.length, 1);
    const event = JSON.parse(h.logs[0].split('BUFFER_POLICY ')[1]);
    assert.equal(event.reason, 'error');
    assert.equal(event.severity, 'error');
    assert.equal(event.time, h.time);
});

test('dynamic reserve uses observed intervals without duplicating Cron configuration', () => {
    const h = harness();
    h.step([fixture()], { data: { downloadSpeed: 1024 * MiB } });
    const r = h.step([fixture()], { data: { downloadSpeed: 1024 * MiB } });
    assert.equal(r.latest.triggerGiB, 50);
    assert.equal(r.latest.recoverGiB, 60);
});

test('disk pressure has hysteresis and missing free space cannot cause space deletion', () => {
    const h = harness();
    assert.equal(h.step([fixture()], { data: { freeSpaceOnDisk: 15 * GiB } }).latest.spacePressure, true);
    assert.equal(h.step([fixture()], { data: { freeSpaceOnDisk: 25 * GiB } }).latest.spacePressure, true);
    assert.equal(h.step([fixture()], { data: { freeSpaceOnDisk: 31 * GiB } }).latest.spacePressure, false);
    assert.equal(h.step([fixture()], { data: { freeSpaceOnDisk: undefined } }).latest.spacePressure, false);
});

test('IO pressure requires percent-scaled evidence and sustained fresh snapshots', () => {
    const h = harness({ ...quick, diskType: 'HDD', io: { sustainedSeconds: 40 } });
    const t = downloading('free', { category: 'FREE' });
    const weak = { queuedIO: 100, readCacheOverload: 1 };
    assert.equal(h.step([t], { data: weak }).latest.ioHigh, false);
    const high = { queuedIO: 100, readCacheOverload: 20 };
    assert.equal(h.step([{ ...t }], { data: high }).latest.ioPressure, false);
    assert.equal(h.step([{ ...t }], { data: high }).latest.ioPressure, false);
    assert.equal(h.step([{ ...t }], { data: high }).latest.ioPressure, true);
    const missing = h.step([{ ...t }], { data: { queuedIO: 100, readCacheOverload: undefined, writeCacheOverload: undefined } });
    assert.equal(missing.latest.ioKnown, false);
    assert.equal(missing.latest.ioPressure, false);
});

test('upload saturation and seeding count alone never trigger deletion', () => {
    const h = harness(quick);
    const data = { uploadSpeed: 200 * MiB, seedingCount: 100000 };
    h.step([fixture()], { data });
    const r = h.step([fixture()], { data });
    assert.equal(r.latest.candidateCount, 0);
});

test('paid sustained loss can qualify; otherwise identical free download does not', () => {
    const h = harness(quick);
    const torrents = [downloading('paid'), downloading('free', { category: 'FREE' })];
    let r;
    for (let i = 0; i < 4; i++) {
        r = h.step(torrents.map(t => ({ ...t, downloaded: t.downloaded + i * 100 * MiB })));
    }
    assert.deepEqual(candidateHashes(r), ['paid']);
    assert.equal(r.state.decision[0].reason, 'paid-negative-benefit');
});

test('active upload is protected in noncritical space pressure', () => {
    const h = harness(quick);
    const t = fixture('active', { uploadSpeed: 2 * MiB });
    const data = { freeSpaceOnDisk: 15 * GiB };
    h.step([t], { data });
    const r = h.step([{ ...t, uploaded: t.uploaded + 40 * MiB }], { data });
    assert.equal(r.latest.candidateCount, 0);
});

test('execution never reissues a plan in a new batch using the same snapshot', () => {
    const h = harness({ disk: { cooldownSeconds: 0 } }, 'delete');
    const torrents = [fixture()];
    assert.deepEqual(h.step(torrents, { data: critical }).results, [true]);
    assert.deepEqual(h.step(torrents, { data: critical }).results, [false]);
    assert.deepEqual(h.step([{ ...torrents[0] }], { data: critical }).results, [true]);
});

test('execution event identifies the actual true-returning hash once even on the cached path', () => {
    const h = harness({ maxDelete: 1 }, 'delete');
    const torrents = [fixture('protected', { category: 'keep' }), fixture('selected')];
    const first = h.step(torrents, { data: critical });
    assert.deepEqual(first.results, [false, true]);
    h.step(torrents, { sameBatch: true, advance: 0, data: critical });
    const events = h.logs.filter(x => x.startsWith('BUFFER_POLICY_EVENT ')).map(x => JSON.parse(x.split('BUFFER_POLICY_EVENT ')[1]));
    assert.equal(events.length, 1);
    assert.equal(events[0].candidate.hash, 'selected');
    assert.equal(events[0].kind, 'delete-returned');
    assert.equal(events[0].candidate.reason, 'space-critical');
    assert.equal(events[0].ruleId, 'test-rule');
    assert.equal(events[0].executionId, first.maindata.deleteRuleExecutionId);
});

test('observe mode and cooldown-only candidates never emit execution-return events', () => {
    const observed = harness();
    observed.step([fixture()], { data: critical });
    assert.equal(observed.logs.filter(x => x.startsWith('BUFFER_POLICY_EVENT ')).length, 0);
    const h = harness({ disk: { cooldownSeconds: 60 } }, 'delete');
    h.step([fixture()], { data: critical });
    assert.deepEqual(h.step([fixture()], { data: critical }).results, [false]);
    assert.equal(h.logs.filter(x => x.startsWith('BUFFER_POLICY_EVENT ')).length, 1);
});

test('execution-return events do not reset the summary window and honor disabled logging', () => {
    const h = harness({ logging: { intervalSeconds: 600 } }, 'delete');
    h.step([fixture()], { data: critical });
    const r = h.step([fixture()], { advance: 40, data: critical });
    assert.equal(r.state.window.evaluations, 1);
    assert.equal(r.state.window.candidateOccurrences, 1);
    assert.equal(h.logs.filter(x => x.startsWith('BUFFER_POLICY_EVENT ')).length, 2);
    const disabled = harness({ logging: { enabled: false } }, 'delete');
    assert.deepEqual(disabled.step([fixture()], { data: critical }).results, [true]);
    assert.equal(disabled.logs.length, 0);
});

test('execution-event logger failures cannot change an otherwise valid deletion return', () => {
    const h = harness({}, 'delete');
    h.context.logger.info = line => {
        if (line.startsWith('BUFFER_POLICY_EVENT ')) throw new Error('synthetic log failure');
    };
    assert.deepEqual(h.step([fixture()], { data: critical }).results, [true]);
});

test('execution cooldown spans new snapshots', () => {
    const h = harness({ disk: { cooldownSeconds: 60 } }, 'delete');
    assert.deepEqual(h.step([fixture()], { data: critical }).results, [true]);
    assert.deepEqual(h.step([fixture()], { data: critical }).results, [false]);
    assert.deepEqual(h.step([fixture()], { data: critical, advance: 60 }).results, [true]);
});

test('stale snapshot blocks deletion, including a cache hit', () => {
    const h = harness({ observation: { maxGapSeconds: 60 } }, 'delete');
    const torrents = [fixture()];
    assert.deepEqual(h.step(torrents, { data: critical }).results, [true]);
    assert.deepEqual(h.step(torrents, { sameBatch: true, data: critical, advance: 61 }).results, [false]);
    const r = h.step(torrents, { data: critical });
    assert.equal(r.latest.reason, 'stale-snapshot');
});

test('runtime timestamp is used only when the runtime snapshot matches', () => {
    const h = harness();
    const r = h.step([fixture()], { timestamp: 'now' });
    assert.equal(r.latest.clock, 'vertex');
    assert.equal(r.latest.sampleTime, h.time);
    const next = h.step([fixture()]);
    assert.equal(next.latest.clock, 'observed');
});

test('history cleanup and limits remain bounded across churn', () => {
    const h = harness({ maxTrackedTorrents: 10 });
    for (let i = 0; i < 40; i++) {
        const r = h.step(Array.from({ length: 10 }, (_, j) => fixture(i + '-' + j)));
        assert.equal(r.state.stats.size, 10);
    }
    const r = h.step(Array.from({ length: 11 }, (_, j) => fixture('over-' + j)));
    assert.equal(r.latest.reason, 'state-limit');
    assert.equal(r.state.stats.size, 10);
});

test('context count is bounded and identities do not share histories', () => {
    const h = harness();
    for (let i = 0; i < 40; i++) h.step([fixture()], { clientId: 'client-' + i });
    assert.equal(h.context.global._vertexBufferV4.contexts.size, 32);
});

test('rendering changes build identity when configuration or mode changes', () => {
    assert.notEqual(render().build, render({ maxDelete: 1 }).build);
    assert.notEqual(render().build, render({}, 'delete').build);
});

test('free downloads can qualify under sustained IO pressure, but idle completed seeds do not', () => {
    const h = harness({ ...quick, diskType: 'HDD', io: { sustainedSeconds: 40 } });
    const t = downloading('free', { category: 'FREE' });
    let r;
    for (let i = 0; i < 4; i++) {
        r = h.step([{ ...t, downloaded: t.downloaded + i * 100 * MiB }, fixture('idle')],
            { data: { queuedIO: 100, writeCacheOverload: 20 } });
    }
    assert.deepEqual(candidateHashes(r), ['free']);
    assert.equal(r.state.decision[0].reason, 'io-low-benefit');
});

test('download cost budget cannot bypass the hard observation grace', () => {
    const h = harness({ ...quick, observation: { ...quick.observation,
        hardDownloadGraceSeconds: 120, newDownloadGraceSeconds: 180, paidDownloadBudgetGiB: .01 } });
    const t = downloading('paid', { addedTime: h.time });
    let r;
    for (let i = 0; i < 4; i++) r = h.step([{ ...t, downloaded: t.downloaded + i * 100 * MiB }]);
    assert.equal(r.latest.candidateCount, 0);
    r = h.step([{ ...t, downloaded: t.downloaded + 600 * MiB }], { advance: 40 });
    assert.deepEqual(candidateHashes(r), ['paid']);
});

test('multiple downloaders retain linear state under repeated 1000-torrent churn', () => {
    const h = harness({ maxTrackedTorrents: 1200 });
    for (let round = 0; round < 12; round++) {
        for (let client = 0; client < 12; client++) {
            const torrents = Array.from({ length: 1000 }, (_, i) => fixture(String(i + round * 10)));
            const r = h.step(torrents, { clientId: 'load-' + client });
            assert.equal(r.state.stats.size, 1000);
            assert.equal(r.state.batches.size, 1);
        }
    }
    const contexts = h.context.global._vertexBufferV4.contexts;
    assert.equal(contexts.size, 12);
    assert.equal(Array.from(contexts.values()).reduce((sum, s) => sum + s.stats.size, 0), 12000);
});

test('period log preserves transient candidates and IO peaks between log emissions', () => {
    const h = harness();
    h.step([fixture()]); // first log, reset window
    h.step([fixture()], { data: { ...critical, queuedIO: 200, readCacheOverload: 30 } });
    h.step([fixture()]);
    h.step([fixture()]); // log after 60 seconds; currently no candidates
    assert.equal(h.logs.length, 2);
    const last = JSON.parse(h.logs[1].split('BUFFER_POLICY ')[1]);
    assert.equal(last.candidateCount, 0);
    assert.equal(last.ioRaw.queuedIO, 0);
    assert.equal(last.window.evaluations, 3);
    assert.equal(last.window.candidateEvaluations, 1);
    assert.equal(last.window.candidateOccurrences, 1);
    assert.equal(last.window.candidateReasons['space-critical'], 1);
    assert.equal(last.window.candidateExamples[0].hash, 'seed');
    assert.equal(last.window.queuedIOMax, 200);
    assert.equal(last.window.readOverloadPercentMax, 30);
    assert.equal(last.window.ioHighEvaluations, 1);
});

test('period counts exclude cache hits and duplicate snapshots and reset after emission', () => {
    const h = harness();
    const torrents = [fixture()];
    h.step(torrents);
    h.step(torrents, { sameBatch: true });
    h.step(torrents);
    const r = h.step([fixture()]);
    assert.equal(h.logs.length, 2);
    const last = JSON.parse(h.logs[1].split('BUFFER_POLICY ')[1]);
    assert.equal(last.window.evaluations, 1);
    assert.equal(r.state.window.evaluations, 0);
    assert.equal(r.state.window.candidateExamples.length, 0);
});

test('period missing IO stays null and sample peaks do not imply coincident overload', () => {
    const h = harness();
    const missing = { queuedIO: undefined, readCacheOverload: undefined, writeCacheOverload: undefined };
    h.step([fixture()], { data: missing });
    const first = JSON.parse(h.logs[0].split('BUFFER_POLICY ')[1]);
    assert.equal(first.window.queuedIOMax, null);
    assert.equal(first.window.ioUnknownEvaluations, 1);
    h.step([fixture()], { data: { queuedIO: 200, readCacheOverload: 0 } });
    h.step([fixture()], { data: { queuedIO: 0, readCacheOverload: 30 } });
    h.step([fixture()]);
    const last = JSON.parse(h.logs[1].split('BUFFER_POLICY ')[1]);
    assert.equal(last.window.queuedIOMax, 200);
    assert.equal(last.window.readOverloadPercentMax, 30);
    assert.equal(last.window.ioHighEvaluations, 0);
});

test('period candidate examples are bounded even when candidates keep changing', () => {
    const h = harness({ logging: { intervalSeconds: 600, maxCandidates: 2 } });
    h.step([fixture()], { data: critical });
    let r;
    for (let i = 0; i < 10; i++) r = h.step([fixture('different-' + i)], { data: critical });
    assert.equal(r.state.window.candidateEvaluations, 10);
    assert.equal(r.state.window.candidateExamples.length, 2);
});

test('stale rejection is counted once per batch, then carried into a recovery log', () => {
    const h = harness({ observation: { maxGapSeconds: 30 }, logging: { intervalSeconds: 100 } });
    const torrents = [fixture('a'), fixture('b')];
    h.step(torrents);
    const stale = h.step(torrents, { advance: 40 });
    assert.equal(stale.state.window.staleBatches, 1);
    h.step(torrents, { sameBatch: true, advance: 0 });
    h.step([fixture()], { advance: 60 });
    const last = JSON.parse(h.logs[1].split('BUFFER_POLICY ')[1]);
    assert.equal(last.window.staleBatches, 1);
    assert.equal(last.window.evaluations, 1);
});

test('period upload and paid download deltas sum all samples, not just the log sample', () => {
    const h = harness();
    const t = downloading('paid');
    for (let i = 0; i < 4; i++) h.step([{ ...t, uploaded: t.uploaded + i * 10, downloaded: t.downloaded + i * 20 }]);
    const last = JSON.parse(h.logs[1].split('BUFFER_POLICY ')[1]);
    assert.equal(last.sampleUploadBytes, 10);
    assert.equal(last.window.uploadedBytes, 30);
    assert.equal(last.window.paidDownloadedBytes, 60);
});

test('low-value completed seeds are observed without resource pressure, not deleted', () => {
    const h = harness(quick);
    h.step([fixture('idle')]);
    const r = h.step([fixture('idle')]);
    assert.equal(r.latest.lowValueCount, 1);
    const item = r.latest.watchList.completed[0];
    assert.equal(item.assessment, 'low-value');
    assert.ok(item.blockers.includes('no-resource-pressure'));
    assert.equal(item.canDelete, false);
    assert.equal(r.latest.candidateCount, 0);
});

test('watch lists retain hard-protected tasks with explicit protection reasons', () => {
    const h = harness(quick);
    const t = fixture('keep', { category: 'keep|26H' });
    h.step([t], { data: critical });
    const r = h.step([{ ...t }], { data: critical });
    const item = r.latest.watchList.completed[0];
    assert.ok(item.blockers.includes('excluded-category'));
    assert.ok(item.blockers.includes('category-requirement'));
    assert.equal(item.canDelete, false);
    assert.equal(r.latest.lowValueBlockers['excluded-category'], 1);
    assert.equal(r.latest.candidateCount, 0);
});

test('watch ranking has independent bounded lists for downloads and completed seeds', () => {
    const h = harness({ ...quick, watch: { limitPerState: 2 } });
    const torrents = Array.from({ length: 10 }, (_, i) => downloading('d' + i))
        .concat(Array.from({ length: 10 }, (_, i) => fixture('s' + i)));
    h.step(torrents);
    const r = h.step(torrents.map(t => ({ ...t })));
    assert.equal(r.latest.watchList.downloading.length, 2);
    assert.equal(r.latest.watchList.completed.length, 2);
    assert.equal(r.latest.watchList.completed[0].hash, 's0');
});

test('HDD queue-only route needs sustained fresh evidence and resets after a low sample', () => {
    const h = harness({ ...quick, diskType: 'HDD', io: { hddQueueOnlySeconds: 60 } });
    const data = { queuedIO: 200, readCacheOverload: 0, writeCacheOverload: 0 };
    h.step([fixture()], { data });
    assert.equal(h.step([fixture()], { data }).latest.ioPressure, false);
    assert.equal(h.step([fixture()], { data }).latest.ioPressure, false);
    const r = h.step([fixture()], { data });
    assert.equal(r.latest.ioHigh, false);
    assert.equal(r.latest.ioPressure, true);
    assert.equal(r.latest.ioPressureSource, 'sustained-queue');
    assert.equal(r.latest.candidateCount, 0); // completed idle seeds do not relieve download IO
    assert.ok(r.latest.watchList.completed[0].blockers.includes('completed-not-download-io-target'));
    assert.equal(h.step([fixture()], { data: { queuedIO: 0 } }).latest.queueOnlySeconds, 0);
});

test('SSD ignores queue-only HDD route and missing queue resets evidence', () => {
    const h = harness({ ...quick, io: { hddQueueOnlySeconds: 20 } });
    h.step([fixture()], { data: { queuedIO: 1000 } });
    assert.equal(h.step([fixture()], { data: { queuedIO: 1000 } }).latest.ioPressure, false);
    const hh = harness({ ...quick, diskType: 'HDD', io: { hddQueueOnlySeconds: 20 } });
    hh.step([fixture()], { data: { queuedIO: 200 } });
    assert.equal(hh.step([fixture()], { data: { queuedIO: 200 } }).latest.queueOnlyPressure, true);
    assert.equal(hh.step([fixture()], { data: { queuedIO: undefined } }).latest.queueOnlyPressure, false);
});

test('long sample gaps cannot masquerade as sustained queue pressure', () => {
    const h = harness({ ...quick, diskType: 'HDD', io: { hddQueueOnlySeconds: 60, maxEvidenceGapSeconds: 30 } });
    h.step([fixture()], { data: { queuedIO: 200 } });
    const r = h.step([fixture()], { advance: 120, data: { queuedIO: 200 } });
    assert.equal(r.latest.queueOnlySeconds, 0);
    assert.equal(r.latest.ioPressure, false);
});

test('1 MiB/s alone no longer protects a low-return download on a 10Gbps server', () => {
    const h = harness({ ...quick, diskType: 'HDD', uploadMbps: 10000,
        io: { hddQueueOnlySeconds: 40 } });
    const t = downloading('free', { category: 'FREE', uploadSpeed: 2 * MiB, downloadSpeed: 50 * MiB });
    let r;
    for (let i = 0; i < 4; i++) r = h.step([{ ...t, uploaded: t.uploaded + i * 40 * MiB,
        downloaded: t.downloaded + i * 1000 * MiB }], { data: { queuedIO: 200, uploadSpeed: 100 * MiB } });
    assert.deepEqual(candidateHashes(r), ['free']);
    assert.equal(r.state.decision[0].ioPressureSource, 'sustained-queue');
    assert.ok(r.latest.watchList.downloading[0].concerns.includes('low-download-return'));
});

test('large relative upload contributors remain protected even on high-bandwidth servers', () => {
    const h = harness({ ...quick, diskType: 'HDD', uploadMbps: 10000, io: { hddQueueOnlySeconds: 40 } });
    const t = downloading('contributor', { category: 'FREE', uploadSpeed: 2 * MiB, downloadSpeed: 50 * MiB });
    let r;
    for (let i = 0; i < 4; i++) r = h.step([{ ...t, uploaded: t.uploaded + i * 40 * MiB,
        downloaded: t.downloaded + i * 1000 * MiB }], { data: { queuedIO: 200, uploadSpeed: 10 * MiB } });
    assert.equal(r.latest.candidateCount, 0);
    assert.ok(r.latest.watchList.downloading[0].blockers.includes('active-upload'));
});

test('high IO alone does not delete downloads with acceptable upload return', () => {
    const h = harness({ ...quick, diskType: 'HDD', uploadMbps: 10000, io: { hddQueueOnlySeconds: 40 } });
    const t = downloading('productive', { category: 'FREE', uploadSpeed: 2 * MiB, downloadSpeed: 5 * MiB });
    let r;
    for (let i = 0; i < 4; i++) r = h.step([{ ...t, uploaded: t.uploaded + i * 40 * MiB,
        downloaded: t.downloaded + i * 100 * MiB }], { data: { queuedIO: 200 } });
    assert.equal(r.latest.ioPressure, true);
    assert.equal(r.latest.candidateCount, 0);
    assert.ok(r.latest.watchList.downloading[0].blockers.includes('acceptable-io-return'));
});

test('window includes low-value reasons while latest snapshot can be productive', () => {
    const h = harness({ ...quick, logging: { intervalSeconds: 60 } });
    h.step([fixture()]);
    h.step([fixture()]);
    h.step([fixture()]);
    h.step([fixture('new-productive', { uploadSpeed: 10 * MiB })]);
    const last = JSON.parse(h.logs[1].split('BUFFER_POLICY ')[1]);
    assert.equal(last.lowValueCount, 0);
    assert.equal(last.window.lowValueOccurrences, 2);
    assert.equal(last.window.lowValueBlockers['no-resource-pressure'], 2);
    assert.equal(last.window.lowValueExamples[0].hash, 'seed');
    assert.equal(last.telemetryVersion, 10);
});

// 用户报告：FREE|FROG 持续下载105MiB/s、上传300KiB/s，不能一直排在闲置小种之后。
function blackCarRun(overrides = {}, changes = {}, rounds = 8, data = {}) {
    const h = harness(overrides);
    let r;
    const t = downloading('black-car', { name: 'Did.Someone.Happen.to.Mention.Me.2026',
        category: 'FREE|FROG', size: 200 * GiB, uploadSpeed: 300 * 1024,
        downloadSpeed: 105 * MiB, seeder: 3, totalSeeder: 10, ...changes });
    for (let i = 0; i < rounds; i++) {
        const completed = 10 * GiB + i * 20 * t.downloadSpeed;
        r = h.step([{ ...t, completed, progress: completed / t.size,
            downloaded: t.downloaded + i * 20 * t.downloadSpeed,
            uploaded: t.uploaded + i * 20 * t.uploadSpeed }],
        { data: { downloadSpeed: 110 * MiB, uploadSpeed: 30 * MiB, ...data } });
    }
    return { h, r, t };
}

test('reported FREE FROG high-competition download becomes a black-car candidate without disk or IO pressure', () => {
    const { r } = blackCarRun();
    assert.deepEqual(candidateHashes(r), ['black-car']);
    assert.equal(r.state.decision[0].reason, 'competitive-black-car');
});

test('confirmed black car precedes an idle small completed seed when space is tight', () => {
    const { h, t } = blackCarRun({ maxDelete: 1 });
    const completed = 10 * GiB + 8 * 20 * t.downloadSpeed;
    const r = h.step([fixture('idle-small', { size: GiB, completed: GiB }),
        { ...t, completed, progress: completed / t.size,
            downloaded: t.downloaded + 8 * 20 * t.downloadSpeed,
            uploaded: t.uploaded + 8 * 20 * t.uploadSpeed }],
    { data: { freeSpaceOnDisk: 15 * GiB, downloadSpeed: 110 * MiB, uploadSpeed: 30 * MiB } });
    assert.deepEqual(candidateHashes(r), ['black-car']);
});

test('black-car detection does not exempt paid or FREE categories', () => {
    for (const category of ['FREE|FROG', 'FROG']) {
        const { r } = blackCarRun({}, { category });
        assert.equal(r.state.decision[0].reason, 'competitive-black-car');
    }
});

test('many seeders without poor transfer return or heavy download does not establish a black car', () => {
    for (const changes of [{ uploadSpeed: 20 * MiB }, { downloadSpeed: 5 * MiB }]) {
        const { r } = blackCarRun({}, changes);
        assert.equal(r.latest.blackCarSuspects, 0);
        assert.equal(r.latest.candidateCount, 0);
    }
});

test('known sole seeder is not classified as competitive and missing peer evidence uses a longer fallback', () => {
    const single = blackCarRun({}, { seeder: 1, totalSeeder: 1 }, 12).r;
    assert.equal(single.latest.blackCarQualifiedCount, 0);
    assert.equal(single.state.decision[0].reason, 'bandwidth-low-return');
    const early = blackCarRun({}, { seeder: undefined, totalSeeder: undefined }).r;
    assert.equal(early.latest.blackCarSuspects, 1);
    assert.equal(early.latest.candidateCount, 0);
    const late = blackCarRun({}, { seeder: undefined, totalSeeder: undefined }, 12).r;
    assert.equal(late.state.decision[0].blackCar.competitionSource, 'unknown-competition');
    const disabled = blackCarRun({ blackCar: { allowUnknownCompetition: false } },
        { seeder: undefined, totalSeeder: undefined }, 12).r;
    assert.equal(disabled.latest.blackCarQualifiedCount, 0);
    assert.equal(disabled.state.decision[0].reason, 'bandwidth-low-return');
});

test('swarm evidence and originProp connected peers are usable without treating negatives as valid peers', () => {
    const swarm = blackCarRun({}, { seeder: 1, totalSeeder: 6 }).r;
    assert.equal(swarm.state.decision[0].blackCar.competitionSource, 'swarm-seeders');
    const origin = blackCarRun({}, { seeder: undefined, totalSeeder: -1,
        originProp: { num_seeds: 3, num_complete: -1 } }).r;
    assert.equal(origin.state.decision[0].blackCar.competitionSource, 'connected-seeders');
});

test('black-car evidence needs sustained fresh samples, not duplicate snapshots or long gaps', () => {
    const early = blackCarRun({}, {}, 4);
    assert.equal(early.r.latest.candidateCount, 0);
    const { h, r, t } = early;
    const same = h.step(r.maindata.torrents, { advance: 120, data: r.maindata });
    assert.equal(same.state.stats.get('black-car').blackSeconds, 60);
    const afterGap = h.step([{ ...t, downloaded: t.downloaded + 30 * GiB }],
        { advance: 120, data: { downloadSpeed: 110 * MiB } });
    assert.equal(afterGap.state.stats.get('black-car').blackSeconds, 0);
    assert.equal(afterGap.latest.candidateCount, 0);
});

test('black cars still respect keep and skip-car protection and report why blocked', () => {
    for (const changes of [{ category: 'FREE|keep' }, { tracker: 'tracker.torrentleech.org' }]) {
        const { r } = blackCarRun({}, changes);
        assert.equal(r.latest.blackCarQualifiedCount, 1);
        assert.equal(r.latest.blackCarEligibleCount, 0);
        assert.equal(r.latest.candidateCount, 0);
        assert.ok(r.latest.blackCarWatch[0].blockers.length > 0);
    }
});

test('material upload contribution protects a confirmed black car while a low absolute contribution does not', () => {
    const lowShare = blackCarRun({}, { uploadSpeed: 2 * MiB }, 8, { uploadSpeed: 100 * MiB }).r;
    assert.equal(lowShare.latest.candidateCount, 1);
    const highShare = blackCarRun({}, { uploadSpeed: 2 * MiB }, 8, { uploadSpeed: 10 * MiB }).r;
    assert.equal(highShare.latest.candidateCount, 0);
    assert.ok(highShare.latest.blackCarWatch[0].blockers.includes('active-upload'));
});

test('nearly finished black car gets bounded finish grace, but critical space can still reclaim it', () => {
    const size = 10 * GiB + 7 * 20 * 105 * MiB + GiB;
    const { r } = blackCarRun({}, { size });
    assert.equal(r.latest.blackCarQualifiedCount, 1);
    assert.equal(r.latest.candidateCount, 0);
    assert.ok(r.latest.blackCarWatch[0].blockers.includes('finishing-soon'));
    const emergency = blackCarRun({}, { size }, 8, { freeSpaceOnDisk: GiB }).r;
    assert.equal(emergency.state.decision[0].reason, 'space-critical');
});

test('recovered upload resets black-car qualification immediately, even if EMA still lags', () => {
    const { h, t } = blackCarRun();
    const r = h.step([{ ...t, uploaded: t.uploaded + 100 * MiB,
        downloaded: t.downloaded + 30 * GiB, uploadSpeed: 30 * MiB }],
    { data: { downloadSpeed: 110 * MiB, uploadSpeed: 100 * MiB } });
    assert.equal(r.latest.blackCarQualifiedCount, 0);
    assert.equal(r.latest.candidateCount, 0);
});

test('black-car statistics expose qualified, blocked, and bandwidth/write relief independently', () => {
    const { r, h } = blackCarRun({ logging: { intervalSeconds: 0 } });
    const event = JSON.parse(h.logs[h.logs.length - 1].split('BUFFER_POLICY ')[1]);
    assert.equal(event.window.blackCarSuspectOccurrences, 1);
    assert.equal(event.window.blackCarQualifiedOccurrences, 1);
    assert.equal(event.window.blackCarEligibleOccurrences, 1);
    assert.equal(event.window.blackCarExamples.length, 1);
    assert.equal(r.state.decision[0].bandwidthReliefBps, 105 * MiB);
    assert.ok(r.state.decision[0].blackCar.futureWriteAvoidedBytes > 0);
});

test('black-car feature can be disabled and a high-capacity HDD can use observed download dominance', () => {
    assert.equal(blackCarRun({ blackCar: { enabled: false } }).r.latest.candidateCount, 0);
    const { r } = blackCarRun({ downloadMbps: 10000, uploadMbps: 10000, diskType: 'HDD' });
    assert.equal(r.latest.candidateCount, 1);
    assert.ok(r.latest.blackCarWatch[0].capacityShare < .2);
    assert.ok(r.latest.blackCarWatch[0].downloadShare > .5);
});

test('competitive black-car ratios use descending 100/50 MiB speed tiers for FREE and paid tasks', () => {
    for (const category of ['FREE|XHB', 'XHB']) {
        for (const [speed, limit] of [[105, .10], [100, .10], [99, .12], [50, .12], [49, .15], [25, .15]]) {
            const below = blackCarRun({}, { category, downloadSpeed: speed * MiB,
                uploadSpeed: speed * MiB * (limit - .005) }, 8, { uploadSpeed: 100 * MiB }).r;
            assert.equal(below.latest.blackCarWatch[0].ratioLimit, limit);
            assert.equal(below.latest.blackCarQualifiedCount, 1);
            assert.equal(below.state.decision[0].reason, 'competitive-black-car');
            const above = blackCarRun({}, { category, downloadSpeed: speed * MiB,
                uploadSpeed: speed * MiB * (limit + .005) }).r;
            assert.equal(above.latest.blackCarSuspects, 0);
        }
    }
});

test('strong connected competition qualifies after 60 continuous seconds, normal competition after 90', () => {
    const fastEarly = blackCarRun({}, { seeder: 4 }, 3).r;
    assert.equal(fastEarly.latest.blackCarQualifiedCount, 0);
    const fast = blackCarRun({}, { seeder: 4, uploadSpeed: 7 * MiB }, 4,
        { uploadSpeed: 100 * MiB }).r;
    assert.equal(fast.state.decision[0].blackCar.confirmationPath, 'fast-connected');
    assert.equal(fast.state.decision[0].blackCar.requiredSeconds, 60);
    assert.equal(fast.state.decision[0].blackCar.fastSustainedSeconds, 60);
    assert.equal(blackCarRun({}, { seeder: 3 }, 4).r.latest.blackCarQualifiedCount, 0);
    assert.equal(blackCarRun({}, { seeder: 3 }, 6).r.latest.blackCarQualifiedCount, 1);
    assert.equal(blackCarRun({}, { seeder: 1, totalSeeder: 100 }, 4).r.latest.blackCarQualifiedCount, 0);
    assert.equal(blackCarRun({}, { seeder: 20, downloadSpeed: 25 * MiB }, 4).r.latest.blackCarQualifiedCount, 0);
});

test('a late increase in connected peers cannot borrow the normal evidence clock for fast confirmation', () => {
    const { h, t } = blackCarRun({}, { seeder: 3 }, 3);
    let r;
    for (let i = 3; i <= 4; i++) {
        r = h.step([{ ...t, seeder: 4, downloaded: t.downloaded + i * 20 * t.downloadSpeed,
            uploaded: t.uploaded + i * 20 * t.uploadSpeed }],
        { data: { downloadSpeed: 110 * MiB, uploadSpeed: 30 * MiB } });
        assert.equal(r.latest.blackCarQualifiedCount, 0);
    }
    assert.equal(r.state.stats.get(t.hash).blackSeconds, 80);
    assert.equal(r.state.stats.get(t.hash).fastBlackSeconds, 20);
});

test('Birdman-sized fast download is eligible while still several GiB from completion', () => {
    const h = harness({}, 'delete');
    const t = downloading('birdman', { category: 'FREE|XHB', size: 13.6 * GiB,
        addedTime: h.time, downloadSpeed: 90 * MiB, uploadSpeed: 10 * 1024, seeder: 4, totalSeeder: 8 });
    let r;
    for (let i = 0; i <= 3; i++) {
        const completed = i * 20 * t.downloadSpeed;
        r = h.step([{ ...t, completed, progress: completed / t.size, downloaded: completed,
            uploaded: i * 20 * t.uploadSpeed }],
        { data: { downloadSpeed: 100 * MiB, uploadSpeed: 30 * MiB } });
        assert.equal(r.results[0], i === 3);
    }
    assert.equal(r.state.decision[0].blackCar.ratioLimit, .12);
    assert.ok(r.state.decision[0].blackCar.remainingBytes > 8 * GiB);
});

test('fast finish grace requires both at most 1 GiB and at most 15 seconds remaining', () => {
    for (const [remaining, expected] of [[2.31 * GiB, true], [GiB, false]]) {
        const size = 10 * GiB + 3 * 20 * 90 * MiB + remaining;
        const r = blackCarRun({}, { size, seeder: 4, downloadSpeed: 90 * MiB }, 4).r;
        assert.equal(r.latest.blackCarQualifiedCount, 1);
        assert.equal(r.latest.candidateCount > 0, expected);
        assert.equal(r.latest.blackCarWatch[0].finishGraceSeconds, 15);
    }
    const slowFinish = blackCarRun({}, { seeder: 4, downloadSpeed: 50 * MiB,
        size: 10 * GiB + 3 * 20 * 50 * MiB + GiB }, 4, { downloadSpeed: 60 * MiB }).r;
    assert.equal(slowFinish.latest.candidateCount, 1);
});

test('upload recovery resets fast evidence with increasing counters and history intact', () => {
    const { h, t, r: previous } = blackCarRun({}, { seeder: 4 }, 4);
    const last = previous.maindata.torrents[0];
    const r = h.step([{ ...last, uploadSpeed: 20 * MiB,
        downloaded: last.downloaded + 20 * t.downloadSpeed, uploaded: last.uploaded + 20 * 20 * MiB }],
    { data: { downloadSpeed: 110 * MiB, uploadSpeed: 100 * MiB } });
    assert.equal(r.state.stats.get(t.hash).samples, 5);
    assert.equal(r.state.stats.get(t.hash).fastBlackSeconds, 0);
    assert.equal(r.latest.blackCarSuspects, 0);
    assert.equal(r.latest.candidateCount, 0);
});

test('policy runs when the production runtime lacks Array.prototype.at', () => {
    const h = harness({}, 'delete');
    vm.runInContext('delete Array.prototype.at', h.context);
    const r = h.step([fixture('idle')], { data: critical });
    assert.deepEqual(r.results, [true]);
    assert.ok(r.latest);
    assert.ok(!h.logs.some(x => x.includes('"reason":"error"')));
});

test('ratio tiers are configurable and malformed tiers fail closed', () => {
    const custom = blackCarRun({ blackCar: { baseRatios: [{ minDownloadMiB: 0, ratio: .08 }] } },
        { uploadSpeed: 9 * MiB }).r;
    assert.equal(custom.latest.blackCarSuspects, 0);
    for (const baseRatios of [[], null, [{ minDownloadMiB: 50, ratio: .1 }],
        [{ minDownloadMiB: 0, ratio: 0 }], [{ minDownloadMiB: 0, ratio: .5 }, { minDownloadMiB: 10, ratio: .1 }]]) {
        const h = harness({ blackCar: { baseRatios } }, 'delete');
        const r = h.step([fixture('invalid')], { data: critical });
        assert.deepEqual(r.results, [false]);
        assert.ok(h.logs.some(x => x.includes('invalid configuration')));
    }
});

function bandwidthRun(overrides = {}, changes = {}, loads = Array(12).fill(105 * MiB)) {
    const h = harness(overrides);
    const t = downloading('low-return', { category: 'FREE|ZQ', downloadSpeed: 2 * MiB,
        uploadSpeed: 20 * 1024, seeder: 1, totalSeeder: 1, ...changes });
    let r;
    for (let i = 0; i < loads.length; i++) r = h.step([{ ...t,
        completed: t.completed + i * 20 * t.downloadSpeed,
        progress: (t.completed + i * 20 * t.downloadSpeed) / t.size,
        downloaded: t.downloaded + i * 20 * t.downloadSpeed,
        uploaded: t.uploaded + i * 20 * t.uploadSpeed }],
    { data: { downloadSpeed: loads[i], uploadSpeed: 50 * MiB } });
    return { h, t, r };
}

test('FREE slow low-return download can yield its slot under sustained overall download pressure', () => {
    const { r } = bandwidthRun();
    assert.deepEqual(candidateHashes(r), ['low-return']);
    assert.equal(r.state.decision[0].reason, 'bandwidth-low-return');
});

test('slow free low-return downloads are not removed when overall bandwidth is available', () => {
    const { r } = bandwidthRun({}, {}, Array(12).fill(50 * MiB));
    assert.equal(r.latest.bandwidthLowReturnCount, 1);
    assert.equal(r.latest.bandwidthPressure, false);
    assert.equal(r.latest.candidateCount, 0);
});

test('a short burst or cold start between bandwidth hysteresis thresholds is not sustained pressure', () => {
    for (const loads of [[105 * MiB, ...Array(11).fill(50 * MiB)], Array(12).fill(85 * MiB)]) {
        const { r } = bandwidthRun({}, {}, loads);
        assert.equal(r.latest.bandwidthPressure, false);
        assert.equal(r.latest.candidateCount, 0);
    }
});

test('global bandwidth hysteresis avoids repeated toggles and releases when load drops', () => {
    const { h, t, r } = bandwidthRun({}, {}, [105 * MiB, ...Array(11).fill(85 * MiB)]);
    assert.equal(r.latest.bandwidthPressure, true);
    assert.equal(r.state.decision[0].reason, 'bandwidth-low-return');
    const next = h.step([{ ...t, downloaded: t.downloaded + 12 * 20 * t.downloadSpeed,
        uploaded: t.uploaded + 12 * 20 * t.uploadSpeed }], { data: { downloadSpeed: 60 * MiB } });
    assert.equal(next.latest.bandwidthPressure, false);
    assert.equal(next.latest.candidateCount, 0);
});

test('bandwidth competition retains startup grace and requires sustained low return', () => {
    const { r } = bandwidthRun({}, { addedTime: 1800000000 }, Array(6).fill(105 * MiB));
    assert.equal(r.latest.bandwidthPressure, true);
    assert.equal(r.latest.candidateCount, 0);
    assert.ok(r.latest.bandwidthWatch[0].blockers.includes('bandwidth-return-observing'));
});

test('long gaps reset both global pressure and low-return duration', () => {
    const { h, t } = bandwidthRun();
    const r = h.step([{ ...t, downloaded: t.downloaded + 1000 * MiB }],
        { advance: 120, data: { downloadSpeed: 105 * MiB } });
    assert.equal(r.latest.bandwidthPressureSeconds, 0);
    assert.equal(r.state.stats.get(t.hash).bandwidthLowSeconds, 0);
    assert.equal(r.latest.candidateCount, 0);
});

test('ordinary and free downloads share bandwidth opportunity-cost checks without requiring multiple seeders', () => {
    for (const category of ['FREE|ZQ', 'FREE|Ying', 'PAID']) {
        const { r } = bandwidthRun({ benefit: { paidLossEnabled: false } }, { category });
        assert.equal(r.state.decision[0].reason, 'bandwidth-low-return');
        assert.equal(r.latest.blackCarQualifiedCount, 0);
    }
});

test('bandwidth-low-return honors keep and skip-car hard protections', () => {
    for (const changes of [{ category: 'FREE|keep' }, { tracker: 'tracker.torrentleech.org' }]) {
        const { r } = bandwidthRun({}, changes);
        assert.equal(r.latest.bandwidthQualifiedCount, 1);
        assert.equal(r.latest.bandwidthEligibleCount, 0);
        assert.equal(r.latest.candidateCount, 0);
    }
});

test('large current upload contributors remain protected under global bandwidth pressure', () => {
    const { h, t, r } = bandwidthRun({}, { uploadSpeed: 2 * MiB, downloadSpeed: 30 * MiB });
    assert.equal(r.state.decision[0].reason, 'bandwidth-low-return');
    const protectedResult = h.step([{ ...t, uploaded: t.uploaded + 12 * 20 * t.uploadSpeed,
        downloaded: t.downloaded + 12 * 20 * t.downloadSpeed }],
    { data: { downloadSpeed: 105 * MiB, uploadSpeed: 10 * MiB } });
    assert.equal(protectedResult.latest.candidateCount, 0);
    assert.ok(protectedResult.latest.bandwidthWatch[0].blockers.includes('active-upload'));
});

test('near completion and recovered upload avoid bandwidth-low-return deletion', () => {
    const size = 10 * GiB + 11 * 20 * 2 * MiB + 20 * MiB;
    const near = bandwidthRun({}, { size }).r;
    assert.equal(near.latest.bandwidthQualifiedCount, 1);
    assert.equal(near.latest.candidateCount, 0);
    assert.ok(near.latest.bandwidthWatch[0].blockers.includes('finishing-soon'));
    const recovered = bandwidthRun({}, { uploadSpeed: MiB }).r;
    assert.equal(recovered.latest.bandwidthLowReturnCount, 0);
    assert.equal(recovered.latest.candidateCount, 0);
});

test('critical space recovery is not preempted by a slow bandwidth-low-return download', () => {
    const { h, t } = bandwidthRun({ maxDelete: 1 });
    // The idle seed must have an observed baseline; a just-discovered task is a soft-risk fallback.
    const idle = fixture('idle-large', { size: 50 * GiB, completed: 50 * GiB, uploaded: 0 });
    let r;
    for (let i = 12; i <= 15; i++) r = h.step([{ ...idle },
        { ...t, uploaded: t.uploaded + i * 20 * t.uploadSpeed,
            downloaded: t.downloaded + i * 20 * t.downloadSpeed }],
    { data: { freeSpaceOnDisk: i === 15 ? GiB : 1000 * GiB, downloadSpeed: 105 * MiB } });
    assert.deepEqual(candidateHashes(r), ['idle-large']);
    assert.equal(r.state.decision[0].reason, 'space-critical');
});

test('bandwidth pressure statistics are independent of competitive black-car counts and can be disabled', () => {
    const { r, h } = bandwidthRun({ logging: { intervalSeconds: 0 } });
    const event = JSON.parse(h.logs[h.logs.length - 1].split('BUFFER_POLICY ')[1]);
    assert.equal(event.window.bandwidthPressureEvaluations, 1);
    assert.equal(event.window.bandwidthQualifiedOccurrences, 1);
    assert.equal(event.window.bandwidthEligibleOccurrences, 1);
    assert.equal(event.window.blackCarQualifiedOccurrences, 0);
    assert.equal(r.state.decision[0].bandwidthReliefBps, 2 * MiB);
    const disabled = bandwidthRun({ bandwidthCompetition: { enabled: false } }).r;
    assert.equal(disabled.latest.candidateCount, 0);
});

const emergencyDisk = { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 };
const sizedSeed = (hash, gib, up = 0, extra = {}) => fixture(hash, {
    category: 'FREE', size: gib * GiB, completed: gib * GiB, uploadSpeed: up, ...extra
});
function emergencyRun(torrents, overrides = {}, data = {}) {
    const h = harness({ ...quick, maxDelete: 1, ...overrides,
        observation: { ...quick.observation, ...overrides.observation },
        disk: { ...emergencyDisk, ...overrides.disk } });
    let r;
    for (let i = 0; i < 2; i++) r = h.step(torrents.map(t => ({ ...t,
        uploaded: t.uploaded + i * 20 * t.uploadSpeed,
        downloaded: t.downloaded + i * 20 * t.downloadSpeed })),
    { data: { freeSpaceOnDisk: 30 * GiB, uploadSpeed: 100 * MiB, ...data } });
    return { h, r };
}

test('emergency reclaim fixes the tiny-zero-value versus 17.66 GiB cold-seed regression', () => {
    const { r } = emergencyRun([sizedSeed('tiny', .0006), sizedSeed('large', 17.66, 25 * 1024)]);
    assert.deepEqual(candidateHashes(r), ['large']);
    const c = r.state.decision[0];
    assert.equal(c.reason, 'space-critical');
    assert.equal(c.emergency.tier, 'cold-completed');
    assert.ok(c.value > 0); // legacy ranking selected the zero-value tiny task instead
    assert.equal(r.latest.emergencyReclaim.eligibleByTier['cold-completed'], 2);
});

test('normal low-space ranking remains identical and emergency ranking can be disabled', () => {
    const torrents = [sizedSeed('tiny', .0006), sizedSeed('large', 17.66, 25 * 1024)];
    for (const { r } of [emergencyRun(torrents, {}, { freeSpaceOnDisk: 45 * GiB }),
        emergencyRun(torrents, { emergencyReclaim: { enabled: false } })]) {
        assert.deepEqual(candidateHashes(r), ['tiny']);
        assert.equal(r.latest.emergencyReclaim.active, false);
        assert.equal(r.state.decision[0].emergency, undefined);
    }
});

test('cold completed seeds precede significant upload, fresh seeds and unfinished downloads', () => {
    const { r } = emergencyRun([
        sizedSeed('active', 100, 3 * MiB),
        sizedSeed('fresh', 80, 0, { completedTime: 1800000000 }),
        downloading('unfinished', { category: 'FREE', completed: 50 * GiB, progress: .5 }),
        sizedSeed('cold', .25)
    ]);
    assert.deepEqual(candidateHashes(r), ['cold']);
    assert.equal(r.latest.emergencyReclaim.eligibleByTier['soft-protected-fallback'], 2);
    assert.equal(r.latest.emergencyReclaim.eligibleByTier['other-reclaimable'], 1);
});

test('quiet completed seeds are ahead of ordinary unfinished tasks in emergency space', () => {
    const { r } = emergencyRun([sizedSeed('quiet', 2, 256 * 1024),
        downloading('unfinished', { category: 'FREE', completed: 70 * GiB, progress: .7 })]);
    assert.deepEqual(candidateHashes(r), ['quiet']);
    assert.equal(r.state.decision[0].emergency.tier, 'quiet-completed');
});

test('soft-protected tasks remain an explicit last-resort fallback, not a new hard block', () => {
    const { r } = emergencyRun([sizedSeed('active-only', 80, 3 * MiB)]);
    assert.deepEqual(candidateHashes(r), ['active-only']);
    assert.equal(r.state.decision[0].emergency.tier, 'soft-protected-fallback');
    assert.ok(r.state.decision[0].emergency.softReasons.includes('active-upload'));
});

test('only tiny reclaimable tasks are still eligible and zero-byte targets are excluded', () => {
    const { r } = emergencyRun([sizedSeed('tiny', .0006),
        downloading('zero', { category: 'FREE', completed: 0, progress: 0 })]);
    assert.deepEqual(candidateHashes(r), ['tiny']);
    assert.equal(r.latest.eligible, 1);
});

test('reclaim credit is capped at the target so oversized seeds get no excess reward', () => {
    const { r } = emergencyRun([sizedSeed('oversized', 200, 110 * 1024),
        sizedSeed('enough', 32, 100 * 1024)]);
    assert.deepEqual(candidateHashes(r), ['enough']);
    assert.equal(r.state.decision[0].emergency.usefulReclaimBytes, 30 * GiB);
    assert.equal(r.state.decision[0].emergency.targetPerSlotBytes, 30 * GiB);
});

test('unfinished task ranking uses completed bytes instead of full torrent size', () => {
    const { r } = emergencyRun([
        downloading('huge-but-empty', { category: 'FREE', size: 200 * GiB, completed: .1 * GiB, progress: .0005 }),
        downloading('more-reclaim', { category: 'FREE', size: 30 * GiB, completed: 10 * GiB, progress: 1 / 3 })
    ]);
    assert.deepEqual(candidateHashes(r), ['more-reclaim']);
    assert.equal(r.state.decision[0].emergency.usefulReclaimBytes, 10 * GiB);
});

test('near-completion downloads are a last-resort tier rather than being promoted by size', () => {
    const { r } = emergencyRun([
        downloading('near', { category: 'FREE', size: 70 * GiB, completed: 69.9 * GiB,
            progress: 69.9 / 70, downloadSpeed: 10 * MiB }),
        downloading('ordinary', { category: 'FREE', completed: 10 * GiB })
    ]);
    assert.deepEqual(candidateHashes(r), ['ordinary']);
    assert.equal(r.latest.emergencyReclaim.eligibleByTier['soft-protected-fallback'], 1);
});

test('instant upload recovery changes the emergency tier without waiting for EMA', () => {
    const { h, r: before } = emergencyRun([sizedSeed('large', 50), sizedSeed('small', 2)]);
    assert.deepEqual(candidateHashes(before), ['large']);
    const r = h.step(before.maindata.torrents.map(t => ({ ...t,
        uploadSpeed: t.hash === 'large' ? 10 * MiB : 0 })),
    { data: { freeSpaceOnDisk: 30 * GiB, uploadSpeed: 100 * MiB } });
    assert.deepEqual(candidateHashes(r), ['small']);
    assert.equal(r.state.stats.get('large').shortUp, 0);
    assert.equal(r.latest.emergencyReclaim.eligibleByTier['soft-protected-fallback'], 1);
});

test('emergency ranking never bypasses hard category, tracker, skip-car or unsafe-state protections', () => {
    const { r } = emergencyRun([
        sizedSeed('keep', 1000, 0, { category: 'keep' }),
        sizedSeed('tracker', 1000, 0, { tracker: 'none.exists' }),
        sizedSeed('requirement', 1000, 0, { category: 'FREE|26H' }),
        sizedSeed('checking', 1000, 0, { state: 'checkingUP' }),
        downloading('skip', { tracker: 'tracker.torrentleech.org', completed: 99 * GiB, progress: .99 }),
        sizedSeed('eligible', .1)
    ]);
    assert.deepEqual(candidateHashes(r), ['eligible']);
    assert.equal(r.latest.hardProtected, 5);
});

test('emergency top-k remains bounded and stops after enough space is selected', () => {
    const { r } = emergencyRun([sizedSeed('a', 16, 10 * 1024), sizedSeed('b', 20, 20 * 1024),
        sizedSeed('expensive', 100, 120 * 1024)], { maxDelete: 2 });
    assert.deepEqual(candidateHashes(r), ['a', 'b']);
    assert.equal(r.latest.emergencyReclaim.targetPerSlotGiB, 15);
    assert.equal(r.latest.reclaimGiB, 36);
    const enough = emergencyRun([sizedSeed('a', 40), sizedSeed('b', 50)], { maxDelete: 2 }).r;
    assert.equal(enough.latest.candidateCount, 1);
});

test('emergency ranking is deterministic across input order and supports zero deletion limits', () => {
    const torrents = [sizedSeed('tiny', .01), sizedSeed('b', 20), sizedSeed('a', 20)];
    assert.deepEqual(candidateHashes(emergencyRun(torrents).r), ['a']);
    assert.deepEqual(candidateHashes(emergencyRun([...torrents].reverse()).r), ['a']);
    const zero = emergencyRun(torrents, { maxDelete: 0 }).r;
    assert.equal(zero.latest.candidateCount, 0);
});

test('emergency fallback on a cold start stays bounded and respects duplicate snapshots and cooldown', () => {
    const h = harness({ maxDelete: 1, disk: { ...emergencyDisk, cooldownSeconds: 30 } }, 'delete');
    const torrents = [sizedSeed('a', 40), sizedSeed('b', 1)];
    const first = h.step(torrents, { data: critical });
    assert.deepEqual(first.results, [true, false]);
    assert.equal(first.state.decision[0].emergency.tier, 'soft-protected-fallback');
    assert.deepEqual(h.step(torrents, { data: critical }).results, [false, false]);
    assert.equal(first.state.generation, 1);
    assert.deepEqual(h.step(torrents.map(t => ({ ...t })), { data: critical }).results, [true, false]);
});

test('emergency summary, period counts and execution events identify the selected tier and target', () => {
    const h = harness({ maxDelete: 1 }, 'delete');
    h.step([sizedSeed('a', 40)], { data: critical });
    const summary = JSON.parse(h.logs.find(x => x.startsWith('BUFFER_POLICY ')).split('BUFFER_POLICY ')[1]);
    const event = JSON.parse(h.logs.find(x => x.startsWith('BUFFER_POLICY_EVENT ')).split('BUFFER_POLICY_EVENT ')[1]);
    assert.equal(summary.telemetryVersion, 10);
    assert.equal(summary.window.emergencyRankingEvaluations, 1);
    assert.equal(summary.window.emergencyCandidateTiers['soft-protected-fallback'], 1);
    assert.equal(event.emergencyReclaim.active, true);
    assert.equal(event.targetGiB, 29);
    assert.equal(event.candidate.emergency.targetPerSlotBytes, 29 * GiB);
});

test('malformed emergency enable flag fails closed and old Node array APIs remain sufficient', () => {
    const invalid = harness({ emergencyReclaim: { enabled: 'yes' } }, 'delete');
    assert.deepEqual(invalid.step([fixture()], { data: critical }).results, [false]);
    assert.ok(invalid.logs.some(x => x.includes('invalid configuration')));
    const h = harness({ maxDelete: 1 }, 'delete');
    vm.runInContext('delete Array.prototype.at; delete Object.hasOwn', h.context);
    assert.deepEqual(h.step([sizedSeed('large', 40), sizedSeed('small', .001)], { data: critical }).results, [true, false]);
});

test('critical reclaim ranking supersedes black-car priority only in emergency space', () => {
    const h = harness({ maxDelete: 1, disk: emergencyDisk });
    const cold = sizedSeed('cold', 20, 1024);
    const black = downloading('black', { category: 'FREE', size: 200 * GiB,
        downloadSpeed: 90 * MiB, uploadSpeed: 10 * 1024, seeder: 4, totalSeeder: 10 });
    let r;
    for (let i = 0; i < 7; i++) r = h.step([cold, black].map(t => ({ ...t,
        downloaded: t.downloaded + i * 20 * t.downloadSpeed,
        uploaded: t.uploaded + i * 20 * t.uploadSpeed })),
    { data: { freeSpaceOnDisk: i === 6 ? 30 * GiB : 45 * GiB,
        downloadSpeed: 100 * MiB, uploadSpeed: 30 * MiB } });
    assert.equal(r.latest.blackCarEligibleCount, 1);
    assert.deepEqual(candidateHashes(r), ['cold']);
    const normal = h.step([cold, { ...black, downloaded: black.downloaded + 7 * 20 * black.downloadSpeed,
        uploaded: black.uploaded + 7 * 20 * black.uploadSpeed }],
    { data: { freeSpaceOnDisk: 45 * GiB, downloadSpeed: 100 * MiB, uploadSpeed: 30 * MiB } });
    assert.deepEqual(candidateHashes(normal), ['black']);
    assert.equal(normal.state.decision[0].reason, 'competitive-black-car');
});
