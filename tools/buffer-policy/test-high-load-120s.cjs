const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const path = require('node:path');
const { harness, fixture, merge, render } = require('./policy-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const base = { maxDelete: 1, executionGuard: { enabled: true }, highLoadLowReturn: { enabled: true },
    blackCar: { enabled: false }, bandwidthCompetition: { enabled: false }, logging: { intervalSeconds: 0 } };
function trace(patch = {}, extra = {}, mode = 'observe') {
    const h = harness(merge(base, patch), mode);
    let t = fixture('cola', { name: 'high-load-fixture', category: 'FREE|cola', tracker: 'tracker.example.test',
        size: 200 * GiB, completed: 10 * GiB, progress: .05, downloaded: 10 * GiB,
        state: 'downloading', completedTime: 0, seeder: 1, totalSeeder: 1,
        uploadSpeed: .2 * MiB, downloadSpeed: 100 * MiB, ...extra });
    function step(seconds = 20, change = {}, options = {}) {
        const up = change.uploadSpeed === undefined ? t.uploadSpeed : change.uploadSpeed;
        const down = change.downloadSpeed === undefined ? t.downloadSpeed : change.downloadSpeed;
        t = { ...t, uploaded: t.uploaded + Math.max(0, up || 0) * seconds,
            downloaded: t.downloaded + Math.max(0, down || 0) * seconds, ...change };
        return h.step([t], { advance: seconds, timestamp: 'now',
            data: { uploadSpeed: 100 * MiB, downloadSpeed: 120 * MiB }, ...options });
    }
    const first = step(0);
    return { h, step, first, get t() { return t; } };
}
function run(x, count = 6, seconds = 20, change = {}, options = {}) {
    let r; for (let i = 0; i < count; i++) r = x.step(seconds, change, options); return r;
}
const info = r => r.latest.bandwidthWatch.find(x => x.hash === 'cola');
const events = h => h.logs.filter(s => s.startsWith('BUFFER_POLICY_EVENT ')).map(s => JSON.parse(s.slice(20)));

test('single seeder high load confirms at 120 valid seconds without global pressure, disk pressure or IO', () => {
    const x = trace({}, {}, 'delete');
    assert.equal(x.first.state.stats.get('cola').highLoadSeconds, 0);
    for (let i = 1; i <= 5; i++) {
        const r = x.step(); assert.equal(r.results[0], false); assert.equal(info(r).sustainedSeconds, i * 20);
    }
    const r = x.step(); assert.equal(r.results[0], true);
    assert.equal(r.latest.bandwidthPressure, false); assert.equal(r.latest.spacePressure, false);
    assert.equal(info(r).confirmationPath, 'high-load-120s'); assert.equal(info(r).requiredSeconds, 120);
    assert.equal(r.state.decision[0].reason, 'bandwidth-low-return'); assert.equal(r.state.decision[0].blackCar, null);
    assert.equal(events(x.h)[0].candidate.bandwidthCompetition.highLoad.qualified, true);
});

test('new task needs 120 seconds, not an additional ordinary 180-second download grace', () => {
    const x = trace({}, { addedTime: 1800000000 }, 'delete');
    assert.equal(run(x).results[0], true);
    assert.equal(x.h.time - x.t.addedTime, 120);
});

test('FREE, paid and missing seeder information use identical independent high-load evidence', () => {
    for (const category of ['FREE|cola', 'cola']) for (const seeder of [1, undefined]) {
        const x = trace({}, { category, seeder, totalSeeder: seeder });
        const r = run(x); assert.equal(info(r).qualified, true); assert.equal(info(r).confirmationPath, 'high-load-120s');
    }
});

test('old high upload EMA does not add another waiting period or stale active-upload protection', () => {
    const x = trace({}, { uploadSpeed: 30 * MiB }, 'delete');
    run(x, 15); assert.equal(x.h.context.global._vertexBufferV4.contexts.get('test-client:test-rule').decision.length, 0);
    let r; for (let i = 0; i < 6; i++) r = x.step(20, { uploadSpeed: .2 * MiB });
    assert.ok(r.state.stats.get('cola').shortUp > 10 * MiB);
    assert.equal(r.results[0], true); assert.ok(!info(r).blockers.includes('active-upload'));
});

test('interval upload counters and current upload must both show poor return', () => {
    const x = trace(); run(x, 5);
    let r = x.step(20, { uploaded: x.t.uploaded + 20 * MiB * 20 });
    assert.equal(r.state.stats.get('cola').highLoadSeconds, 0); assert.equal(r.state.decision.length, 0);
    r = x.step(20, { uploadSpeed: 10 * MiB, uploaded: x.t.uploaded });
    assert.equal(r.state.stats.get('cola').highLoadSeconds, 0);
});

test('reported download peak without counter-backed traffic cannot accumulate evidence', () => {
    const x = trace();
    for (let i = 0; i < 10; i++) {
        const r = x.step(20, { downloaded: x.t.downloaded });
        assert.equal(r.state.stats.get('cola').highLoadSeconds, 0); assert.equal(r.state.decision.length, 0);
    }
});

test('download minimum, occupancy and strict 3 percent ratio boundaries are respected', () => {
    for (const [patch, extra, options] of [
        [{}, { downloadSpeed: 49 * MiB }, {}],
        [{ downloadMbps: 10000 }, { downloadSpeed: 60 * MiB }, { data: { downloadSpeed: 200 * MiB } }],
        [{}, { uploadSpeed: 3 * MiB }, {}]
    ]) {
        const r = run(trace(patch, extra), 10, 20, {}, options); assert.equal(r.state.decision.length, 0);
        assert.equal(r.state.stats.get('cola').highLoadSeconds, 0);
    }
    assert.equal(info(run(trace({ downloadMbps: 10000 }, { downloadSpeed: 50 * MiB }), 6, 20, {},
        { data: { downloadSpeed: 100 * MiB, uploadSpeed: 100 * MiB } })).qualified, true);
});

test('instant recovery or download drop clears evidence, and recovery cannot borrow old time', () => {
    for (const change of [{ uploadSpeed: 10 * MiB }, { downloadSpeed: 0 }, { downloadSpeed: 49 * MiB }]) {
        const x = trace(); run(x, 5); const r = x.step(20, change);
        assert.equal(r.state.stats.get('cola').highLoadSeconds, 0);
        assert.equal(run(x, 5, 20, { uploadSpeed: .2 * MiB, downloadSpeed: 100 * MiB }).state.decision.length, 0);
        assert.equal(info(x.step()).qualified, true);
    }
});

test('a materially useful uploader remains protected even below the 3 percent ratio', () => {
    const x = trace({}, { uploadSpeed: 2 * MiB }, 'delete');
    const r = run(x, 6, 20, {}, { data: { uploadSpeed: 10 * MiB, downloadSpeed: 120 * MiB } });
    assert.equal(info(r).qualified, true); assert.equal(r.results[0], false);
    assert.ok(info(r).blockers.includes('active-upload'));
});

test('same snapshot/batch replay cannot increase evidence or duplicate true events', () => {
    const x = trace({}, {}, 'delete'); const r = run(x, 5);
    for (let i = 0; i < 5; i++) x.h.step(r.maindata.torrents, { advance: 0, sameBatch: true, data: r.maindata, timestamp: 'now' });
    assert.equal(r.state.stats.get('cola').highLoadSeconds, 100);
    const final = x.step(); assert.equal(final.results[0], true);
    x.h.policy(final.maindata, final.maindata.torrents[0]); assert.equal(events(x.h).length, 1);
});

test('nonuniform fresh intervals measure elapsed evidence rather than call count', () => {
    for (const intervals of [[20,20,20,20,20,20], [7,13,29,31,40], [60,60]]) {
        const x = trace(); let sum = 0, r;
        for (const seconds of intervals) { sum += seconds; r = x.step(seconds);
            assert.equal(r.state.stats.get('cola').highLoadSeconds, sum);
            assert.equal(r.state.decision.length > 0, sum >= 120);
        }
    }
});

test('a long evidence gap does not credit missing time', () => {
    const x = trace(); run(x, 5); let r = x.step(61);
    assert.equal(r.state.stats.get('cola').highLoadSeconds, 0);
    r = run(x, 5); assert.equal(r.state.decision.length, 0);
    assert.equal(info(x.step()).qualified, true);
});

test('stale, future, unhealthy and missing runtime timestamps do not add evidence', () => {
    for (const kind of ['stale', 'future', 'unhealthy', 'missing']) {
        const x = trace(); run(x, 5);
        const at = x.h.time + 20;
        if (kind === 'missing') delete x.h.context.global.runningClient;
        let options = { timestamp: kind === 'stale' ? at - 21 : kind === 'future' ? at + 1 : undefined };
        if (kind === 'unhealthy') {
            const original = x.h.policy;
            // An unhealthy runtime is injected before direct invocation of the newly constructed snapshot below.
            const r = x.step(20, {}, { timestamp: at - 21 });
            x.h.context.global.runningClient['test-client'].status = false;
            const ts = r.maindata.torrents.map(t => ({ ...t }));
            const md = { ...r.maindata, torrents: ts, deleteRuleExecutionId: 99 };
            x.h.context.global.runningClient['test-client'] = { maindata: md, lastMaindataSuccessTime: at, status: false };
            original(md, ts[0]); assert.equal(r.state.stats.get('cola').highLoadSeconds, 0); continue;
        }
        const r = x.step(20, {}, options); assert.equal(r.state.stats.get('cola').highLoadSeconds, 0, kind);
        assert.equal(r.state.decision.length, 0, kind);
        const next = x.step(); assert.equal(next.state.stats.get('cola').highLoadSeconds, 0, kind);
    }
});

test('counter resets, re-add and FREE reclassification rebuild baseline', () => {
    for (const change of [{ uploaded: 0 }, { downloaded: 0 }, { addedTime: 1800000050 }, { category: 'cola' }]) {
        const x = trace(); run(x, 5); const r = x.step(20, change);
        assert.equal(r.state.stats.get('cola').highLoadSeconds, 0); assert.equal(r.state.decision.length, 0);
        assert.equal(info(run(x)).qualified, true);
    }
});

test('hard protection and unsafe states remain effective', () => {
    for (const extra of [{ category: 'FREE|keep' }, { tracker: 'tracker.torrentleech.org' },
        { tracker: 'none.exists' }, { tracker: '' }, { state: 'checkingDL' }, { state: 'stoppedDL' }, { state: 'queuedDL' }]) {
        const r = run(trace({}, extra, 'delete')); assert.equal(r.results[0], false);
    }
});

test('missing instantaneous rates are unknown, never zero-upload evidence', () => {
    const x = trace(); run(x, 5);
    const r = x.step(20, { uploadSpeed: null }); assert.equal(r.state.stats.get('cola').highLoadSeconds, 0);
    assert.equal(r.state.decision.length, 0);
});

test('near completion retains bounded 4 GiB and 45 second finish protection', () => {
    for (const [remainingGiB, expected] of [[3, false], [5, true]]) {
        const x = trace({}, { size: 200 * GiB, completed: (200 - remainingGiB) * GiB, progress: (200 - remainingGiB) / 200 }, 'delete');
        const r = run(x); assert.equal(info(r).qualified, true); assert.equal(r.results[0], expected);
        assert.equal(info(r).finishSoon, !expected);
    }
});

test('observe mode and maxDelete zero cannot execute a qualified high-load task', () => {
    assert.equal(run(trace()).results[0], false);
    const r = run(trace({ maxDelete: 0 }, {}, 'delete')); assert.equal(info(r).qualified, true); assert.equal(r.results[0], false);
});

test('high-load cached permission rechecks recovery, occupancy, counters and active contribution', () => {
    for (const kind of ['upload', 'download', 'share', 'counters', 'completed', 'active', 'unknown-global']) {
        const x = trace(kind === 'share' ? { downloadMbps: 10000 } : {}, {}, 'delete');
        const r = run(x); assert.equal(r.results[0], true);
        const t = r.maindata.torrents[0];
        if (kind === 'upload') t.uploadSpeed = 10 * MiB;
        if (kind === 'download') t.downloadSpeed = 0;
        if (kind === 'share') r.maindata.downloadSpeed = 400 * MiB;
        if (kind === 'counters') t.uploaded++;
        if (kind === 'completed') t.completed++;
        if (kind === 'unknown-global') r.maindata.uploadSpeed = undefined;
        if (kind === 'active') { t.uploadSpeed = 2 * MiB; r.maindata.uploadSpeed = 10 * MiB; }
        assert.equal(x.h.policy(r.maindata, t), false, kind);
        assert.equal(events(x.h).length, 1);
        assert.ok(!JSON.stringify(r.state.decision).includes('highLoadGuard'));
    }
});

test('high-load action still obeys cooldown and same-generation issuance limit', () => {
    const x = trace({}, {}, 'delete'); const r = run(x);
    assert.equal(r.results[0], true);
    assert.equal(x.step(20).results[0], false); assert.equal(x.step(20).results[0], true);
});

test('feature is disabled by default and enabling without execution guard fails closed', () => {
    const r = run(trace({ highLoadLowReturn: { enabled: false } })); assert.equal(r.state.decision.length, 0);
    assert.equal(render().config.highLoadLowReturn.enabled, false);
    assert.equal(trace({ executionGuard: { enabled: false } }).first.latest.reason, 'error');
});

test('invalid high-load configurations fail closed', () => {
    for (const config of [{ enabled: 'true' }, { minDownloadMiB: 0 }, { minCapacityShare: 0 },
        { minCapacityShare: 1.01 }, { minDownloadShare: 0 }, { minDownloadShare: 2 },
        { maxUploadDownloadRatio: 0 }, { maxUploadDownloadRatio: 2 }, { sustainedSeconds: 0 },
        { maxEvidenceGapSeconds: 0 }, { maxEvidenceGapSeconds: 121 }, { finishGraceGiB: -1 }]) {
        assert.equal(trace({ highLoadLowReturn: config }).first.latest.reason, 'error', JSON.stringify(config));
    }
});

test('global bandwidth pressure dropping out does not reset independent high-load evidence', () => {
    const x = trace({ bandwidthCompetition: { enabled: true } }, { downloadSpeed: 60 * MiB });
    run(x, 3, 20, {}, { data: { downloadSpeed: 120 * MiB, uploadSpeed: 100 * MiB } });
    const r = run(x, 3, 20, {}, { data: { downloadSpeed: 60 * MiB, uploadSpeed: 100 * MiB } });
    assert.equal(r.latest.bandwidthPressure, false); assert.equal(info(r).qualified, true);
    assert.equal(info(r).confirmationPath, 'high-load-120s');
});

test('unknown global upload or download cannot establish high-load evidence', () => {
    for (const field of ['uploadSpeed', 'downloadSpeed']) {
        const x = trace(); run(x, 5);
        const r = x.step(20, {}, { data: { uploadSpeed: 100 * MiB, downloadSpeed: 120 * MiB, [field]: undefined } });
        assert.equal(r.state.stats.get('cola').highLoadSeconds, 0); assert.equal(r.state.decision.length, 0);
    }
});

test('high-load and old competition branches coexist without changing black-car priority', () => {
    const x = trace({ blackCar: { enabled: true }, bandwidthCompetition: { enabled: true } }, {}, 'delete');
    assert.equal(run(x).results[0], true);
    const y = trace({ blackCar: { enabled: true }, bandwidthCompetition: { enabled: true } }, { seeder: 4, totalSeeder: 8 });
    assert.equal(run(y).state.decision[0].reason, 'competitive-black-car');
});

test('multiple high-load tasks still obey the single action limit', () => {
    const h = harness(base, 'delete'); let r;
    for (let i = 0; i <= 6; i++) {
        const ts = ['a', 'b'].map(hash => fixture(hash, { name: hash, category: 'FREE', size: 200 * GiB,
            completed: 10 * GiB, progress: .05, state: 'downloading', completedTime: 0,
            uploadSpeed: .2 * MiB, downloadSpeed: 100 * MiB, uploaded: i * 20 * .2 * MiB,
            downloaded: 10 * GiB + i * 20 * 100 * MiB }));
        r = h.step(ts, { advance: i ? 20 : 0, timestamp: 'now', data: { uploadSpeed: 100 * MiB, downloadSpeed: 200 * MiB } });
    }
    assert.equal(r.latest.bandwidthQualifiedCount, 2); assert.equal(r.results.filter(Boolean).length, 1);
    assert.equal(events(h).length, 1);
});

test('frozen high-load trajectory confirms with 120 seconds of recent counter evidence', () => {
    const captured = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/high-load-counter-trace.json'), 'utf8'));
    const h = harness(base, 'delete'); let tick = null, first = null, r;
    for (const row of captured.samples) {
        const nextTick = Math.floor(row.ts / 20); if (nextTick === tick) continue; tick = nextTick;
        const t = row.torrent;
        const target = { ...t, hash: 'cola', uploadSpeed: t.upspeed, downloadSpeed: t.dlspeed,
            addedTime: t.added_on, completedTime: t.completion_on, seeder: t.num_seeds, totalSeeder: t.num_complete };
        r = h.step([target], { advance: row.ts - h.time, timestamp: Math.floor(row.ts),
            data: { uploadSpeed: row.server.up_info_speed, downloadSpeed: row.server.dl_info_speed } });
        if (r.results[0] && first === null) { first = row.ts; assert.equal(info(r).highLoad.sustainedSeconds, 120); }
    }
    assert.equal(first, captured.expectedFirstCandidateAt);
});

test('high-load configuration and code avoid post-Node14 APIs', () => {
    const h = trace(); vm.runInContext('Array.prototype.at = undefined; Object.hasOwn = undefined;', h.h.context);
    assert.equal(info(run(h)).qualified, true);
});
