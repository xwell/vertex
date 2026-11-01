const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture } = require('./policy-tools.cjs');
const GiB = 2 ** 30, MiB = 2 ** 20;
const profile = { maxDelete: 1, executionGuard: { enabled: true }, precriticalReclaim: { enabled: true },
    precriticalHold: { enabled: true }, reclaimPlanning: { enabled: true }, sharedGroupReclaim: { enabled: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 },
    observation: { minSamples: 2, minObservedSeconds: 20, shortSeconds: 1, longSeconds: 1 }, logging: { intervalSeconds: 0 } };
const seed = (hash, gib, extra = {}) => fixture(hash, { name: hash, savePath: '/private/storage', category: 'FREE',
    size: gib * GiB, completed: gib * GiB, ...extra });
const group = (n = 2) => Array.from({ length: n }, (_, i) => seed('group-' + i, 38, { name: 'same' }));
const small = () => seed('tiny', .1);
function frame(h, tasks, free, opts = {}) {
    const advance = opts.advance ?? 20;
    return h.step(tasks.map(t => ({ ...t })), { advance, timestamp: 'now', data: { freeSpaceOnDisk: free * GiB }, ...opts });
}
function warm(tasks, patch = {}, mode = 'observe') {
    const h = harness({ ...profile, ...patch }, mode);
    for (let i = 0; i < 4; i++) frame(h, tasks, 100);
    return h;
}
const pick = r => r.state.decision[0];
const returned = h => h.logs.filter(x => x.startsWith('BUFFER_POLICY_EVENT ')).map(x => JSON.parse(x.slice(20)));

test('v10 all switches off preserve ordinary density selection and v9 non-latching behavior', () => {
    const ts = [small(), seed('large', 24, { uploadSpeed: 1024 })];
    const h = warm(ts, { precriticalHold: { enabled: false }, reclaimPlanning: { enabled: false }, sharedGroupReclaim: { enabled: false } });
    assert.equal(pick(frame(h, ts, 45)).hash, 'tiny');
    frame(h, ts, 43); frame(h, ts, 39); frame(h, ts, 36);
    assert.equal(frame(h, ts, 37).latest.precriticalHold.active, false);
});

test('v10 action cost avoids a small-target queue without changing ordinary eligibility', () => {
    const ts = [small(), seed('large', 20, { uploadSpeed: 1024 })];
    const r = frame(warm(ts), ts, 45);
    assert.equal(pick(r).hash, 'large'); assert.equal(r.latest.reclaimPlanning.changed, true);
});

test('v10 overshoot cost prefers a fitting low-benefit seed to a huge zero-density seed', () => {
    const ts = [seed('huge', 56), seed('fits', 8, { uploadSpeed: 1024 })];
    const h = warm(ts); frame(h, ts, 49);
    const r = frame(h, ts, 52);
    assert.equal(pick(r).hash, 'fits');
    assert.ok(pick(r).reclaimPlanning.costPerUsefulByte > 0);
});

test('v10 sub-minimum deficit retains legacy small-target choices', () => {
    const ts = [small(), seed('large', 24, { uploadSpeed: 1024 })]; const h = warm(ts);
    frame(h, ts, 45); const r = frame(h, ts, 59);
    assert.equal(r.latest.reclaimPlanning.active, false); assert.equal(pick(r).hash, 'tiny');
});

test('v10 protects valuable, young, HR and excluded targets despite cost-based sorting', () => {
    const ts = [small(), seed('active', 100, { uploadSpeed: 10 * MiB }),
        seed('young', 100, { completedTime: 1800000000 }), seed('keep', 100, { category: 'keep' }),
        seed('hr', 100, { category: 'FREE|24H', completedTime: 1800000000 - 3600 })];
    assert.equal(pick(frame(warm(ts), ts, 45)).hash, 'tiny');
});

test('v10 actual critical retains old emergency tier sorting, never starts a group plan', () => {
    const ts = [...group(), small(), seed('large', 24, { uploadSpeed: 1024 })];
    const r = frame(warm(ts), ts, 34);
    assert.equal(pick(r).hash, 'large'); assert.equal(pick(r).groupReclaim, undefined);
    assert.equal(r.latest.reclaimPlanning.active, false);
});

test('v10 cold group can outrank a tiny direct seed but never counts eventual bytes as direct reclaim', () => {
    const ts = [...group(), small()]; const r = frame(warm(ts), ts, 45);
    assert.equal(pick(r).hash, 'group-0'); assert.equal(pick(r).groupReclaim.stepsToSpace, 2);
    assert.equal(pick(r).groupReclaim.eventualReclaimGiB, 38);
    assert.equal(r.latest.reclaimGiB, 0); assert.equal(r.latest.logicalReclaimGiB, 38);
    assert.ok(!JSON.stringify(r.state.decision).includes('/private/'));
});

test('v10 group choice is deterministic across input traversal orders', () => {
    const a = group().map(t => ({ ...t, name: 'first', hash: 'a-' + t.hash, size: 15 * GiB, completed: 15 * GiB }));
    const b = group().map(t => ({ ...t, name: 'second', hash: 'b-' + t.hash, size: 14 * GiB, completed: 14 * GiB }));
    const ts = [...a, ...b, small()];
    const first = pick(frame(warm(ts), ts, 45)).hash;
    const reversed = ts.slice().reverse();
    assert.equal(pick(frame(warm(reversed), reversed, 45)).hash, first);
});

test('v10 group stage is committed only after true; observe never fabricates a pending execution plan', () => {
    const ts = [...group(), small()]; const h = warm(ts);
    const r = frame(h, ts, 45); assert.ok(pick(r).groupReclaim); assert.equal(r.state.activeGroup, null);
    assert.equal(returned(h).length, 0);
});

test('v10 two-stage execution preserves one per round, cooldown, pending and final-member direct bytes', () => {
    const ts = [...group(), small()]; const h = warm(ts, {}, 'delete');
    const first = frame(h, ts, 45); assert.deepEqual(first.results, [true, false, false]);
    const id = pick(first).groupReclaim.planId;
    assert.equal(frame(h, ts, 45).results.some(Boolean), false);
    assert.equal(frame(h, ts, 45).results.some(Boolean), false); // same pending target
    const last = frame(h, ts.slice(1), 45);
    assert.deepEqual(last.results, [true, false]); assert.equal(pick(last).groupReclaim.continuing, true);
    assert.equal(pick(last).groupReclaim.planId, id); assert.equal(last.latest.reclaimGiB, 38);
    const done = frame(h, [ts[2]], 80); assert.equal(done.state.activeGroup, null);
    const logs = h.logs.filter(x => x.startsWith('BUFFER_POLICY ')).map(x => JSON.parse(x.slice(14)));
    assert.equal(logs.reduce((n, l) => n + l.window.groupPlanCompletions, 0), 1);
    assert.equal(returned(h).length, 2);
});

test('v10 three-member group stays bounded and needs three independently guarded rounds', () => {
    const ts = [...group(3), small()]; const h = warm(ts, {}, 'delete');
    const first = frame(h, ts, 48); assert.equal(pick(first).groupReclaim.stepsToSpace, 3);
    assert.equal(first.results.filter(Boolean).length, 1);
    const second = frame(h, ts.slice(1), 48, { advance: 40 });
    assert.equal(pick(second).groupReclaim.stepsToSpace, 2); assert.equal(second.results.filter(Boolean).length, 1);
    const third = frame(h, ts.slice(2), 48, { advance: 40 });
    assert.equal(third.latest.reclaimGiB, 38); assert.equal(third.results.filter(Boolean).length, 1);
});

test('v10 no group optimization if any member is protected, invalid, young, active or incomplete', () => {
    for (const change of [{ category: 'keep' }, { state: 'checkingUP' }, { uploaded: NaN },
        { uploadSpeed: 2 * MiB }, { completedTime: 1800000000 }, { progress: .9, completed: 34 * GiB, state: 'downloading' }]) {
        const ts = [...group().map((t, i) => i ? { ...t, ...change } : t), small()];
        const r = frame(warm(ts), ts, 45);
        assert.equal(pick(r).hash, 'tiny', JSON.stringify(change)); assert.equal(pick(r).groupReclaim, undefined);
    }
});

test('v10 summed group upload, not only individual cold tiers, limits group eligibility', () => {
    const ts = [...group().map(t => ({ ...t, uploadSpeed: 100 * 1024 })), small()];
    const r = frame(warm(ts), ts, 45); assert.equal(pick(r).hash, 'tiny');
    assert.ok(r.latest.reclaimPlanning.blockedGroups['group-upload']);
});

test('v10 large groups, unknown sharing and mismatched native paths do not invent a group plan', () => {
    for (const peers of [group(4), group().map(t => ({ ...t, savePath: undefined,
        originProp: { bufferStorage: { known: true, sharedPeers: 1 } } }))]) {
        const ts = [...peers, small()]; const r = frame(warm(ts), ts, 45);
        assert.equal(pick(r).groupReclaim, undefined);
    }
    const ts = group().map((t,i) => ({ ...t, savePath: '/different/' + i }));
    assert.equal(pick(frame(warm(ts), ts, 45)).groupReclaim, undefined);
});

test('v10 refuses group start without trend evidence or adequate release headroom', () => {
    const ts = [...group(), small()];
    const h = harness(profile, 'observe'); frame(h, ts, 100); frame(h, ts, 100);
    assert.equal(pick(frame(h, ts, 45)).hash, 'tiny');
    const other = warm(ts); const r = frame(other, ts, 36);
    assert.equal(pick(r).hash, 'tiny'); assert.ok(r.latest.reclaimPlanning.blockedGroups['release-headroom']);
});

test('v10 peer mutations and new group members are rechecked in cached true path', () => {
    for (const change of ['category', 'path', 'upload', 'addedTime', 'state', 'append']) {
        const ts = [...group(), small()]; const h = warm(ts, {}, 'delete'); const r = frame(h, ts, 45);
        const peer = r.maindata.torrents[1];
        if (change === 'category') peer.category = 'keep';
        if (change === 'path') peer.savePath = '/other';
        if (change === 'upload') peer.uploadSpeed = MiB;
        if (change === 'addedTime') peer.addedTime += 1;
        if (change === 'state') peer.state = 'checkingUP';
        if (change === 'append') r.maindata.torrents.push({ ...peer, hash: 'new-peer' });
        assert.equal(h.policy(r.maindata, r.maindata.torrents[0]), false, change);
        assert.ok(r.state.lastReturnGuard.result.startsWith('group-'), change);
        assert.equal(returned(h).length, 1);
    }
});

test('v10 stale group true does not commit a plan or consume cooldown and records bounded guard evidence', () => {
    const ts = [...group(), small()]; const h = warm(ts, {}, 'delete');
    // Plan selected with fresh timestamp, then selected-call runtime drifts before issuance.
    const blocked = seed('dummy', 1, { category: 'keep' });
    const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: 99,
        torrents: [blocked, ...ts], freeSpaceOnDisk: 45 * GiB, uploadSpeed: 100 * MiB, downloadSpeed: 0 };
    h.context.global.runningClient = { 'test-client': { maindata: md, lastMaindataSuccessTime: h.time + 20 } };
    // Advance the synthetic clock without evaluating the main context.
    h.step([], { advance: 20, clientId: 'clock-only' });
    h.context.global.runningClient['test-client'].lastMaindataSuccessTime = h.time;
    h.policy(md, blocked);
    assert.ok(h.context.global._vertexBufferV4.contexts.get('test-client:test-rule').decision[0].groupReclaim);
    h.context.global.runningClient['test-client'].lastMaindataSuccessTime = h.time - 30;
    assert.equal(h.policy(md, ts[0]), false);
    const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
    assert.equal(state.activeGroup, null); assert.equal(state.lastIssuedAt, -Infinity);
    assert.equal(state.lastReturnGuard.result, 'snapshot-too-old');
    assert.equal(state.window.guardExamples[0].hash, 'group-0');
    assert.ok(state.window.guardExamples.length <= 3);
});

test('v10 continuation cancels on recovered pressure, member change, expiry or critical', () => {
    for (const kind of ['recovered', 'protected', 'new-member', 'expiry', 'critical', 'renamed']) {
        const ts = [...group(), small()]; const h = warm(ts, {}, 'delete'); frame(h, ts, 45);
        let remaining = ts.slice(1), free = 45, advance = 40;
        if (kind === 'recovered') free = 80;
        if (kind === 'critical') free = 34;
        if (kind === 'protected') remaining[0] = { ...remaining[0], category: 'keep' };
        if (kind === 'new-member') remaining = [...remaining, { ...remaining[0], hash: 'new' }];
        if (kind === 'expiry') advance = 140;
        if (kind === 'renamed') remaining[0] = { ...remaining[0], name: 'renamed' };
        const r = frame(h, remaining, free, { advance });
        assert.equal(r.state.activeGroup, null, kind);
        assert.ok(r.latest.reclaimPlanning.cancellation, kind);
        assert.equal(pick(r)?.groupReclaim, undefined, kind);
    }
});

test('v10 precritical hold survives a small free-space bounce without inheriting critical soft bypass', () => {
    const ts = [small(), seed('large', 24, { uploadSpeed: 1024 }), seed('young', 80, { completedTime: 1800000000 })];
    const h = warm(ts, { reclaimPlanning: { enabled: false }, sharedGroupReclaim: { enabled: false } });
    frame(h, ts, 50); frame(h, ts, 47); frame(h, ts, 43);
    assert.equal(frame(h, ts, 36).latest.emergencyReclaim.phase, 'precritical');
    const held = frame(h, ts, 36.3);
    assert.equal(held.latest.emergencyReclaim.phase, 'precritical-held'); assert.equal(pick(held).hash, 'large');
    assert.equal(held.latest.emergencyReclaim.latched, false); assert.equal(held.latest.eligible, 2);
});

test('v10 hold exits after stable headroom, recovery, expiry, missing space or evidence gap', () => {
    for (const kind of ['safe', 'recovered', 'expiry', 'missing', 'gap']) {
        const ts = [small(), seed('large', 24, { uploadSpeed: 1024 })];
        const h = warm(ts, { reclaimPlanning: { enabled: false }, sharedGroupReclaim: { enabled: false } });
        frame(h, ts, 50); frame(h, ts, 47); frame(h, ts, 43); frame(h, ts, 36);
        let r;
        if (kind === 'safe') for (let i = 0; i < 3; i++) r = frame(h, ts, 45);
        if (kind === 'recovered') r = frame(h, ts, 60);
        if (kind === 'expiry') for (let i = 0; i < 6; i++) r = frame(h, ts, 37);
        if (kind === 'missing') r = frame(h, ts, NaN);
        if (kind === 'gap') r = frame(h, ts, 37, { advance: 70 });
        assert.equal(r.latest.precriticalHold.active, false, kind);
        assert.ok(r.latest.precriticalHold.exitReason, kind);
    }
});

test('v10 context reset, stale snapshot and errors cannot retain a group or precritical hold', () => {
    const ts = [...group(), small()]; const h = warm(ts, {}, 'delete'); const r = frame(h, ts, 45);
    const stale = h.step(r.maindata.torrents, { advance: 1000 });
    assert.equal(stale.state.activeGroup, null); assert.equal(stale.state.precriticalHoldState, null);
});

test('v10 planning preserves black-car and bandwidth priority over cold groups', () => {
    for (const black of [true, false]) {
        const download = seed('download', 100, { progress: .1, completed: 10 * GiB, state: 'downloading',
            completedTime: 0, downloadSpeed: 50 * MiB, seeder: 2, totalSeeder: 10 });
        const ts = [...group(), small(), download];
        const h = warm(ts, { blackCar: { enabled: black },
            bandwidthCompetition: { enabled: !black, pressureSeconds: 20, lowReturnSeconds: 40 } });
        let r;
        for (let i = 0; i < 7; i++) {
            download.downloaded += 20 * download.downloadSpeed;
            r = frame(h, ts, 45, { data: { freeSpaceOnDisk: 45 * GiB, downloadSpeed: 105 * MiB } });
        }
        assert.equal(pick(r).hash, 'download');
        assert.equal(pick(r).reason, black ? 'competitive-black-car' : 'bandwidth-low-return');
        assert.equal(pick(r).groupReclaim, undefined);
    }
});

test('v10 cached group checks include counter reset, completion identity and missing speed', () => {
    for (const change of [{ uploaded: -1 }, { completed: 0 }, { completedTime: 1 }, { progress: .9 }, { uploadSpeed: NaN }]) {
        const ts = [...group(), small()]; const h = warm(ts, {}, 'delete'); const r = frame(h, ts, 45);
        Object.assign(r.maindata.torrents[1], change);
        assert.equal(h.policy(r.maindata, r.maindata.torrents[0]), false);
        assert.equal(r.state.lastReturnGuard.result, 'group-member-changed');
    }
});

test('v10 malformed controls and unsafe feature dependencies fail closed', () => {
    for (const patch of [{ sharedGroupReclaim: { maxMembers: 8 } }, { sharedGroupReclaim: { maxMembers: 2.5 } },
        { sharedGroupReclaim: { maxPlanSeconds: 1000 } }, { executionGuard: { enabled: false } },
        { maxDelete: 2 }, { reclaimPlanning: { enabled: false } }, { reclaimPlanning: { actionCostMiB: 0 } },
        { reclaimPlanning: { minImprovementFraction: 1 } }, { precriticalHold: { enabled: 1 } },
        { precriticalHold: { exitStableIntervals: 0 } }, { precriticalHold: { maxSeconds: Infinity } },
        { precriticalReclaim: { enabled: false } }]) {
        const h = harness({ ...profile, ...patch }, 'delete'); const r = frame(h, [small()], 45);
        assert.equal(r.latest.reason, 'error', JSON.stringify(patch)); assert.equal(r.results.some(Boolean), false);
    }
});
