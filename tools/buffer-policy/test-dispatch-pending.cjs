const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge } = require('./policy-tools.cjs');
const GiB = 2 ** 30;
const profile = { maxDelete: 1, guardedDispatch: true, executionGuard: { enabled: true },
    criticalDownloadedReclaim: { enabled: true }, disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 } };
const seed = (hash, size, props = {}) => fixture(hash, { name: hash, size: size * GiB, completed: size * GiB,
    category: 'FREE', state: 'stalledUP', addedTime: 1799800000, completedTime: 1799900000,
    uploaded: 0, downloaded: size * GiB, savePath: '/fixture', originProp: { seeding_time: 86400 }, ...props });
function setup(overrides = {}) {
    const h = harness(merge(profile, overrides), 'delete'), holds = new Map(), permits = [];
    const runtime = { status: true, bufferDeletePending: holds };
    h.context.global.runningClient = { 'test-client': runtime };
    let batch = 0;
    function step(torrents, free = 27) {
        h.step([], { advance: 20 });
        const md = { clientId: 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: ++batch,
            torrents: [seed('sentinel', 1, { category: 'keep' }), ...torrents], freeSpaceOnDisk: free * GiB,
            downloadSpeed: 0, uploadSpeed: 0, queuedIO: 0, readCacheOverload: 0, writeCacheOverload: 0,
            registerDeletePermit: p => permits.push(p) };
        runtime.maindata = md; runtime.lastMaindataSuccessTime = h.time;
        assert.equal(h.policy(md, md.torrents[0]), false);
        const state = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
        return { pick: state.decision[0], latest: state.latest, issue: t => h.policy(md, t) };
    }
    return { step, holds, permits, runtime };
}

test('single critical slot ranks the next executable target; neither consumes nor expires a native hold', () => {
    const x = setup(), held = seed('large', 19, { state: 'stoppedUP' }), next = seed('small', 9);
    const lease = { added: held.addedTime, endedAt: 1 };
    x.holds.set(held.hash, lease);
    const r = x.step([held, next]);
    assert.equal(r.pick.hash, next.hash); assert.equal(r.latest.eligible, 1);
    assert.equal(r.latest.executionGuard.dispatchHeldTasks, 1);
    assert.equal(r.issue(held), false); assert.equal(r.issue(next), true);
    assert.deepEqual(x.permits.map(p => p.hash), [next.hash]); assert.equal(x.holds.get(held.hash), lease);
    const none = x.step([held]); assert.equal(none.pick, undefined); assert.equal(none.issue(held), false);
    x.holds.delete(held.hash); // only the native reconciler / operator can resolve the hold
    assert.equal(x.step([{ ...held, state: 'stalledUP' }, next]).pick.hash, held.hash);
});

test('a held peer still counts when pricing storage and issuing a torrent-only permit', () => {
    const x = setup(), held = seed('a', 19), peer = { ...held, hash: 'b' };
    x.holds.set(held.hash, { added: held.addedTime, endedAt: Infinity });
    const r = x.step([held, peer]); assert.equal(r.pick.hash, peer.hash);
    assert.equal(r.pick.storage.sharedPeers, 1); assert.equal(r.pick.storage.directReclaimBytes, 0);
    assert.equal(r.issue(peer), true); assert.equal(x.permits[0].deleteFilesPlanned, false);
});

test('hold acquired after ranking blocks a cached return before the permit, without consuming its slot budget', () => {
    const x = setup(), a = seed('a', 19), b = seed('b', 9), r = x.step([a, b]);
    assert.equal(r.pick.hash, a.hash); x.holds.set(a.hash, {});
    assert.equal(r.issue(a), false); assert.equal(x.permits.length, 0);
    const next = x.step([a, b]); assert.equal(next.pick.hash, b.hash); assert.equal(next.issue(b), true);
});

test('pending member is neither a target nor the retained seeding companion of an inventory pair', () => {
    const x = setup({ inventoryRetirement: { enabled: true, maxCompleted: 2, resumeCompleted: 1,
        coldSeconds: 120, ratioBonusSeconds: 0, maxRatioBonusSeconds: 60, intervalSeconds: 60, maxEvidenceGapSeconds: 30 } });
    const a = seed('a', 8), b = { ...a, hash: 'b' }; x.holds.set(a.hash, {});
    let r; for (let i = 0; i < 12; i++) r = x.step([a, b], 100);
    assert.equal(r.latest.inventoryRetirement.managedCompleted, 2);
    assert.equal(r.latest.inventoryRetirement.active, true); assert.equal(r.latest.inventoryRetirement.eligible, 0);
    assert.equal(r.pick, undefined);
    x.holds.clear(); for (let i = 0; i < 4; i++) r = x.step([a, b], 100);
    assert.ok(r.pick && r.pick.inventoryRetirement);
    const peer = r.pick.hash === a.hash ? b : a; x.holds.set(peer.hash, {});
    assert.equal(r.issue(r.pick.hash === a.hash ? a : b), false); assert.equal(x.permits.length, 0);
});

test('unguarded rules and an uninitialized native hold map retain existing ranking', () => {
    const a = seed('a', 19), b = seed('b', 9), unguarded = setup({ guardedDispatch: false });
    unguarded.holds.set(a.hash, {}); assert.equal(unguarded.step([a, b]).pick.hash, a.hash);
    const x = setup(); delete x.runtime.bufferDeletePending; assert.equal(x.step([a, b]).pick.hash, a.hash);
});
