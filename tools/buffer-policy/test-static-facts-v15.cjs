const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const { harness, fixture, render } = require('./policy-tools.cjs');
const GiB = 2 ** 30;
const cfg = { maxDelete: 1, executionGuard: { enabled: true },
    disk: { lowGiB: 50, criticalGiB: 35, recoverGiB: 60 }, logging: { intervalSeconds: 0 } };
const seed = (hash, extra = {}) => fixture(hash, { name: hash, category: 'FREE',
    state: 'stalledUP', savePath: '/private/static-cache', ...extra });
function frame(h, ts, free = 100) {
    return h.step(ts.map(t => ({ ...t })), { timestamp: 'now', data: { freeSpaceOnDisk: free * GiB } });
}
function warm(ts, patch = {}) {
    const h = harness({ ...cfg, ...patch }, 'delete');
    for (let i = 0; i < 5; i++) frame(h, ts);
    return h;
}
const pick = r => r.state.decision[0];

test('static facts preserve free-token boundaries/case and cannot survive a category change as stale facts', () => {
    const h = warm([seed('a')]);
    for (const [category, free] of [['FREE|site', true], ['free other', true], ['NOTFREE', false],
        ['paid;FREE', true], ['', false], ['FREEish', false]]) {
        const r = frame(h, [seed('a', { category })]);
        assert.equal(r.latest.watchList.completed[0].free, free, category);
        assert.equal(r.state.categoryFacts.get(category).free, free);
    }
    const r = frame(h, [seed('a', { category: 'KEEP' })], 30);
    assert.equal(pick(r), undefined);
    assert.equal(r.state.categoryFacts.get('KEEP').excluded, true);
});

test('static HR parsing never caches dynamic completed age or current upload ratio', () => {
    const t = seed('a', { category: 'FREE|2H|R3', completedTime: 1800000000 - 1000, uploaded: 0 });
    const h = warm([t]); assert.equal(pick(frame(h, [t], 30)), undefined);
    const metByRatio = { ...t, uploaded: 3 * t.size };
    assert.equal(pick(frame(h, [metByRatio], 30)).hash, 'a');
    const h2 = warm([t]);
    const metByAge = { ...t, completedTime: 1800000000 - 10000 };
    assert.equal(pick(frame(h2, [metByAge], 30)).hash, 'a');
    assert.equal(h2.context.global._vertexBufferV4.contexts.get('test-client:test-rule').categoryFacts.size, 1);
});

test('static tracker memo handles URLs, suffix matches, invalid URLs and changed raw tracker identity', () => {
    const h = warm([seed('a')]);
    for (const tracker of ['https://sub.none.exists/announce?private=synthetic', 'NONE.EXISTS', 'http://[bad'])
        assert.equal(pick(frame(h, [seed('a', { tracker })], 30)), undefined);
    const r = frame(h, [seed('a', { tracker: 'https://new.invalid/announce' })], 30);
    assert.equal(pick(r).hash, 'a');
    assert.equal(r.state.trackerFacts.get('https://new.invalid/announce').host, 'new.invalid');
    assert.ok(!JSON.stringify(r.latest).includes('/private/'));
    assert.ok(!JSON.stringify(r.latest).includes('private=synthetic'));
});

test('static sharing key memo invalidates changed path/name/size and never reuses a removed hash identity', () => {
    const ts = [seed('a', { name: 'shared' }), seed('b', { name: 'shared' })], h = warm(ts);
    let r = frame(h, ts, 49);
    assert.equal(pick(r).storage.directReclaimBytes, 0);
    for (const change of [{ savePath: '/private/elsewhere' }, { name: 'split' }, { size: 21 * GiB }]) {
        const current = [ts[0], { ...ts[1], ...change }];
        r = frame(h, current, 49);
        assert.equal(pick(r).storage.sharedPeers, 0);
        const id = r.state.storageIdentities.get('b');
        assert.equal(id.name, current[1].name); assert.equal(id.path, current[1].savePath);
        assert.equal(id.size, current[1].size);
        frame(h, ts, 100);
    }
    r = frame(h, [seed('other')]);
    assert.equal(r.state.storageIdentities.size, 1);
    assert.equal(r.state.storageIdentities.has('a'), false);
});

test('static category/tracker caches are bounded while all qualifying tasks are still evaluated', () => {
    const ts = Array.from({ length: 300 }, (_, i) => seed('h' + i,
        { category: 'FREE|x' + i, tracker: 't' + i + '.invalid' }));
    const h = warm(ts), r = frame(h, ts);
    assert.equal(r.latest.valid, 300);
    assert.ok(r.state.categoryFacts.size <= 256); assert.ok(r.state.trackerFacts.size <= 256);
    assert.equal(r.state.storageIdentities.size, 300);
});

test('static facts are scoped to configuration/build; changed exclusions cannot reuse old matches', () => {
    const t = seed('a'), h = warm([t]), old = frame(h, [t]);
    assert.equal(old.state.categoryFacts.get('FREE').excluded, false);
    const updated = new vm.Script(render({ ...cfg,
        protection: { excludeCategories: ['FREE'] } }, 'delete').code).runInContext(h.context);
    const md = { ...old.maindata, torrents: [{ ...t }], deleteRuleExecutionId: 999 };
    h.context.global.runningClient['test-client'] = { maindata: md, lastMaindataSuccessTime: h.time };
    assert.equal(updated(md, md.torrents[0]), false);
    const next = h.context.global._vertexBufferV4.contexts.get('test-client:test-rule');
    assert.notEqual(next, old.state); assert.equal(next.categoryFacts.get('FREE').excluded, true);
});
