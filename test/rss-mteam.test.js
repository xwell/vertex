const assert = require('node:assert/strict');
const test = require('node:test');
const { loadModule, createLogger } = require('./helpers/load-module');

function setup (responses, manualSleep = false) {
  let now = 0;
  const requests = [];
  const waits = [];
  const wake = [];
  const logger = createLogger();
  const requestMTeam = loadModule('app/libs/mteam-api.js', {
    perf_hooks: { performance: { now: () => now } },
    './logger': logger,
    './util': {
      sleep: async ms => {
        waits.push(ms);
        if (manualSleep) await new Promise(resolve => wake.push(() => { now += ms; resolve(); }));
        else now += ms;
      },
      requestPromise: async (options, usePuppeteer, deadline) => {
        requests.push({ ...options, usePuppeteer, timeoutMs: deadline.timeoutMs, at: now });
        const response = responses[requests.length - 1];
        if (response instanceof Error) throw response;
        return response;
      }
    }
  });
  const Site = loadModule('app/libs/site/MTeam.js', { '../mteam-api': requestMTeam });
  const site = Object.assign(new Site(), { cookie: 'private-key', site: 'MTeam' });
  const scrape = loadModule('app/libs/scrape.js', { './mteam-api': requestMTeam, './util': {}, './redis': {} });
  return { site, scrape, requestMTeam, requests, waits, wake, logger };
}

const ok = body => ({ statusCode: 200, body });
const source = 'https://kp.m-team.cc/detail/123';

test('M-Team site info accepts both JSON strings and objects without changing request formats', async () => {
  const { site, requests, waits } = setup([
    ok('{"data":{"username":"tester","id":2,"memberCount":{"uploaded":100,"downloaded":12}}}'),
    ok({ data: { seeder: 1, leecher: 0 } }),
    ok({ data: { data: [{ torrent: { size: '1024' } }] } })
  ]);
  assert.deepEqual(await site.getInfo(), { username: 'tester', uid: 2, upload: 100, download: 12, seeding: 1, leeching: 0, seedingSize: 1024 });
  assert.deepEqual(waits, [4000, 4000]);
  assert.deepEqual(requests.map(r => r.at), [0, 4000, 8000]);
  assert.ok(requests.every(r => r.json && r.method === 'POST' && !r.usePuppeteer && r.body && r.headers['x-api-key'] === 'private-key'));
});

test('M-Team free scraping recovers after API code 4 and a truncated JSON string', async () => {
  const { scrape, requests, waits, logger } = setup([
    ok('{"code":"4","message":"private-response"}'), ok('{"data":'), ok('{"data":{"status":{"discount":"_2X_FREE"}}}')
  ]);
  assert.equal(await scrape.free(source, 'private-key'), true);
  assert.deepEqual(waits, [10000, 5000]);
  assert.deepEqual(requests.map(r => r.formData), [{ id: '123' }, { id: '123' }, { id: '123' }]);
  assert.deepEqual(requests.map(r => r.timeoutMs), [60000, 50000, 45000]);
  assert.doesNotMatch(JSON.stringify(logger.entries), /private-response|private-key/);
});

test('concurrent free checks and site API calls share the same pacing', async () => {
  const { site, scrape, requests, waits, wake } = setup([ok({ data: { status: {} } }), ok({ data: 'download-token' })], true);
  const first = scrape.free(source, 'private-key');
  const second = site.getDownloadLink(source);
  assert.equal(await first, false);
  assert.equal(requests.length, 1);
  assert.deepEqual(waits, [4000]);
  wake.shift()();
  assert.equal(await second, 'download-token');
  assert.deepEqual(requests.map(r => r.at), [0, 4000]);
});

test('Retry-After beyond the M-Team deadline defers new work without an over-budget wait', async () => {
  const { scrape, requestMTeam, requests, waits } = setup([{ statusCode: 429, headers: { 'retry-after': '90' } }]);
  await assert.rejects(scrape.free(source, 'private-key'), { code: 'MTEAM_RATE_LIMIT' });
  await assert.rejects(requestMTeam('private-key', '/api/member/profile', {}), { code: 'MTEAM_DEADLINE' });
  assert.equal(requests.length, 1);
  assert.deepEqual(waits, []);
});

test('permanent rate limiting and invalid JSON are bounded', async () => {
  const limited = setup(Array(3).fill(ok({ code: 4 })));
  await assert.rejects(limited.scrape.free(source, 'private-key'), { code: 'MTEAM_RATE_LIMIT' });
  assert.deepEqual(limited.requests.map(r => r.at), [0, 10000, 30000]);
  const invalid = setup(Array(5).fill(ok('{')));
  await assert.rejects(invalid.scrape.free(source, 'private-key'), { code: 'MTEAM_INVALID_JSON' });
  assert.equal(invalid.requests.length, 5);
});

test('authentication failures and ambiguous download-token responses are not retried', async () => {
  const { site, scrape, requests, logger } = setup([
    ok({ code: 2, message: 'private-response' }), ok('{"data":')
  ]);
  await assert.rejects(scrape.free(source, 'private-key'), { code: 'MTEAM_NO_DATA' });
  await assert.rejects(site.getDownloadLink(source), { code: 'MTEAM_INVALID_JSON' });
  assert.equal(requests.length, 2);
  assert.doesNotMatch(JSON.stringify(logger.entries), /private-response|private-key/);
});
