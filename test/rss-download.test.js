const assert = require('node:assert/strict');
const test = require('node:test');
const bencode = require('bencode');
const { loadModule, createLogger } = require('./helpers/load-module');

const valid = bencode.encode({ info: { length: 1024, name: 'test torrent' } });

function setup (responses, { cached = false, writeError } = {}) {
  const requests = [];
  const waits = [];
  const writes = [];
  const Rss = loadModule('app/common/Rss.js', {
    '../libs/rss': {},
    '../libs/util': {
      requestPromise: async (options, usePuppeteer, deadline) => {
        requests.push({ options, usePuppeteer, deadline });
        return responses[requests.length - 1];
      },
      sleep: async ms => { waits.push(ms); }
    },
    '../libs/logger': createLogger(),
    '../libs/redis': {},
    '../libs/queues/RssTaskQueue': class {},
    '../libs/rate-limiter': {},
    '../libs/rss-allocator': {},
    './Push': class {},
    fs: {
      existsSync: () => cached,
      writeFileSync: (filepath, body) => {
        if (writeError) throw writeError;
        writes.push({ filepath, body });
      }
    }
  });
  const task = Object.assign(Object.create(Rss.prototype), {
    cookie: 'test-cookie',
    _normalizeTorrentUrl: () => 'https://download.test/torrent?passkey=private-secret'
  });
  return { task, requests, waits, writes };
}

test('a truncated torrent is retried before writing a complete file once', async () => {
  const { task, requests, waits, writes } = setup([
    { statusCode: 200, body: valid.subarray(0, -1) },
    { statusCode: 200, body: valid }
  ]);
  const result = await task._downloadTorrent('https://tracker.test/torrent');
  assert.equal(result.size, 1024);
  assert.equal(result.name, 'test torrent');
  assert.equal(writes.length, 1);
  assert.deepEqual(writes[0], { filepath: result.filepath, body: valid });
  assert.deepEqual(waits, [2000]);
  assert.equal(requests.length, 2);
  assert.equal(requests[0].options.url, requests[1].options.url);
  assert.equal(requests[1].options.headers.cookie, 'test-cookie');
  assert.equal(requests[1].options.method, 'GET');
  assert.equal(requests[1].usePuppeteer, false);
});

test('an exhausted torrent download never writes a file, and its error is sanitized', async () => {
  const { task, requests, waits, writes } = setup(Array(3).fill({ statusCode: 200, body: Buffer.from('d20:private-secret') }));
  await assert.rejects(task._downloadTorrent('https://tracker.test/torrent'), error => {
    assert.equal(error.code, 'RSS_TRUNCATED_RESPONSE');
    assert.doesNotMatch(error.message, /private-secret/);
    return true;
  });
  assert.equal(requests.length, 3);
  assert.deepEqual(waits, [2000, 2000]);
  assert.deepEqual(writes, []);
});

test('cached torrents and local disk errors never trigger a retry', async () => {
  const cached = setup([], { cached: true });
  assert.equal((await cached.task._downloadTorrent('https://tracker.test/torrent', 'known-hash')).hash, 'known-hash');
  assert.equal(cached.requests.length, 0);
  const diskError = Object.assign(new Error('No space'), { code: 'ENOSPC' });
  const failed = setup([{ statusCode: 200, body: valid }], { writeError: diskError });
  await assert.rejects(failed.task._downloadTorrent('https://tracker.test/torrent'), diskError);
  assert.equal(failed.requests.length, 1);
  assert.deepEqual(failed.waits, []);
});
