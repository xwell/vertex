const assert = require('node:assert/strict');
const test = require('node:test');
const fs = require('fs');
const path = require('path');
const { loadModule, createLogger } = require('./helpers/load-module');

const adapterDir = path.resolve(__dirname, '../app/libs/site');
const iconDir = path.resolve(__dirname, '../webui/public/assets/icons');

test('HDWinG registers at its new domain with the same numeric site ID and matching icon', () => {
  const Adapter = loadModule('app/libs/site/HDWinG.js', { '../util': {} });
  const logger = createLogger();
  const registry = loadModule('app/libs/site/index.js', {
    fs: { readdirSync: dir => fs.readdirSync(dir).filter(file => /^(?:HDChina|HDWinG)\.js$/.test(file)) },
    '../logger': logger,
    [path.join(adapterDir, 'HDWinG.js')]: Adapter
  });
  assert.deepEqual(registry.siteIdMap, { HDWinG: 13 });
  assert.equal(registry.siteUrlMap.HDWinG, 'https://hdwing.org/');
  assert.equal(registry.torrentDownloadLinkMap.HDWinG, 'https://hdwing.org/download.php?id={ID}');
  assert.equal(typeof registry.getInfoWrapper.HDWinG, 'function');
  assert.equal(typeof registry.searchTorrentWrapper.HDWinG, 'function');
  assert.ok(fs.existsSync(path.join(iconDir, 'HDWinG.ico')));
  assert.ok(!fs.existsSync(path.join(iconDir, 'HDChina.ico')));
  assert.deepEqual(logger.entries, []);
});
