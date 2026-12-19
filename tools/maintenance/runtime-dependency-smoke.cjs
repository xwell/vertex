'use strict';
// Run inside each final image, after npm installation. No app/database/Redis/Cron initialization.
const assert = require('assert').strict;
const colors = require('irc-colors');
const irc = require('matrix-org-irc');
const manifest = require('../../package.json');
const installed = require('irc-colors/package.json');
assert.equal(manifest.dependencies['irc-colors'], '1.5.0');
assert.equal(installed.version, '1.5.0');
assert.equal(typeof irc.Client, 'function');
assert.equal(colors.stripColors('\x0304red'), 'red');

// xml2js accepts any sax >=0.6.0, including sax 2 which needs Node 22. Check its actual resolution.
const xml = require('xml2js');
const rssRequire = require('module').createRequire(require.resolve('xml2js'));
const sax = rssRequire('sax/package.json');
assert.equal(sax.version, manifest.dependencies.sax);
xml.parseStringPromise('<rss><channel><title>A &amp; B</title></channel></rss>').then(feed => {
  assert.equal(feed.rss.channel[0].title[0], 'A & B');
  console.log(JSON.stringify({ node: process.version, ircColors: installed.version, sax: sax.version, startupDependencyLoad: 'passed' }));
}).catch(error => {
  console.error(error);
  process.exitCode = 1;
});
