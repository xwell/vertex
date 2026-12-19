// Opt-in contract for one Buffer rule. Never re-evaluate an arbitrary JS rule or issue a second permit.
const MAX_AGE_MS = 20000;
const MAX_PENDING = 128;
const scalarKeys = ['hash', 'addedTime', 'size', 'name', 'savePath', 'category', 'tags', 'tracker', 'trackerStatus',
  'state', 'progress', 'completed', 'completedTime', 'uploaded', 'downloaded', 'uploadSpeed', 'downloadSpeed',
  'leecher', 'totalLeecher', 'seeder', 'totalSeeder', 'ratio'];
const serverKeys = ['freeSpaceOnDisk', 'uploadSpeed', 'downloadSpeed', 'queuedIO', 'readCacheOverload', 'writeCacheOverload',
  'leechingCount', 'seedingCount'];
function stop (code) { const e = new Error(code); e.code = code; throw e; }
function enabled (client) {
  return client._client?.type === 'qBittorrent' && client.deleteRules?.some(r => r.guardedBufferDelete === true);
}
function family (torrents, target) {
  return torrents.filter(t => t && t.name === target.name && t.size === target.size && t.savePath === target.savePath);
}
function values (t) {
  return [...scalarKeys.map(k => t[k]), ...['dl_limit', 'up_limit', 'seeding_time'].map(k => t.originProp?.[k])];
}
// A fresh poll must have STARTED after the mutation ended. Never resume or retry a stopped target.
function reconcile (client) {
  const held = client.bufferDeletePending;
  if (!held?.size || !client.status || !client.maindata || !Array.isArray(client.maindata.torrents)) return;
  for (const [hash, x] of held) {
    if (!(client.lastMaindataRequestStartedAt > x.endedAt)) continue;
    const t = client.maindata.torrents.find(t => t.hash === hash);
    if (!t || t.addedTime !== x.added || (['uploading', 'stalledUP', 'downloading', 'stalledDL', 'forcedUP', 'forcedDL'].includes(t.state))) held.delete(hash);
  }
}
function create (client, rule, target, permit, signal) {
  const data = client.maindata, stamp = client.lastMaindataSuccessTime, batch = client.deleteRuleExecutionId;
  if (!permit || permit.hash !== target.hash || permit.sampleTime !== stamp || !Number.isFinite(stamp) || stamp <= 0 ||
      typeof permit.eventId !== 'string' || !permit.eventId || typeof permit.deleteFilesPlanned !== 'boolean' ||
      !Number.isFinite(permit.maxAgeSeconds) || permit.maxAgeSeconds <= 0 || !enabled(client) || rule.type !== 'javascript' ||
      rule.pause || rule.limitSpeed || rule.fitTime || !rule.guardedBufferDelete || !signal || !data || !Array.isArray(data.torrents) ||
      !target.name || !target.savePath || typeof target.hash !== 'string' || !target.hash || !Number.isFinite(target.size) || target.size <= 0) stop('invalid-permit');
  const deadline = stamp * 1000 + Math.min(MAX_AGE_MS, permit.maxAgeSeconds * 1000);
  const rules = client.deleteRules, rejects = client.rejectDeleteRules, list = data.torrents;
  const peers = family(list, target), originals = new Map(peers.map(t => [t.hash, values(t)]));
  if (!originals.has(target.hash) || peers.length !== originals.size || permit.deleteFilesPlanned !== (peers.length === 1)) stop('sharing-changed');
  const server = serverKeys.map(k => data[k]);
  const held = client.bufferDeletePending || (client.bufferDeletePending = new Map());
  let lease;
  const action = { eventId: permit.eventId, reason: permit.reason, hash: target.hash, deleteFiles: !rule.onlyDeleteTorrent && permit.deleteFilesPlanned,
    phase: 'selected', mutation: false,
    check () {
      const now = Date.now();
      if (signal.aborted || global.runningClient?.[client.id] !== client || client.status !== true || client.deleteRuleExecutionId !== batch ||
          client.deleteRules !== rules || client.rejectDeleteRules !== rejects || !rules.includes(rule)) stop('obsolete-action');
      if (now < stamp * 1000 || now >= deadline || client.maindata !== data || client.lastMaindataSuccessTime !== stamp ||
          data.torrents !== list || serverKeys.some((k, i) => !Object.is(data[k], server[i]))) stop('snapshot-expired-or-changed');
      if (lease ? held.get(target.hash) !== lease : (held.has(target.hash) || held.size >= MAX_PENDING)) stop('unreconciled-action');
      const members = family(list, target), ids = new Set(members.map(t => t.hash));
      if (members.length !== originals.size || ids.size !== originals.size || list.filter(t => t?.hash === target.hash).length !== 1 ||
          members.some(t => { const before = originals.get(t.hash); return !before || values(t).some((v, i) => !Object.is(v, before[i])); })) stop('target-or-sharing-changed');
      return { timeoutMs: Math.max(1, Math.floor(deadline - now)), signal };
    },
    request (phase) {
      if (lease || (phase !== 'reannounce' && phase !== 'delete')) stop('invalid-action-phase');
      const options = action.check(); action.phase = phase;
      if (phase === 'delete') {
        action.mutation = true;
        lease = { added: target.addedTime, endedAt: Infinity };
        held.set(target.hash, lease);
      }
      return options;
    },
    hold () { if (lease) lease.endedAt = Date.now(); }
  };
  action.check(); return action;
}
module.exports = { enabled, reconcile, create };
