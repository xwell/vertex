// Offline only: prove a group from a COMPLETE sanitized snapshot, never guess paths.
// If all tasks with the exact name/size have known sharedPeers=N-1, they must form
// one exact name/size/path group. Ambiguous multiple paths, missing/partial hints,
// singleton or malformed records are left unchanged. Synthetic paths are not real.
function withProvenStorageGroups(torrents) {
    const groups = new Map();
    for (const t of torrents) {
        if (typeof t.name !== 'string' || !Number.isFinite(t.size) || t.size <= 0) continue;
        const key = JSON.stringify([t.name, t.size]);
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(t);
    }
    const proved = new Map();
    for (const group of groups.values()) {
        const hashes = new Set(group.map(t => t.hash));
        if (group.length < 2 || hashes.size !== group.length || group.some(t =>
            typeof t.hash !== 'string' || !t.hash || t.savePath !== undefined ||
            !t.originProp || !t.originProp.bufferStorage || t.originProp.bufferStorage.known !== true ||
            t.originProp.bufferStorage.sharedPeers !== group.length - 1)) continue;
        const id = group.reduce((a,t) => t.hash < a ? t.hash : a, group[0].hash);
        for (const t of group) proved.set(t.hash, '/__offline_proven_group__/' + id);
    }
    return torrents.map(t => proved.has(t.hash) ? { ...t, savePath: proved.get(t.hash) } : t);
}
module.exports = { withProvenStorageGroups };
