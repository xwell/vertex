// Offline-only scoped budget compatibility patch. No network or deployment side effects.
const marker = '                // Budget-only reloads preserve evidence and the existing attempt ledger.';
const anchor = '                if (inventoryStore.signature !== inventorySignature) {';
const migration = `${marker}
                // Every eligibility/protection field still participates in the exact strict-cold-v2 signature.
                if (inventoryStore.signature !== inventorySignature) {
                    try {
                        const previous = JSON.parse(inventoryStore.signature);
                        if (Array.isArray(previous) && previous.length === 4 && previous[0] === 'strict-cold-v2' &&
                            previous[1] && typeof previous[1] === 'object' && !Array.isArray(previous[1]) &&
                            Number.isInteger(previous[1].maxPerDay) && previous[1].maxPerDay >= 1 && previous[1].maxPerDay <= 256 &&
                            JSON.stringify([previous[0], { ...previous[1], maxPerDay: inv.maxPerDay }, previous[2], previous[3]]) === inventorySignature)
                            inventoryStore.signature = inventorySignature;
                    } catch (_) { /* Unknown signatures keep the original fail-closed evidence reset. */ }
                }
`;
function patchBudgetCompatibility(code) {
    if (code.includes(marker)) {
        if (!code.includes(migration + anchor)) throw new Error('unknown budget migration implementation');
        return code;
    }
    if (code.split(anchor).length !== 2) throw new Error('expected exactly one inventory signature anchor');
    return code.replace(anchor, migration + anchor);
}
function removeBudgetCompatibility(code) {
    if (!code.includes(marker)) return code;
    if (code.split(migration).length !== 2) throw new Error('unexpected budget compatibility fragment');
    return code.replace(migration, '');
}
module.exports = { patchBudgetCompatibility, removeBudgetCompatibility };
