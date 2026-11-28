// Combined BHS preparation: v17 critical ordering plus the v18 source-level cadence fix.
// Inventory/protection settings are intentionally NOT changed: retain strict-cold-v2 evidence and attempt ledger.
// This merge override does not deploy itself or replace the full client profile.
module.exports = require('./v17-profile.cjs');
