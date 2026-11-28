// Explicit BHS-only merge override. Rendering/testing never deploys a live rule.
const { merge } = require('./policy-tools.cjs');
module.exports = merge(require('./v18-profile.cjs'), {
    recoveryTailReclaim: { enabled: true, minUsefulGiB: 1, maxTargetGiB: 4,
        maxOvershootGiB: 2, minImprovementFactor: 2 }
});
