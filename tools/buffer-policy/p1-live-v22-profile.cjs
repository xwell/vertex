// P1-only override for a reviewed CURRENT BHS full profile, including v22/10x inventory.
// Never merge the old v19 full-profile override over live v22. P2 stays absent/off.
module.exports = {
    recoveryTailReclaim: {
        enabled: true,
        minUsefulGiB: 1,
        maxTargetGiB: 4,
        maxOvershootGiB: 2,
        minImprovementFactor: 2
    }
};
