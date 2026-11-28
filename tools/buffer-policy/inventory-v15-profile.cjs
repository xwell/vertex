// Opt-in policy overrides only; not live client configuration and never self-deploys.
// Keep this separate from disk watermarks/low-return confirmation settings.
module.exports = {
    maxDelete: 1,
    executionGuard: { enabled: true },
    inventoryRetirement: {
        enabled: true,
        maxCompleted: 300,
        resumeCompleted: 280,
        minSeedSeconds: 15 * 3600
    }
};
