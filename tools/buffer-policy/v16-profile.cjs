// Merge into the existing BHS profile only after offline validation; not a replacement full profile.
module.exports = {
    ...require('./critical-capacity-v16-profile.cjs'),
    // Keep off: independent history also deferred a group that actually completed; needs further phase/trend research.
    groupPhaseGuard: { enabled: false }
};
