// BHS-only merge override, not a replacement client profile and never self-deploying.
// Enter the new ordering immediately below the existing critical watermark.
module.exports = {
    criticalDownloadedReclaim: { enabled: true },
    criticalCapacityReclaim: { enabled: false }, // v17 ordering supersedes the delayed v16 escalation.
    groupPhaseGuard: { enabled: false }
};
