// Narrow override for an already guarded BHS slow-partial profile; no new rule, permissions or other branches.
module.exports = { slowPartial: {
    minAgeSeconds: 24 * 3600,
    observedSeconds: 2 * 3600,
    downloadKiB: 128,
    intervalSeconds: 15 * 60,
    verifiedFinishGraceSeconds: 15 * 60
} };
