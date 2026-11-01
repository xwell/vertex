// BHS-only trial overrides. Defaults remain off; preparation/deployment verify scope separately.
module.exports = {
    lowReturnEvidence: { enabled: true, maxEvidenceGapSeconds: 60, materialUploadMiB: 8 },
    recoveryLargeReclaim: { enabled: true, minTargetGiB: 4, minPressureSeconds: 120 },
    blackCar: { fastSustainedSeconds: 40, sustainedSeconds: 60, unknownSustainedSeconds: 120 },
    bandwidthCompetition: { lowReturnSeconds: 120 },
    highLoadLowReturn: { enabled: true, minDownloadMiB: 30, minCapacityShare: 0.25,
        minDownloadShare: 0.50, maxUploadDownloadRatio: 0.08, sustainedSeconds: 90 }
};
