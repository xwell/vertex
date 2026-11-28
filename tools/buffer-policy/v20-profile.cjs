// BHS-only merge override; P1+P2 preparation, never a standalone profile or a deployment.
const { merge } = require('./policy-tools.cjs');
module.exports = merge(require('./v19-profile.cjs'), {
    groupPhaseGuard: { enabled: false }, // Old prototype remains off.
    groupStartAdmission: { enabled: true, minDirectImprovementFactor: 2 }
});
