# Offline Buffer policy source and tests

These files are **not imported by the Vertex application**. The generated JavaScript rule is installed separately, through a scoped, reviewed rule update. Rendering a rule or running tests never contacts Vertex/qB or executes a real deletion.

- `通用Buffer优先删种策略.js`: policy template; default mode is observe.
- `policy-tools.cjs`: synthetic harness and renderer; build fingerprint covers rendered configuration/code.
- `v12-profile.cjs`: explicit test/trial override values, not a copy of live configuration.
- `test-*.cjs`, `fixtures/`: offline regressions, including return-time mutation/age checks.

```sh
node --test tools/buffer-policy/test-*.cjs
python3 -m unittest discover -s tools/vertex-telemetry -p 'test_*.py'
```

## Effective direct-reclaim comparison (v14)

`recoveryGroupFallback.allowInsufficientDirect` is a separate **default-off** opt-in; the parent fallback and fresh physical-trend forecasting must be enabled. In sustained **non-critical** recovery, a complete ordinary baseline may be compared with the existing safe cold groups when **every qualified cold/quiet completed direct-reclaim estimate in the same merged safety tier** is below the observed net space consumption over one rounded deletion cadence. Cadence is derived from the existing action interval/cooldown; the demand is capped at the current recovery deficit. Download traffic alone, flat/rising free space, stale or insufficient trend history cannot activate this comparison.

Any sufficiently large qualified cold/quiet completed direct target keeps priority. Higher-risk incomplete/soft-protected inventory is not treated as same-tier recovery capacity; its existing eligibility and risk ordering are not relaxed. A group must still pass all existing member, summed-upload, sharing-identity, predicted-release-headroom, deadline and cost-improvement checks. Without a safe significantly better group, the original capped-useful baseline is unchanged; no incidental direct-target reranking. Black-car/bandwidth priorities, incomplete baselines, critical handling, hard/ordinary protections, upload EMA/confirmation parameters, one-per-round, cooldown, pending and return-time guards are unchanged. A last member can finish through the v13 rule, while a sufficiently effective direct alternative cancels a multi-step plan.

Metadata discloses trend readiness, maximum safe-completed **estimated** direct bytes, consumption per slot, cadence and whether the insufficient-direct condition was active. `recoveryInsufficientDirectEvaluations`/`Selections` count evaluations, not actual deletion success. The source does not read or change RSS admission or downloader minimum-free-space settings. A bounded comparison does not guarantee elimination of critical periods or improved future upload.

## Recovery group fallback (v13; v14 opt-in disabled)

`recoveryGroupFallback.enabled` defaults to **false**, and requires effective recovery, planning, shared-group support and execution guards. When enabled it permits the **existing bounded, cold, fully qualified shared-group planner** in sustained non-critical recovery only if no qualified immediate release exists. A plan's last member may finish if it is itself the ordinary capped-useful baseline.

It does not compete with any eligible immediate-release target (even a small one), black-car/bandwidth priorities, or critical handling. Member count, summed upload cap, exact sharing identity, fresh space-trend forecast, projected release headroom, expiry, one-per-round/cooldown, pending actions and per-member return-time guards are unchanged. Direct release appearing mid-plan retains priority and cancels the fallback plan. Eventual group bytes are never counted as the current step's direct release.

`recoveryGroupFallback` is exposed in summary and returned-event metadata; `recoveryGroupFallbackEvaluations`/`Selections` are repeated evaluation counters, **not successful deletion counts**. Observe replay does not commit multi-step plans or simulate freed resources, so replay candidates cannot establish counterfactual space or upload gains.

No live profiles, credentials, configuration exports, raw/full captured history or deployment backups belong in this directory. The reduced, sanitized historical regression fixture is intentionally retained; it contains no paths or tracker credentials.
