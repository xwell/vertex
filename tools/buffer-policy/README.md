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

## Recovery group fallback (v13)

`recoveryGroupFallback.enabled` defaults to **false**, and requires effective recovery, planning, shared-group support and execution guards. When enabled it permits the **existing bounded, cold, fully qualified shared-group planner** in sustained non-critical recovery only if no qualified immediate release exists. A plan's last member may finish if it is itself the ordinary capped-useful baseline.

It does not compete with any eligible immediate-release target (even a small one), black-car/bandwidth priorities, or critical handling. Member count, summed upload cap, exact sharing identity, fresh space-trend forecast, projected release headroom, expiry, one-per-round/cooldown, pending actions and per-member return-time guards are unchanged. Direct release appearing mid-plan retains priority and cancels the fallback plan. Eventual group bytes are never counted as the current step's direct release.

`recoveryGroupFallback` is exposed in summary and returned-event metadata; `recoveryGroupFallbackEvaluations`/`Selections` are repeated evaluation counters, **not successful deletion counts**. Observe replay does not commit multi-step plans or simulate freed resources, so replay candidates cannot establish counterfactual space or upload gains.

No live profiles, credentials, configuration exports, raw/full captured history or deployment backups belong in this directory. The reduced, sanitized historical regression fixture is intentionally retained; it contains no paths or tracker credentials.
