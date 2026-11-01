# 2026-11 offline replay and Buffer recovery-group fallback

## Scope

This change adds offline tools and policy-template regressions. The Vertex application imports none of `tools/buffer-policy/` or `tools/vertex-telemetry/replay*`. Live configuration and generated per-client rule deployment are separate operations, not automatic consequences of a container build.

## Replay runtime

Recognized Buffer policies use once-bound references to their **same VM realm's** standard numeric/collection intrinsics. VM-global proxy lookup overhead was measured in the rule's hot numerical path. No host intrinsic is substituted; captured policy body/configuration, snapshot order, forced-observe behavior and VM watchdogs remain intact. Unknown layouts use the original global lookup path.

`--reference-global-lookups` and `--reference-all-calls` preserve independent validation paths. A fixed real two-client, one-hour window (plus original warmup) × four variants matched every candidate/summary across all three execution paths before installation. A fixed six-hour BHS baseline improved from approximately124s to90s at CPU20%; this is a workload-specific measurement, not a universal speed guarantee.

Production remains six hours, four explicit variants, serial jitless workers, CPU20%, MemoryMax512MiB, single-worker120s, total540s, service600s and no network. Partial/failed rounds are not published as successful comparisons. Subsequent load growth still requires budget monitoring.

## Policy v13: default-off bounded fallback

`recoveryGroupFallback.enabled` requires effective recovery, shared-group planning and execution guards. In non-critical recovery it permits the existing safe group planner **only when no qualified immediate-release target exists**. A continuing plan's final member may finish when it is itself the capped-useful baseline. Any other immediate-release target retains priority and can cancel the plan.

The implementation does not change low-return evidence, confirmation, upload protections, ordinary eligibility, critical privileges, watermarks, cadence, cooldown, per-round limit, group member/upload/headroom/expiry limits, pending checks or return-time identity checks. Eventual group bytes remain distinct from current direct release. Observe replay does not simulate group execution or resulting space/upload gains.

New additive metadata: `recoveryGroupFallback`; repeated-window counters `recoveryGroupFallbackEvaluations` and `recoveryGroupFallbackSelections`. Old builds report unavailable state as unknown, not fabricated activity. Optional `recovery_group_off` disables only this feature on compatible v13 captures. `recovery_large_group_off` explicitly disables parent and dependent feature; legacy `recovery_large_off` rejects enabled v13 fallback rather than silently altering a second switch.

## Tests and boundaries

- Offline policy regressions cover default-off equivalence, direct-release/black-car priority, separate guarded rounds, cool-down/pending behavior, membership mutations, protection rules, stale snapshots, release-headroom/expiry constraints, deterministic selection and metadata privacy.
- Real captured v12 code versus the new template with the switch off matched candidate/summary values after normalizing only build fingerprints.
- Parent/dependent ablation changes remain explicit in variant metadata.
- No real configuration, credentials, raw/full replay history, private deployment tools, database or rollback archive is committed. A reduced sanitized historical regression fixture is retained for the existing confirmation test.

Actual deployment status, measured service runs, scoped configuration changes and rollback instructions are recorded in the local delivery report under `vertex_scripts/`, not implied by this source changelog.
