# Bounded offline replay

Production installation: `/root/devs/vertex_scripts/telemetry/`; runtime state and captured inputs are private and never committed. Repository tests use `../buffer-policy/`; installed tests use the policy tools beside `telemetry/`.

`replay.py`/`replay.cjs` reconstruct captured sanitized snapshots and run captured rule code in force-observe VMs. No real deletion, HTTP, modelled bandwidth redistribution or fabricated returns are performed. Use the existing sandboxed systemd service for production runs.

Runtime limits remain: six-hour routine window, at least the existing 30-minute warmup where available, four explicit variants × two clients, serial workers, jitless Node with 128MiB old/16MiB semi spaces, per-worker120s, total540s, service600s, CPU20%, MemoryMax512MiB and private network. `replay-status.json` is authoritative; failed rounds must not publish partial/old candidates as current success.

## V20 cost-bounded new-group admission (offline preparation)

Compatible enabled profiles support explicit `group_start_off`, disabling only `groupStartAdmission.enabled`. The old phase prototype cannot remain enabled alongside new admission; disabling required recovery/trend/group/guard prerequisites is rejected rather than silently changing another option. Neither this ablation nor a resource increase is added to the original four routine variants.

Repeated `groupStartDeferredGroups` counts alternatives that the policy would not admit. Only `groupStartChangedEvaluations` says that removing those alternatives changed the final candidate; neither counter means an executed/saved group start. At most20 `groupStartExamples` preserve changed-selection timestamps and bounded costs/hashes. Observe never commits a new group, charges cooldown, runs true guards, simulates a disappearance or reallocates bandwidth.

Final v20 fixed independent history had zero changed final candidates despite many repeated alternative deferrals. The known Nov4 successful group remains selectable; this establishes a narrow regression control, not safety/profit of every future plan or a fix for all67 production groups. Exact online EMA, cooldown/active-plan history and removed raw frames are not reconstructed by this workflow. No effect may be inferred for a real group that did not match contemporaneously. Keep the experimental admission off until natural-start evidence supports effectiveness.

The original full six-hour8-job capacity validation remains unchanged. A separate6h full-call/global reference hit the120s worker cap; it was NOT counted as passed and the cap was not raised. Reference equivalence instead uses paired3h controls from original full checkpoints and >=30min warmup, disclosed separately from continuous6h state/capacity.

## V19 bounded ordinary recovery tail (offline preparation)

`recovery_tail_off` is an explicit, compatible-profile-only ablation of `recoveryTailReclaim.enabled`; it is **not added to routine variants**. Parent recovery cannot be disabled while tail remains enabled; preflight rejects that combination instead of changing extra switches. Existing worker/CPU/memory/history/time limits remain unchanged.

Conditional `recoveryTailEvaluations`/`Selections` count repeated observe decisions, never issued attempts or successes. Up to20 `recoveryTailExamples` identify lifecycle, actual example timestamp, bounded demand/direct estimates and baseline/selected costs. These examples are separate from the original first-candidate lifecycle record: a task can first become tail-selected long after it was initially eligible. The examples do not acquire a fabricated future outcome at that later time. Only online true events can supply `recoveryTailReturns`; exact action-success/disappearance association remains necessary to establish real deletion.

Sanitized known-zero-sharing hints can support shadow alternative comparisons, but cannot authorize execute-mode native sharing checks or a real deletion. Compare captured old source vs new-off and opt-in vs full-call/global references on fixed tail windows; evaluate real unchanged group selections as well. Shadow candidates keep original future frames, so35 changed evaluations of two retained tasks are not35 saved actions or35 releases. A separate synthetic delayed-release model tests feedback mechanics without claiming to reproduce physical production outcomes.

## Lossless frame export and bounded outcome memoization (2026-11-02)

Collector frames already contain sanitized compact JSON. Python now decompresses them without rebuilding the entire object graph: a `split-json-v1` spool carries a small metadata JSON line followed by a **standalone** payload JSON line. Node strictly parses each separately before constructing the same frame envelope. This is not raw JSON splicing; a payload cannot override client/policy metadata or become a new header. Missing/malformed payloads fail the whole attempt. Legacy pretty-printed stored frames are compacted as a compatibility fallback. Existing inline input files remain supported.

`--reference-frame-export` keeps the original Python parse-and-reserialize export for equivalence/performance comparisons. Frame order, full/delta merges, every snapshot and warmup, byte/frame limits, variants, captured code and every VM watchdog are unchanged. `exportSeconds` and `execution.frameEncoding` make the changed phase explicit.

Observed-future lookup results are memoized only within the same fixed read transaction, keyed by client/hash/added time/exact candidate time. A 4096-entry LRU bounds memory and each candidate receives its own deep-copied dictionaries. Lifecycle ambiguity, missing baseline, counter reset, sampling gaps, pending horizons and disappeared/censored outcomes retain their old semantics; unknown future upload is never set to zero. `--reference-outcomes` disables this cache. `outcomeAnnotation` reports actual lookup hits/misses and phase time, not upload gains.

Native-input cloning and prepared-configuration experiments did not establish a runtime improvement in paired controls and are **not part of the final installation**. The2026-11-03 direct same-realm input-construction experiment also failed to establish a useful gain and was discarded; policy-facing host-object construction, watchdog and fresh input processing remain unchanged. Policy-facing host objects, per-call configuration construction/validation and captured numerical policy body retain their prior path.

## Same-realm intrinsic bindings

Recognized Buffer code is wrapped once with lexical references to **its own VM realm's** `Number`, `Math`, `Object`, `Array`, `Map`, `Set`, `JSON`, `Boolean`, `Infinity`. This avoids repeated VM global-proxy lookups in numerical hot paths, without importing host intrinsics, changing configuration/body/snapshots or removing VM watchdogs. Unknown code keeps the original path. The policy itself remains captured code; the wrapper is offline-only.

- `--reference-global-lookups`: original unbound VM globals.
- `--reference-all-calls`: full per-torrent reference calls rather than recognized batch-observe first calls.
- Both flags may be combined; duplicate flags are rejected.
- `workerMetrics.sameRealmIntrinsicContexts` reports actual use.

Before deployment, compare **all candidate/summary values**, not just totals, across optimized, global-reference and full-call-reference paths on fixed history. Runtime metrics/evaluation-mode labels are intentionally different. A measured speedup is not a guarantee at arbitrary future load; monitor single-worker and total budget margins.

## V16 critical-capacity evidence and optional phase prototype

Compatible enabled profiles support `critical_capacity_off`, changing **only** `criticalCapacityReclaim.enabled`. `group_phase_off` similarly requires an enabled `groupPhaseGuard` prototype; the explicit BHS v16 profile deliberately keeps that prototype OFF because fixed history also deferred an actually completed group. Older, disabled or mixed incompatible captures reject these ablations rather than silently no-op. Neither variant is added to routine work; the four routine variants and original budgets remain unchanged.

Client summaries add `criticalCapacityEvaluations`/`Selections` and repeated `groupPhaseDeferredEvaluations`/`Groups`, not success/physical-release/true counts. A first candidate may include its critical capacity state and selected upgrade evidence, baseline, original risk and120s recent low-upload confirmation. Candidates are still deduplicated by lifecycle/reason: eleven repeated selections of one real retained task are not eleven proposed independent deletions. Phase-group rejection counts include repeated alternative groups, not necessarily the finally selected or actually started group.

Observe does not execute the new true-time guards, consume action cooldowns, simulate native target deletion or change later physical free space. An earlier large candidate in an original low-space episode is evidence of a reachable decision, **not proof that an error would have been prevented**. The same still-observed task reappearing in a later episode cannot be counted as a second counterfactual release after assuming it was deleted in the first one. Keep real callbacks/independent disappearances/field changes distinct.

Inventory diagnostics add fixed low-frequency progress/reset/blocker summaries. `stockKnown=false` and null stock/qualification are unknown, not a zero-stock measurement. Compatible builds preserve the original inventory signature/evidence/attempt ledger; diagnostics start their own disclosed accounting period and do not backfill unobserved resets or shorten production24–36h warmup.

## V15 inventory evidence and ablation

Compatible enabled captures support `inventory_off`, changing **only** `inventoryRetirement.enabled`; incompatible/older profiles fail rather than silently no-op. It is optional, not added to the four routine variants. Inventory summaries expose qualified/eligible occurrences on actual low-frequency evidence evaluations (`evaluated=true`) and selections, never synthetic true/success counts. The default evidence cadence is60s and does not change captured resource Cron execution; cached qualifier counts carry their evidence timestamp. First candidates include their seed age, verified quiet interval, bounded historical-ratio grace, stock and retained companion.

The production inventory branch needs24–36h of NEW fresh zero-counter history by default. The existing six-hour routine replay and30min warmup intentionally do **not** reconstruct that long evidence; absence of an inventory candidate in such a run cannot disprove an online candidate. Do not shorten the production cold window, fabricate saved state, expand every routine run to36h, or count observe repeated candidates as consumed budgets/removed tasks. A50h synthetic execute regression exercises actual configured durations, while long historical opportunity-cost studies require separately bounded inputs and explicit censoring.

Optional v14 captures support `recovery_insufficient_off`, changing only `recoveryGroupFallback.allowInsufficientDirect`; older captures explicitly reject this ablation. V14 evaluations include insufficient-direct comparison/selection counters, not deletion successes.

Optional v13 captures support `recovery_group_off` (one switch) and `recovery_large_group_off` (explicit parent/dependent pair). The older `recovery_large_off` rejects an enabled fallback dependency instead of silently disabling another switch. Each variant still discloses every actual change.

The default comparisons remain `baseline`, `fast90_normal90`, `normal150_unknown180`, `previous_finish`. Their actual profile changes are exposed. Incompatible variants fail rather than silently changing extra thresholds. V12-specific ablations require compatible captured builds/clients. Six-hour stalled-state evidence and real execute-mode pending/guard feedback are not reconstructed by a 30-minute observe warmup.
