# Bounded offline replay

Production installation: `/root/devs/vertex_scripts/telemetry/`; runtime state and captured inputs are private and never committed. Repository tests use `../buffer-policy/`; installed tests use the policy tools beside `telemetry/`.

`replay.py`/`replay.cjs` reconstruct captured sanitized snapshots and run captured rule code in force-observe VMs. No real deletion, HTTP, modelled bandwidth redistribution or fabricated returns are performed. Use the existing sandboxed systemd service for production runs.

Runtime limits remain: six-hour routine window, at least the existing 30-minute warmup where available, four explicit variants × two clients, serial workers, jitless Node with 128MiB old/16MiB semi spaces, per-worker120s, total540s, service600s, CPU20%, MemoryMax512MiB and private network. `replay-status.json` is authoritative; failed rounds must not publish partial/old candidates as current success.

## Lossless frame export and bounded outcome memoization (2026-11-02)

Collector frames already contain sanitized compact JSON. Python now decompresses them without rebuilding the entire object graph: a `split-json-v1` spool carries a small metadata JSON line followed by a **standalone** payload JSON line. Node strictly parses each separately before constructing the same frame envelope. This is not raw JSON splicing; a payload cannot override client/policy metadata or become a new header. Missing/malformed payloads fail the whole attempt. Legacy pretty-printed stored frames are compacted as a compatibility fallback. Existing inline input files remain supported.

`--reference-frame-export` keeps the original Python parse-and-reserialize export for equivalence/performance comparisons. Frame order, full/delta merges, every snapshot and warmup, byte/frame limits, variants, captured code and every VM watchdog are unchanged. `exportSeconds` and `execution.frameEncoding` make the changed phase explicit.

Observed-future lookup results are memoized only within the same fixed read transaction, keyed by client/hash/added time/exact candidate time. A 4096-entry LRU bounds memory and each candidate receives its own deep-copied dictionaries. Lifecycle ambiguity, missing baseline, counter reset, sampling gaps, pending horizons and disappeared/censored outcomes retain their old semantics; unknown future upload is never set to zero. `--reference-outcomes` disables this cache. `outcomeAnnotation` reports actual lookup hits/misses and phase time, not upload gains.

Native-input cloning and prepared-configuration experiments did not establish a runtime improvement in paired controls and are **not part of the final installation**. Policy-facing host objects, per-call configuration construction/validation and captured numerical policy body retain their prior path.

## Same-realm intrinsic bindings

Recognized Buffer code is wrapped once with lexical references to **its own VM realm's** `Number`, `Math`, `Object`, `Array`, `Map`, `Set`, `JSON`. This avoids repeated VM global-proxy lookups in numerical hot paths, without importing host intrinsics, changing configuration/body/snapshots or removing VM watchdogs. Unknown code keeps the original path. The policy itself remains captured code; the wrapper is offline-only.

- `--reference-global-lookups`: original unbound VM globals.
- `--reference-all-calls`: full per-torrent reference calls rather than recognized batch-observe first calls.
- Both flags may be combined; duplicate flags are rejected.
- `workerMetrics.sameRealmIntrinsicContexts` reports actual use.

Before deployment, compare **all candidate/summary values**, not just totals, across optimized, global-reference and full-call-reference paths on fixed history. Runtime metrics/evaluation-mode labels are intentionally different. A measured speedup is not a guarantee at arbitrary future load; monitor single-worker and total budget margins.

Optional v14 captures support `recovery_insufficient_off`, changing only `recoveryGroupFallback.allowInsufficientDirect`; older captures explicitly reject this ablation. V14 evaluations include insufficient-direct comparison/selection counters, not deletion successes.

Optional v13 captures support `recovery_group_off` (one switch) and `recovery_large_group_off` (explicit parent/dependent pair). The older `recovery_large_off` rejects an enabled fallback dependency instead of silently disabling another switch. Each variant still discloses every actual change.

The default comparisons remain `baseline`, `fast90_normal90`, `normal150_unknown180`, `previous_finish`. Their actual profile changes are exposed. Incompatible variants fail rather than silently changing extra thresholds. V12-specific ablations require compatible captured builds/clients. Six-hour stalled-state evidence and real execute-mode pending/guard feedback are not reconstructed by a 30-minute observe warmup.
