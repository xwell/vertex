// Offline shadow evaluation: evaluates captured policy code in isolated VMs, never connects to Vertex/qB.
const vm = require('node:vm');
const crypto = require('node:crypto');
const { performance } = require('node:perf_hooks');
const { withProvenStorageGroups } = require('./replay-storage.cjs');

const VARIANTS = {
    baseline: {},
    // Legacy single-parameter variants remain explicit opt-ins; preflight rejects incompatible profiles.
    fast90: { blackCar: { fastSustainedSeconds: 90 } },
    fast90_normal90: { blackCar: { fastSustainedSeconds: 90, sustainedSeconds: 90 } },
    normal120: { blackCar: { sustainedSeconds: 120 } },
    normal150: { blackCar: { sustainedSeconds: 150 } },
    normal150_unknown180: { blackCar: { sustainedSeconds: 150, unknownSustainedSeconds: 180 } },
    recent_evidence_off: { lowReturnEvidence: { enabled: false } },
    confirmation_v11: { blackCar: { fastSustainedSeconds: 60, sustainedSeconds: 90, unknownSustainedSeconds: 180 },
        bandwidthCompetition: { lowReturnSeconds: 180 }, highLoadLowReturn: { sustainedSeconds: 120 } },
    recovery_large_off: { recoveryLargeReclaim: { enabled: false } },
    recovery_group_off: { recoveryGroupFallback: { enabled: false } },
    recovery_tail_off: { recoveryTailReclaim: { enabled: false } },
    recovery_insufficient_off: { recoveryGroupFallback: { allowInsufficientDirect: false } },
    inventory_off: { inventoryRetirement: { enabled: false } },
    critical_capacity_off: { criticalCapacityReclaim: { enabled: false } },
    group_phase_off: { groupPhaseGuard: { enabled: false } },
    group_start_off: { groupStartAdmission: { enabled: false } },
    recovery_large_group_off: { recoveryLargeReclaim: { enabled: false }, recoveryGroupFallback: { enabled: false } },
    normal_finish15: { blackCar: { finishGraceGiB: 1, finishGraceSeconds: 15 } },
    previous_finish: { blackCar: { fastFinishGraceGiB: 4, fastFinishGraceSeconds: 45 } }
};

function merge(base, override) {
    const out = { ...base };
    for (const [k, v] of Object.entries(override)) out[k] = v && typeof v === 'object' && !Array.isArray(v)
        ? merge(base[k] || {}, v) : v;
    return out;
}

function resolveVariant(policy, variant) {
    if (!Object.hasOwn(VARIANTS, variant)) throw new Error('unknown variant');
    const required = { recent_evidence_off: 'lowReturnEvidence', recovery_large_off: 'recoveryLargeReclaim',
        recovery_group_off: 'recoveryGroupFallback', recovery_large_group_off: 'recoveryGroupFallback',
        recovery_insufficient_off: 'recoveryGroupFallback', recovery_tail_off: 'recoveryTailReclaim', inventory_off: 'inventoryRetirement',
        critical_capacity_off: 'criticalCapacityReclaim', group_phase_off: 'groupPhaseGuard', group_start_off: 'groupStartAdmission',
        confirmation_v11: 'lowReturnEvidence' }[variant];
    if (required && !policy.profile[required]?.enabled)
        throw new Error(`variant ${variant} requires enabled ${required} in ${policy.build}; select a compatible client/window`);
    if (variant === 'recovery_insufficient_off' && !policy.profile.recoveryGroupFallback?.allowInsufficientDirect)
        throw new Error('variant recovery_insufficient_off requires enabled allowInsufficientDirect; select a compatible v14 window');
    if (variant === 'recovery_large_off' && policy.profile.recoveryGroupFallback?.enabled)
        throw new Error('variant recovery_large_off requires group fallback disabled; use explicit recovery_large_group_off');
    const config = merge(policy.profile, VARIANTS[variant]);
    if (config.recoveryTailReclaim?.enabled && !config.recoveryLargeReclaim?.enabled)
        throw new Error('enabled recovery tail requires recovery large; select recovery_tail_off separately');
    if (config.groupStartAdmission?.enabled && (!config.recoveryLargeReclaim?.enabled || !config.precriticalReclaim?.enabled ||
        !config.sharedGroupReclaim?.enabled || !config.executionGuard?.enabled || config.groupPhaseGuard?.enabled))
        throw new Error('enabled group start admission requires recovery/trend/group/guard and old phase prototype off; select group_start_off separately');
    const bc = config.blackCar;
    if (bc && (bc.fastSustainedSeconds > bc.sustainedSeconds || bc.sustainedSeconds > bc.unknownSustainedSeconds))
        throw new Error(`variant ${variant} incompatible with ${policy.build}: require fast <= normal <= unknown; ` +
            'use explicitly paired fast90_normal90 or normal150_unknown180 instead');
    const changes = {};
    for (const [section, fields] of Object.entries(VARIANTS[variant])) for (const [field, after] of Object.entries(fields)) {
        const before = policy.profile[section]?.[field];
        if (before !== after) changes[section + '.' + field] = { before: before ?? null, after };
    }
    return { config, metadata: { policyBuild: policy.build, variant, changes, noEffect: !Object.keys(changes).length } };
}

function codeFor(policy, config) {
    const marker = 'const config = ';
    const start = policy.code.indexOf(marker);
    const end = policy.code.indexOf(';\n    // CONFIG_END', start);
    if (start < 0 || end < 0) throw new Error('unknown policy layout');
    let code = policy.code.slice(0, start) + marker + JSON.stringify(config) + policy.code.slice(end);
    code = code.replace(/const MODE = '(?:observe|delete)';/, "const MODE = 'observe';");
    const build = 'replay-' + crypto.createHash('sha256').update(code).digest('hex').slice(0, 12);
    return code.replace(/const BUILD = '[^']+';/, `const BUILD = '${build}';`);
}

function tickAt(ts, cron) {
    const match = /^(?:\*\/)?(\d+) \* \* \* \* \*$/.exec(cron || '');
    if (!match || !cron.startsWith('*/')) throw new Error('unsupported captured deletion cron');
    const step = Number(match[1]);
    if (step <= 0 || step > 59) throw new Error('unsupported cron interval');
    const minute = Math.floor(ts / 60) * 60;
    return minute + Math.floor((ts - minute) / step) * step;
}

function normalize(hash, t) {
    return { hash, name: t.name, category: t.category, tracker: t.tracker, state: t.state,
        size: t.size, totalSize: t.total_size, completed: t.completed, progress: t.progress,
        uploaded: t.uploaded, downloaded: t.downloaded, uploadSpeed: t.upspeed, downloadSpeed: t.dlspeed,
        addedTime: t.added_on, completedTime: t.completion_on, seeder: t.num_seeds,
        totalSeeder: t.num_complete, leecher: t.num_leechs, totalLeecher: t.num_incomplete, originProp: t };
}

// Unlike readline's async iterator, this yields at most one bounded input chunk at a time.
async function* inputLines(input, limit = 8 * 1024 * 1024) {
    input.setEncoding('utf8');
    let pending = '';
    for await (const chunk of input) {
        pending += chunk;
        let newline;
        while ((newline = pending.indexOf('\n')) >= 0) {
            if (newline > limit) throw new Error('input line exceeds limit');
            const line = pending.slice(0, newline); pending = pending.slice(newline + 1);
            if (line) yield line;
        }
        if (Buffer.byteLength(pending) > limit) throw new Error('input line exceeds limit');
    }
    if (pending.trim()) throw new Error('incomplete input line');
}

async function main() {
    let header;
    const flags = process.argv.slice(2);
    const referenceAllCalls = flags.includes('--reference-all-calls');
    const referenceGlobalLookups = flags.includes('--reference-global-lookups');
    const args = flags.filter(flag => !['--reference-all-calls', '--reference-global-lookups'].includes(flag));
    if (flags.length - args.length !== Number(referenceAllCalls) + Number(referenceGlobalLookups))
        throw new Error('duplicate worker flag');
    const requestedVariant = args[0] === '--variant' && args.length === 2 ? args[1] : null;
    if (args.length && !requestedVariant) throw new Error('invalid worker arguments');
    let frames = 0, peakHeapBytes = 0, pendingFrame = null;
    const started = performance.now();
    const maps = new Map();
    const contexts = new Map();
    const summaries = new Map();
    const invokeAll = new vm.Script('for (const t of md.torrents) policy(md, t)');
    const invokeBatch = new vm.Script('if (md.torrents.length) policy(md, md.torrents[0])');
    for await (const line of inputLines(process.stdin)) {
        let item = JSON.parse(line);
        if (pendingFrame) {
            // Standalone JSON parsing prevents payloads from changing their metadata envelope.
            item = { ...pendingFrame, frame: item };
            pendingFrame = null;
        } else if (header?.frameEncoding === 'split-json-v1') {
            if (item.type !== 'frame-meta') throw new Error('expected frame metadata');
            pendingFrame = item;
            continue;
        }
        if (item.type === 'header') {
            header = item;
            if (header.frameEncoding !== undefined && header.frameEncoding !== 'split-json-v1') throw new Error('unknown frame encoding');
            if (!Array.isArray(header.variants) || !header.variants.length || header.variants.length > 6 ||
                new Set(header.variants).size !== header.variants.length ||
                header.variants.some(v => !Object.hasOwn(VARIANTS, v))) throw new Error('unknown variant');
            if (requestedVariant) {
                if (!header.variants.includes(requestedVariant)) throw new Error('variant not in header');
                header.variants = [requestedVariant];
            }
            // Validate every captured build before processing history; never publish a partial/invalid comparison.
            for (const policy of Object.values(header.policies)) for (const variant of header.variants)
                resolveVariant(policy, variant);
            continue;
        }
        if (!header) throw new Error('missing header');
        if (++frames > 100000) throw new Error('frame limit exceeded');
        if (frames % 100 === 0) peakHeapBytes = Math.max(peakHeapBytes, process.memoryUsage().heapUsed);
        const cid = item.clientId;
        if (!Object.hasOwn(header.aliases, cid) || maps.size > 16) throw new Error('unexpected client');
        let torrents = maps.get(cid);
        if (item.full) torrents = new Map();
        if (!torrents) throw new Error('delta without checkpoint');
        for (const [hash, patch] of Object.entries(item.frame.torrents)) torrents.set(hash, { ...torrents.get(hash), ...patch });
        for (const hash of item.frame.removed) torrents.delete(hash);
        if (torrents.size > 20000) throw new Error('torrent limit exceeded');
        maps.set(cid, torrents);
        const policy = header.policies[item.policyId];
        if (!policy) throw new Error('missing policy snapshot');
        const cron = policy.scheduling.deleteCron || header.fallbackCrons[cid];
        const tick = tickAt(item.ts, cron);
        // Merge every captured delta, but normalize only if a captured cron tick is evaluated.
        let normalized;
        for (const variant of header.variants) {
            const key = cid + ':' + variant;
            let runner = contexts.get(key);
            if (!runner || runner.policyCode !== policy.code) {
                const clock = { now: item.ts * 1000 };
                class Clock extends Date { static now() { return clock.now; } }
                const ctx = vm.createContext({ global: {}, Date: Clock, URL, performance, logger: { info() {} } });
                const resolved = resolveVariant(policy, variant);
                // Resolve immutable standard intrinsics once, in the SAME VM realm. Buffer's
                // numerical hot path otherwise repeatedly resolves them through the VM global
                // proxy. The policy body/config and per-frame snapshots are untouched.
                const body = codeFor(policy, resolved.config);
                const intrinsics = 'Number,Math,Object,Array,Map,Set,JSON,Boolean,Infinity';
                const boundIntrinsics = !referenceGlobalLookups && policy.code.includes('_vertexBufferV4') &&
                    policy.code.includes('const finite = value => typeof value === \'number\' && Number.isFinite(value);');
                const source = boundIntrinsics
                    ? `((${intrinsics}) => (\n${body.replace(/;\s*$/, '')}\n))(${intrinsics})` : body;
                ctx.policy = new vm.Script(source).runInContext(ctx, { timeout: 1000 });
                // Known Buffer policies compute the whole decision on the first call of each snapshot.
                // In forced observe mode every later call is cache-only and cannot issue actions/plans.
                // Keep a full-call reference path and fall back for unknown policy layouts.
                const batchObserve = !referenceAllCalls && policy.code.includes('state.snapshot === maindata.torrents') &&
                    policy.code.includes('state.batches.get(batch)') && policy.code.includes('_vertexBufferV4') &&
                    /const MODE = '(?:observe|delete)';/.test(policy.code);
                runner = { ctx, clock, policyCode: policy.code, metadata: resolved.metadata, lastTick: null, batchObserve, boundIntrinsics };
                contexts.set(key, runner);
            }
            if (runner.lastTick === tick) continue;
            normalized ||= withProvenStorageGroups(Array.from(torrents, ([hash, t]) => normalize(hash, t)));
            runner.lastTick = tick;
            runner.clock.now = item.ts * 1000;
            const s = item.frame.server;
            const md = { clientId: cid, ruleId: 'replay', deleteRuleExecutionId: item.pollId,
                clientAlias: header.aliases[cid], torrents: normalized,
                freeSpaceOnDisk: s.free_space_on_disk, uploadSpeed: s.up_info_speed, downloadSpeed: s.dl_info_speed,
                queuedIO: s.queued_io_jobs, readCacheOverload: s.read_cache_overload, writeCacheOverload: s.write_cache_overload };
            runner.ctx.md = md;
            // Vertex records successful snapshot time as integer Unix seconds; fractional HTTP jitter
            // must not turn three 20-second intervals into 59.98 seconds and delay confirmation.
            runner.ctx.global.runningClient = { [cid]: { maindata: md, lastMaindataSuccessTime: Math.floor(item.ts) } };
            (runner.batchObserve ? invokeBatch : invokeAll).runInContext(runner.ctx, { timeout: 2000 });
            const state = runner.ctx.global._vertexBufferV4?.contexts.get(cid + ':replay');
            if (state?.latest?.reason === 'error') throw new Error('replay policy error: ' + state.latest.message);
            if (item.ts < header.from) continue;
            let summary = summaries.get(key);
            if (!summary) {
                summary = { clientId: cid, alias: header.aliases[cid], variant, evaluations: 0, candidateOccurrences: 0,
                    reasons: {}, emergencyRankingEvaluations: 0, recoveryRankingEvaluations: 0,
                    precriticalRankingEvaluations: 0, precriticalHeldEvaluations: 0,
                    planningChangedEvaluations: 0, groupPlanEvaluations: 0,
                    recoveryGroupFallbackEvaluations: 0, recoveryGroupFallbackSelections: 0,
                    recoveryInsufficientDirectEvaluations: 0, recoveryInsufficientDirectSelections: 0,
                    criticalCapacityEvaluations: 0, criticalCapacitySelections: 0,
                    groupPhaseDeferredEvaluations: 0, groupPhaseDeferredGroups: 0,
                    inventoryQualifiedOccurrences: 0, inventoryEligibleOccurrences: 0, inventorySelections: 0, emergencyCandidateTiers: {},
                    firstCandidates: [], uniqueKeys: new Set(), builds: new Set(), variantProfiles: new Map(),
                    evaluationMode: runner.batchObserve ? 'batch-observe-first-call' : 'reference-all-calls' };
                summaries.set(key, summary);
            }
            summary.evaluations++;
            summary.builds.add(policy.build);
            summary.variantProfiles.set(policy.build, runner.metadata);
            if (state?.latest?.emergencyReclaim?.active) summary.emergencyRankingEvaluations++;
            if (state?.latest?.emergencyReclaim?.phase === 'recovering') summary.recoveryRankingEvaluations++;
            if (state?.latest?.precriticalReclaim?.active) summary.precriticalRankingEvaluations++;
            if (state?.latest?.precriticalHold?.held) summary.precriticalHeldEvaluations++;
            if (state?.latest?.reclaimPlanning?.changed) summary.planningChangedEvaluations++;
            if (state?.decision?.some(c => c.groupReclaim)) summary.groupPlanEvaluations++;
            if (state?.latest?.recoveryTailReclaim) {
                summary.recoveryTailEvaluations = (summary.recoveryTailEvaluations || 0) + (state.latest.recoveryTailReclaim.active ? 1 : 0);
                summary.recoveryTailSelections = (summary.recoveryTailSelections || 0) + (state.latest.recoveryTailReclaim.selected ? 1 : 0);
                const selected = state.decision?.find(c => c.recoveryTailReclaim);
                if (selected) {
                    summary.recoveryTailExamples ||= [];
                    const addedTime = torrents.get(selected.hash)?.added_on;
                    if (summary.recoveryTailExamples.length < 20 && !summary.recoveryTailExamples.some(c =>
                        c.hash === selected.hash && c.addedTime === addedTime)) summary.recoveryTailExamples.push({
                        hash: selected.hash, addedTime, at: item.ts, directReclaimBytes: selected.storage.directReclaimBytes,
                        futureBenefitBytes: selected.futureBenefitBytes, ...selected.recoveryTailReclaim });
                }
            }
            if (state?.latest?.recoveryGroupFallback?.active) summary.recoveryGroupFallbackEvaluations++;
            if (state?.latest?.recoveryGroupFallback?.selected) summary.recoveryGroupFallbackSelections++;
            if (state?.latest?.recoveryGroupFallback?.insufficientDirect) {
                summary.recoveryInsufficientDirectEvaluations++;
                if (state.latest.recoveryGroupFallback.selected) summary.recoveryInsufficientDirectSelections++;
            }
            if (state?.latest?.groupStartAdmission) {
                const gs = state.latest.groupStartAdmission;
                summary.groupStartCheckedEvaluations = (summary.groupStartCheckedEvaluations || 0) + (gs.checked ? 1 : 0);
                summary.groupStartDeferredGroups = (summary.groupStartDeferredGroups || 0) + gs.deferredGroups;
                summary.groupStartChangedEvaluations = (summary.groupStartChangedEvaluations || 0) + (gs.changed ? 1 : 0);
                if (gs.changed) {
                    summary.groupStartExamples ||= [];
                    if (summary.groupStartExamples.length < 20 && !summary.groupStartExamples.some(e =>
                        e.originalGroupHash === gs.originalGroupHash)) summary.groupStartExamples.push({
                        at: item.ts, ...gs });
                }
            }
            if (state?.latest?.reclaimPlanning?.phaseGuard?.deferredGroups) {
                summary.groupPhaseDeferredEvaluations++;
                summary.groupPhaseDeferredGroups += state.latest.reclaimPlanning.phaseGuard.deferredGroups;
            }
            if (state?.latest?.criticalCapacityReclaim?.active) summary.criticalCapacityEvaluations++;
            if (state?.latest?.criticalCapacityReclaim?.selected) summary.criticalCapacitySelections++;
            if (state?.latest?.criticalDownloadedReclaim) {
                summary.criticalDownloadedEvaluations = (summary.criticalDownloadedEvaluations || 0) +
                    (state.latest.criticalDownloadedReclaim.active ? 1 : 0);
                summary.criticalDownloadedSelections = (summary.criticalDownloadedSelections || 0) +
                    (state.latest.criticalDownloadedReclaim.selected ? 1 : 0);
            }
            if (state?.latest?.inventoryRetirement?.evaluated) {
                summary.inventoryQualifiedOccurrences += state.latest.inventoryRetirement.qualified || 0;
                summary.inventoryEligibleOccurrences += state.latest.inventoryRetirement.eligible || 0;
                summary.inventorySelections += state.latest.inventoryRetirement.selected ? 1 : 0;
            }
            for (const c of state?.decision || []) {
                summary.candidateOccurrences++;
                if (c.emergency) summary.emergencyCandidateTiers[c.emergency.tier] =
                    (summary.emergencyCandidateTiers[c.emergency.tier] || 0) + 1;
                summary.reasons[c.reason] = (summary.reasons[c.reason] || 0) + 1;
                const data = torrents.get(c.hash);
                const identity = [c.hash, data?.added_on, c.reason].join(':');
                if (!summary.uniqueKeys.has(identity)) {
                    if (summary.uniqueKeys.size >= 50000) throw new Error('candidate identity limit exceeded');
                    summary.uniqueKeys.add(identity);
                    if (summary.firstCandidates.length < 5000) summary.firstCandidates.push({
                        hash: c.hash, name: data?.name, addedTime: data?.added_on, firstCandidateAt: item.ts,
                        reason: c.reason, free: c.free, reclaimBytes: c.reclaimBytes,
                        uploadSpeed: data?.upspeed, downloadSpeed: data?.dlspeed,
                        policyBuild: policy.build, emergency: c.emergency || null, storage: c.storage || null,
                        precriticalReclaim: state.latest.precriticalReclaim || null,
                        precriticalHold: state.latest.precriticalHold || null,
                        reclaimPlanning: c.reclaimPlanning || null, groupReclaim: c.groupReclaim || null,
                        blackCar: c.blackCar, bandwidthCompetition: c.bandwidthCompetition,
                        criticalLargeReclaim: state.latest.criticalLargeReclaim || null, stalledCleanup: c.stalledCleanup || null,
                        recoveryLargeReclaim: state.latest.recoveryLargeReclaim || null,
                        recoveryGroupFallback: state.latest.recoveryGroupFallback || null,
                        lowReturnEvidence: c.lowReturnEvidence || null,
                        ...(state.latest.criticalCapacityReclaim ? { criticalCapacityState: state.latest.criticalCapacityReclaim } : {}),
                        ...(c.criticalCapacityReclaim ? { criticalCapacityReclaim: c.criticalCapacityReclaim } : {}),
                        ...(c.recoveryTailReclaim ? { recoveryTailReclaim: c.recoveryTailReclaim,
                            recoveryTailState: state.latest.recoveryTailReclaim } : {}),
                        ...(c.criticalDownloadedReclaim ? { criticalDownloadedReclaim: c.criticalDownloadedReclaim,
                            criticalDownloadedState: state.latest.criticalDownloadedReclaim } : {}),
                        ...(c.inventoryRetirement ? { inventoryRetirement: c.inventoryRetirement,
                            inventoryState: state.latest.inventoryRetirement } : {}) });
                }
            }
        }
    }
    if (pendingFrame) throw new Error('incomplete frame payload');
    if (!header || !frames) throw new Error('missing replay input');
    const clients = Array.from(summaries.values(), s => {
        const { uniqueKeys, builds, variantProfiles, ...rest } = s;
        return { ...rest, variantProfiles: [...variantProfiles.values()],
            uniqueLifecycleReasonCandidates: uniqueKeys.size, policyBuilds: [...builds],
            examplesTruncated: uniqueKeys.size > s.firstCandidates.length };
    });
    process.stdout.write(JSON.stringify({ from: header.from, to: header.to, clients,
        workerMetrics: { frames, contexts: contexts.size,
            sameRealmIntrinsicContexts: [...contexts.values()].filter(r => r.boundIntrinsics).length,
            frameEncoding: header.frameEncoding || 'inline-json',
            elapsedSeconds: (performance.now() - started) / 1000,
            peakRssKiB: process.resourceUsage().maxRSS,
            userCpuSeconds: process.resourceUsage().userCPUTime / 1e6,
            systemCpuSeconds: process.resourceUsage().systemCPUTime / 1e6,
            peakHeapBytes: Math.max(peakHeapBytes, process.memoryUsage().heapUsed), jitless: process.execArgv.includes('--jitless') },
        caveats: ['候选仅为影子判定，不执行模拟删除，不估计反事实全天收益。',
            '使用采集快照和捕获的删除 Cron，触发时刻存在一个采样周期左右的对齐误差；实际 Vertex 排队可能另有延迟。',
            '所有版本均保留原始未来数据，无法模拟删除某种后带宽重新分配的影响。',
            '共享组仅在完整快照中同名同大小的全部成员已知共享数均为N-1时恢复合成组身份；其他情况不推断路径。observe不提交组执行计划、不模拟后续成员删除。',
            'observe 回放不执行 true 前的运行时/年龄/待确认动作复核；候选不是实际动作，函数计时也不能代替线上性能。',
            '库存整理默认需要24至36小时新鲜静默证据；例行六小时/30分钟预热不能重建该长历史。observe不消费库存预算、不模拟任务消失，候选可重复。',
            '已识别Buffer策略仅调用每快照首个任务触发全量批评估，省略observe模式无动作的其余缓存调用；不重建逐种调用计时。未知布局保留全调用，可用reference-all-calls路径验证候选等价。'] }));
}

main().catch(error => { process.stderr.write(error.message + '\n'); process.exitCode = 1; });
