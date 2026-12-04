// Vertex Buffer 优先策略 v4，监测格式 v10 兼容扩展：v20 可选成本约束的新组阶段准入；保留v19尾段/v18库存/v17 critical。
// 默认 observe：记录建议，永远返回 false；执行模式为 delete。
// 不配置 Vertex 更新/删除 Cron；不要叠加规则 fitTime。
(maindata, torrent) => {
    // 函数体计时不包含 Vertex 在调用前的 eval 解析，也不包含返回后的网络/等待。
    const highClock = typeof process !== 'undefined' && process.hrtime &&
        typeof process.hrtime.bigint === 'function' ? process.hrtime.bigint : null;
    const perfClock = !highClock && typeof performance !== 'undefined' ? performance : null;
    const callStarted = highClock ? Number(highClock()) / 1e6 : perfClock ? perfClock.now() : Date.now();
    let callPath = 'cache', returnedTrue = false, state;
    try {
    const BUILD = 'buffer-v4.0.0';
    const MODE = 'observe';
    if (typeof global === 'undefined' || !maindata || !torrent ||
        !maindata.clientId || !maindata.ruleId || !Number.isFinite(maindata.deleteRuleExecutionId) ||
        !Array.isArray(maindata.torrents)) return false;

    const root = global._vertexBufferV4 || (global._vertexBufferV4 = { contexts: new Map() });
    const key = maindata.clientId + ':' + maindata.ruleId;
    const batch = maindata.deleteRuleExecutionId;
    state = root.contexts.get(key);
    if (state && state.build === BUILD && state.mode === MODE && state.snapshot === maindata.torrents) {
        const hit = state.batches.get(batch);
        if (hit) {
            return returnAllowed(hit, Date.now() / 1000 <= state.validUntil);
        }
    }

    // 只在本规则实际向 Vertex 返回 true 时记录一次；候选/计划不等于执行成功。
    // 每批次最多 maxDelete 个，不进入普通种子的逐种日志路径，不清空周期统计。
    function recordExecutionReturn(allowed, eventTime) {
        if (!state.loggingEnabled || typeof logger === 'undefined') return;
        const output = typeof logger.info === 'function' ? logger.info : logger.sc;
        if (typeof output !== 'function') return;
        if (!allowed.reported) allowed.reported = new Set();
        if (allowed.reported.has(torrent.hash)) return;
        allowed.reported.add(torrent.hash);
        try {
            const current = state.latest, slot = current.recoveryGroupFallback;
            if (state.capacityWarning && current.freeGiB < current.triggerGiB && slot && slot.insufficientDirect && slot.trendReady &&
                current.reclaimPlanning.eligibleGroups === 0 && state.decision.find(c => c.hash === torrent.hash)?.reason === 'space-low') {
                const previous = state.lastCapacityWarning;
                state.lastCapacityWarning = eventTime;
                if (previous === undefined || eventTime < previous || eventTime - previous > 180) {
                    try { (logger.warn || output).call(logger, 'BUFFER_CAPACITY_WARNING ' + JSON.stringify({ clientId: maindata.clientId,
                        ruleId: maindata.ruleId, time: eventTime, freeGiB: current.freeGiB, cadenceSeconds: slot.actionCadenceSeconds,
                        maxSafeGiB: slot.maxSafeCompletedDirectEstimateGiB, estimatedConsumptionGiB: slot.consumptionPerSlotGiB,
                        action: 'warning-only' })); } catch (_) { /* keep the authoritative return event */ }
                }
            }
            output.call(logger, 'BUFFER_POLICY_EVENT ' + JSON.stringify({
                eventVersion: 1, kind: 'delete-returned',
                eventId: [BUILD, maindata.clientId, maindata.ruleId, batch, torrent.hash, eventTime].join(':'),
                build: BUILD, mode: MODE, clientId: maindata.clientId, ruleId: maindata.ruleId,
                executionId: batch, time: eventTime, sampleTime: state.latest.sampleTime,
                runtimeId: state.runtimeId, generation: state.generation, freeGiB: state.latest.freeGiB,
                triggerGiB: state.latest.triggerGiB, recoverGiB: state.latest.recoverGiB,
                targetGiB: state.latest.targetGiB, emergencyReclaim: state.latest.emergencyReclaim,
                precriticalReclaim: state.latest.precriticalReclaim, precriticalHold: state.latest.precriticalHold,
                reclaimPlanning: state.latest.reclaimPlanning,
                ...(state.latest.groupStartAdmission ? { groupStartAdmission: state.latest.groupStartAdmission } : {}),
                criticalLargeReclaim: state.latest.criticalLargeReclaim,
                recoveryLargeReclaim: state.latest.recoveryLargeReclaim,
                ...(state.latest.recoveryTailReclaim ? { recoveryTailReclaim: state.latest.recoveryTailReclaim } : {}),
                recoveryGroupFallback: state.latest.recoveryGroupFallback,
                criticalCapacityReclaim: state.latest.criticalCapacityReclaim,
                criticalDownloadedReclaim: state.latest.criticalDownloadedReclaim,
                inventoryRetirement: state.latest.inventoryRetirement,
                executionGuard: state.lastReturnGuard,
                candidate: state.decision.find(x => x.hash === torrent.hash)
            }));
        } catch (_) { /* 观测日志故障不改变已通过保护检查的返回结果。 */ }
    }

    // V22_ACTIVITY_HELPERS_START：稀疏保守分桶，只记录实际计数增量；不按瞬时速度反推历史。
    function inventoryActivityWindow(record, at, uploaded, downloaded, span, maxSpan, recentSeconds, connected, sameStamp) {
        let window = record.activityWindow;
        if (!window || window.version !== 1 || window.at !== record.at ||
            window.uploadedCounter !== record.uploaded || window.downloadedCounter !== record.downloaded || (!connected && !sameStamp)) {
            window = { version: 1, at, since: connected || sameStamp ? record.at - record.quietSeconds : at,
                long: [], recent: [] };
        }
        const add = (buckets, seconds, retain) => {
            // 完整计入跨边界增量并延迟到桶尾过期；宁可多计旧流量，不对边界插值少计。
            while (buckets.length && buckets[0][0] <= at - retain) buckets.shift();
            const up = connected || sameStamp ? uploaded - record.uploaded : 0;
            const down = connected || sameStamp ? downloaded - record.downloaded : 0;
            if (up > 0 || down > 0) {
                const end = (Math.floor(at / seconds) + 1) * seconds;
                let bucket = buckets[buckets.length - 1];
                if (!bucket || bucket[0] !== end) { bucket = [end, 0, 0]; buckets.push(bucket); }
                bucket[1] += up; bucket[2] += down;
            }
        };
        add(window.long, 3600, maxSpan);
        add(window.recent, 300, 3600);
        const sum = (buckets, seconds) => {
            let up = 0, down = 0;
            for (const bucket of buckets) if (bucket[0] > at - seconds) { up += bucket[1]; down += bucket[2]; }
            return [up, down];
        };
        const long = sum(window.long, span), recent = sum(window.recent, recentSeconds);
        window.at = at; window.uploadedCounter = uploaded; window.downloadedCounter = downloaded;
        record.activityWindow = window;
        return { schema: 'bounded-transfer-v1', at, coverageSeconds: Math.max(0, at - window.since),
            windowSeconds: span, recentSeconds, uploadedBytes: long[0], downloadedBytes: long[1],
            recentUploadedBytes: recent[0], recentDownloadedBytes: recent[1],
            uploadedCounter: uploaded, downloadedCounter: downloaded };
    }
    function inventoryActivityAllowed(evidence, uploaded, downloaded, uploadSpeed, downloadSpeed, policy) {
        if (!evidence || evidence.schema !== 'bounded-transfer-v1' ||
            ![evidence.coverageSeconds, evidence.windowSeconds, evidence.recentSeconds,
                evidence.uploadedBytes, evidence.downloadedBytes, evidence.recentUploadedBytes, evidence.recentDownloadedBytes,
                evidence.uploadedCounter, evidence.downloadedCounter, uploaded, downloaded, uploadSpeed, downloadSpeed]
                .every(x => Number.isFinite(x) && x >= 0) || evidence.windowSeconds <= 0 || evidence.recentSeconds <= 0 ||
            evidence.coverageSeconds < Math.max(evidence.windowSeconds, evidence.recentSeconds) ||
            uploaded < evidence.uploadedCounter || downloaded < evidence.downloadedCounter)
            return false;
        // 缓存增量保守计入长/短两个窗口；不因时间经过而给缓存候选退还任何额度。
        const up = uploaded - evidence.uploadedCounter, down = downloaded - evidence.downloadedCounter;
        return evidence.uploadedBytes + up <= policy.maxUploadMiBPerDay * 1048576 * evidence.windowSeconds / 86400 &&
            evidence.downloadedBytes + down <= policy.maxDownloadMiBPerDay * 1048576 * evidence.windowSeconds / 86400 &&
            evidence.recentUploadedBytes + up <= policy.maxRecentUploadMiB * 1048576 &&
            evidence.recentDownloadedBytes + down <= policy.maxRecentDownloadMiB * 1048576 &&
            uploadSpeed <= policy.maxUploadKiB * 1024 && downloadSpeed <= policy.maxDownloadKiB * 1024;
    }
    // V22_ACTIVITY_HELPERS_END

    // Partial-download evidence: sparse checkpoints, conservative boundary charging, never backfill from added time.
    function slowFields(t) {
        const raw = t.originProp || {};
        return { connected: t.leecher ?? raw.num_leechs, swarm: t.totalLeecher ?? raw.num_incomplete,
            tags: t.tags ?? raw.tags, dlLimit: raw.dl_limit, upLimit: raw.up_limit };
    }
    // Sparse positive counter deltas, not instantaneous speed. Charge a boundary-crossing delta in full;
    // never infer low upload from an unknown fraction. Both BHS windows align with the 20s buckets.
    function slowUploadMeans(r, uploaded, at, period, recent) {
        let w = r.uploadWindow;
        if (uploaded > r.up) {
            if (!w) w = r.uploadWindow = { base:r.up, bins:[] };
            const width = Math.max(20, Math.ceil(period/360)), end = Math.ceil(at/width)*width;
            const last = w.bins[w.bins.length-1];
            if (last && last[0] === end) last[1] = uploaded;
            else w.bins.push([end,uploaded]); // <=361 occupied bins, no allocation for an idle torrent
        }
        if (!w) return [0,0];
        while (w.bins.length && w.bins[0][0] <= at-period) w.base = w.bins.shift()[1];
        if (!w.bins.length) { delete r.uploadWindow; return [0,0]; }
        let recentBase = w.base;
        for (let i=w.bins.length-1; i>=0; i--) {
            if (w.bins[i][0] <= at-recent) { recentBase = w.bins[i][1]; break; }
        }
        return [(uploaded-w.base)/period,(uploaded-recentBase)/recent];
    }
    function slowEvidence(t, stats, at, fresh, safe, shares, cfg, excludes) {
        const f = slowFields(t), period = cfg.observedSeconds, recent = cfg.recentSeconds;
        const nn = n => Number.isFinite(n) && n >= 0;
        const tagProtection = /(?:^|[|,;\s])(?:HR|H&R|rescue|\d+\s*H|R\d+(?:\.\d+)?)(?=$|[|,;\s])/i;
        const uc = cfg.uploadKiB * 1024, dc = cfg.downloadKiB * 1024;
        if (!safe || !fresh || !['stalledDL','downloading'].includes(t.state) || !Number.isInteger(shares) || shares < 0 ||
            typeof t.category !== 'string' || typeof f.tags !== 'string' || tagProtection.test(t.category) || tagProtection.test(f.tags) ||
            excludes.some(k => f.tags.toLowerCase().includes(k)) || ![t.uploadSpeed,t.downloadSpeed,t.completed].every(nn) ||
            !(t.progress > 0 && t.progress < 1 && t.completed > 0 && t.completed < t.size) ||
            ![f.connected,f.swarm].every(n => Number.isSafeInteger(n) && n >= 0) || ![f.dlLimit,f.upLimit].every(Number.isFinite) ||
            (f.dlLimit > 0 && f.dlLimit <= dc) || (f.upLimit > 0 && f.upLimit <= uc)) {
            delete stats.slow; return null;
        }
        const high = f.connected > cfg.maxLeechers || f.swarm > cfg.maxLeechers;
        let r = stats.slow;
        if (!r || at <= r.at || at-r.at > cfg.maxGapSeconds || r.name !== t.name || r.path !== t.savePath || r.size !== t.size ||
            r.category !== t.category || r.tags !== f.tags || r.shared !== (shares > 0) || t.completed < r.done || t.progress < r.progress ||
            t.uploaded < r.up || t.downloaded < r.down) {
            r = stats.slow = { name:t.name,path:t.savePath,size:t.size,category:t.category,tags:f.tags,shared:shares>0,
                points:[],highSeconds:0,quiet:0,at,high,zero:false };
        }
        const uploadMeans = cfg.strictUploadWindows ? slowUploadMeans(r,t.uploaded,at,period,recent) : null;
        const gap = at-r.at, zero = t.downloadSpeed === 0 && t.uploadSpeed === 0;
        // Only adjacent, fresh observations of newly completed bytes are proof of progress. No ETA from retries or a speed gauge.
        if (cfg.verifiedFinishGraceSeconds != null && gap > 0 && t.completed > r.done) r.lastAdvanceAt = at;
        r.highSeconds += high || r.high ? gap : 0;
        r.quiet = zero && r.zero && t.completed === r.done && t.downloaded === r.down && t.uploaded === r.up ? r.quiet + gap : 0;
        r.at=at; r.high=high; r.zero=zero; r.up=t.uploaded; r.down=t.downloaded; r.done=t.completed; r.progress=t.progress;
        const points = r.points;
        if (!points.length || at-points[points.length-1][0] >= 120) points.push([at,r.up,r.down,r.done,r.highSeconds]);
        while (points.length > 1 && points[1][0] <= at-period) points.shift();
        const base = points[0], observed = at-base[0];
        let why = 'observing', evidence;
        if (observed >= period) {
            let i = points.length-1; while (i>0 && points[i][0]>at-recent) i--;
            const p = points[i], rate = (a,b) => Math.max(r.down-a[2],r.done-a[3])/b;
            const recentDown=rate(p,recent), down=rate(base,period);
            const [up,recentUp] = uploadMeans || [(r.up-base[1])/period,(r.up-p[1])/recent];
            const uploadProtected = uploadMeans ? up >= uc || recentUp >= uc : up > uc || recentUp > uc;
            const remaining = t.size-t.completed;
            let nearFinish;
            if (cfg.verifiedFinishGraceSeconds == null) {
                nearFinish = (t.progress >= 0.98 && r.quiet < 86400) || remaining <= Math.max(t.downloadSpeed,recentDown)*86400;
            } else {
                // Slow partials only. The checkpoint may precede the 15min boundary: divide by its real span, not 900.
                const recentCompletedBps = (r.done-p[3])/(at-p[0]);
                const advanceAge = Number.isFinite(r.lastAdvanceAt) ? at-r.lastAdvanceAt : null;
                const eta = recentCompletedBps > 0 && advanceAge !== null && advanceAge <= 120 ? remaining/recentCompletedBps : null;
                nearFinish = eta !== null && eta <= cfg.verifiedFinishGraceSeconds;
                evidence = { progress:t.progress, remainingBytes:remaining, uploadBps:up, downloadBps:down,
                    recentUploadBps:recentUp, recentDownloadBps:recentDown, recentCompletedBps, secondsSinceAdvance:advanceAge,
                    verifiedEtaSeconds:eta, graceSeconds:cfg.verifiedFinishGraceSeconds };
            }
            why = high || r.highSeconds-base[4] > period*0.10 ? 'demand' :
                t.uploadSpeed > 2*uc || t.downloadSpeed > 2*dc || uploadProtected || down > dc ||
                recentDown > dc ? 'traffic' : nearFinish ? 'near-finish' :
                at-t.addedTime < cfg.minAgeSeconds ? 'age' : 'qualified';
        }
        return { status:why, observedSeconds:Math.min(period,observed), quietSeconds:r.quiet, connected:f.connected, swarm:f.swarm,
            shared:shares>0, ...(evidence ? { finishEvidence:evidence } : {}) };
    }

    // 原生执行端负责持有和核销。只排除动作目标，不从共享文件、库存或空间统计中移除任务。
    function dispatchHeld(runtime, hash) {
        return state.guardedDispatch && runtime?.bufferDeletePending?.has(hash);
    }

    // 仅对计划返回 true 的任务复核；库存低频发放额外 O(n) 检查数量/保留同伴，不查询 qB、不写逐种拒绝日志。
    function returnAllowed(allowed, valid = true) {
        if (MODE !== 'delete' || !valid || !allowed.has(torrent.hash)) return false;
        const eventTime = Date.now() / 1000;
        const guard = state.guardConfig;
        if (state.guardedDispatch && (!guard.enabled || typeof maindata.registerDeletePermit !== 'function')) return false;
        state.lastReturnGuard = { enabled: Boolean(guard && guard.enabled), result: 'disabled' };
        if (guard && guard.enabled) {
            const at = Date.now() / 1000;
            const candidate = state.decision.find(c => c.hash === torrent.hash);
            const runtime = global.runningClient && global.runningClient[maindata.clientId];
            const age = runtime && Number.isFinite(runtime.lastMaindataSuccessTime)
                ? at - runtime.lastMaindataSuccessTime : null;
            const identity = candidate && candidate.guardIdentity;
            const space = candidate && ['space-low', 'space-critical'].includes(candidate.reason);
            const critical = space && state.latest.critical === true;
            let blocked = null, degraded = false;
            if (!candidate || !identity) blocked = 'missing-candidate';
            else if (!runtime || !runtime.maindata || runtime.maindata.torrents !== maindata.torrents)
                blocked = 'runtime-snapshot-mismatch';
            else if (runtime.status === false) blocked = 'runtime-unhealthy';
            else if (dispatchHeld(runtime, torrent.hash)) blocked = 'dispatch-pending';
            else if (age === null || age < 0 || runtime.lastMaindataSuccessTime <= 0) blocked = 'invalid-snapshot-time';
            else if (age > guard.maxSnapshotAgeSeconds) {
                // 陈旧 critical 只允许仍满足普通资格的完成目标，绝不延长紧急软保护绕过。
                degraded = !candidate.criticalDownloadedGuard && critical && age <= guard.criticalMaxSnapshotAgeSeconds && candidate.complete === true &&
                    candidate.emergency && candidate.emergency.softReasons.length === 0;
                if (!degraded) blocked = 'snapshot-too-old';
            }
            if (!blocked && (torrent.addedTime !== identity.addedTime || torrent.size !== identity.size ||
                torrent.name !== identity.name || torrent.category !== identity.category ||
                torrent.tracker !== identity.tracker || torrent.savePath !== identity.savePath ||
                torrent.state !== identity.state || torrent.progress !== identity.progress ||
                !Number.isFinite(torrent.uploaded) || torrent.uploaded < identity.uploaded ||
                !Number.isFinite(torrent.downloaded) || torrent.downloaded < identity.downloaded)) blocked = 'target-changed';
            if (!blocked && space && (!critical || degraded)) {
                const speed = Number.isFinite(torrent.uploadSpeed) ? torrent.uploadSpeed : 0;
                const globalUp = Number.isFinite(maindata.uploadSpeed) ? maindata.uploadSpeed : 0;
                if (speed >= guard.activeUploadBytes && (speed >= guard.activeCapacityBytes ||
                    (globalUp > 0 && speed / globalUp >= guard.activeUploadShare))) blocked = 'current-active-upload';
            }
            if (!blocked && (candidate.criticalLargeGuard || candidate.recoveryLargeGuard)) {
                const speed = torrent.uploadSpeed, globalUp = maindata.uploadSpeed;
                if (!Number.isFinite(speed) || speed < 0 || !Number.isFinite(globalUp) || globalUp < 0 ||
                    (speed >= guard.activeUploadBytes && (speed >= guard.activeCapacityBytes ||
                        (globalUp > 0 && speed / globalUp >= guard.activeUploadShare))))
                    blocked = candidate.criticalLargeGuard ? 'critical-upload-recovered' : 'recovery-upload-recovered';
                else if (torrent.completed !== identity.completed || torrent.progress !== 1) blocked = 'target-changed';
            }
            // v19 仅原普通资格的完成直接目标；缓存返回不能跨水位/计数/共享变化使用尾段重排。
            const tailGuard = candidate && candidate.recoveryTailGuard;
            if (!blocked && tailGuard) {
                if (age > guard.maxSnapshotAgeSeconds || !Number.isFinite(maindata.freeSpaceOnDisk) ||
                    maindata.freeSpaceOnDisk !== tailGuard.freeBytes ||
                    maindata.freeSpaceOnDisk >= tailGuard.recoverBytes)
                    blocked = 'recovery-tail-resource-changed';
                else if (torrent.progress !== 1 || torrent.completed !== identity.completed ||
                    torrent.completedTime !== identity.completedTime || torrent.uploaded !== identity.uploaded ||
                    torrent.downloaded !== identity.downloaded || !Number.isFinite(torrent.uploadSpeed) || torrent.uploadSpeed < 0 ||
                    !Number.isFinite(torrent.downloadSpeed) || torrent.downloadSpeed < 0 ||
                    !Number.isFinite(maindata.uploadSpeed) || maindata.uploadSpeed < 0 ||
                    !Number.isFinite(maindata.downloadSpeed) || maindata.downloadSpeed < 0)
                    blocked = 'recovery-tail-evidence-changed';
                else {
                    const peers = maindata.torrents.filter(t => t && t.name === identity.name &&
                        t.size === identity.size && t.savePath === identity.savePath);
                    if (peers.length !== 1 || peers[0].hash !== torrent.hash) blocked = 'recovery-tail-sharing-changed';
                }
            }
            // v17 仅实时 critical：不能借用旧完成档的陈旧许可，也不能把新增共享同伴当直接释放。
            const downloadedGuard = candidate && candidate.criticalDownloadedGuard;
            if (!blocked && downloadedGuard) {
                const recentUp = Math.max(torrent.uploadSpeed, downloadedGuard.uploadBps);
                const uploadRank = recentUp < guard.activeUploadBytes ? 0 :
                    recentUp >= guard.activeCapacityBytes || (maindata.uploadSpeed > 0 &&
                        recentUp / maindata.uploadSpeed >= guard.activeUploadShare) ? 2 : 1;
                if (age > guard.maxSnapshotAgeSeconds || !Number.isFinite(maindata.freeSpaceOnDisk) ||
                    maindata.freeSpaceOnDisk < 0 || maindata.freeSpaceOnDisk >= downloadedGuard.criticalBytes)
                    blocked = 'critical-downloaded-resource-recovered';
                else if (!Number.isFinite(torrent.completed) || torrent.completed <= 0 || torrent.completed > torrent.size ||
                    torrent.completed !== identity.completed || torrent.completedTime !== identity.completedTime ||
                    torrent.uploaded !== identity.uploaded || torrent.downloaded !== identity.downloaded ||
                    !Number.isFinite(torrent.uploadSpeed) || torrent.uploadSpeed < 0 ||
                    !Number.isFinite(torrent.downloadSpeed) || torrent.downloadSpeed < 0 ||
                    !Number.isFinite(maindata.uploadSpeed) || maindata.uploadSpeed < 0 ||
                    !Number.isFinite(maindata.downloadSpeed) || maindata.downloadSpeed < 0)
                    blocked = 'critical-downloaded-evidence-changed';
                else if (uploadRank > downloadedGuard.uploadRank ||
                    torrent.uploadSpeed > Math.max(downloadedGuard.uploadBps, guard.activeUploadBytes))
                    blocked = 'critical-downloaded-upload-recovered';
                else {
                    const peers = maindata.torrents.filter(t => t && t.name === identity.name &&
                        t.size === identity.size && t.savePath === identity.savePath);
                    const hashes = new Set(peers.map(t => t.hash));
                    if (!downloadedGuard.members || typeof identity.name !== 'string' || !identity.name ||
                        typeof identity.savePath !== 'string' || !identity.savePath || peers.length !== hashes.size ||
                        hashes.size !== downloadedGuard.members.size || [...hashes].some(h => !downloadedGuard.members.has(h)))
                        blocked = 'critical-downloaded-sharing-changed';
                }
            }
            // v16 升级不能使用陈旧 critical 的降级许可；重新核对低上传证据、存储与当前余量。
            const capacityGuard = candidate && candidate.criticalCapacityGuard;
            if (!blocked && capacityGuard) {
                const peers = maindata.torrents.filter(t => t && t.name === identity.name &&
                    t.size === identity.size && t.savePath === identity.savePath);
                if (age > guard.maxSnapshotAgeSeconds || !Number.isFinite(maindata.freeSpaceOnDisk) ||
                    maindata.freeSpaceOnDisk < 0 || maindata.freeSpaceOnDisk >= capacityGuard.criticalBytes)
                    blocked = 'critical-capacity-resource-recovered';
                else if (typeof identity.name !== 'string' || !identity.name ||
                    typeof identity.savePath !== 'string' || !identity.savePath || peers.length !== 1 ||
                    peers[0].hash !== torrent.hash) blocked = 'critical-capacity-sharing-changed';
                else if (!capacityGuard.stats.capacityWasLow ||
                    capacityGuard.stats.capacityLowSeconds < capacityGuard.requiredSeconds ||
                    torrent.uploaded !== identity.uploaded || torrent.downloaded !== identity.downloaded ||
                    !Number.isFinite(torrent.completed) || torrent.completed <= 0 || torrent.completed > torrent.size ||
                    torrent.completed !== identity.completed || torrent.completedTime !== identity.completedTime ||
                    !Number.isFinite(maindata.uploadSpeed) || maindata.uploadSpeed < 0 ||
                    !Number.isFinite(maindata.downloadSpeed) || maindata.downloadSpeed < 0 ||
                    !Number.isFinite(torrent.uploadSpeed) || torrent.uploadSpeed < 0 ||
                    torrent.uploadSpeed > capacityGuard.maxUploadBps ||
                    !Number.isFinite(torrent.downloadSpeed) || torrent.downloadSpeed < 0 ||
                    (!candidate.complete && capacityGuard.remainingBytes <= capacityGuard.finishBytes &&
                        torrent.downloadSpeed > 0 && capacityGuard.remainingBytes / torrent.downloadSpeed <= capacityGuard.finishSeconds))
                    blocked = 'critical-capacity-evidence-changed';
                else if ([...state.pendingSpace].some(([hash, p]) => p.batch !== batch &&
                    at - p.at < guard.pendingSeconds)) blocked = 'critical-capacity-pending';
            }
            if (!blocked && candidate.reason === 'stalled-zero-progress') {
                if (!['stalledDL', 'downloading', 'forcedDL'].includes(torrent.state) || torrent.progress !== 0 ||
                    torrent.completed !== 0 || torrent.uploaded !== 0 || torrent.downloaded !== 0 ||
                    torrent.uploadSpeed !== 0 || torrent.downloadSpeed !== 0) blocked = 'stalled-progress-recovered';
                else if (!Number.isFinite(maindata.freeSpaceOnDisk) ||
                    maindata.freeSpaceOnDisk < state.latest.triggerGiB * 1073741824 ||
                    state.latest.spacePressure || state.latest.ioPressure || state.latest.bandwidthPressure)
                    blocked = 'stalled-resource-priority';
            }
            if (!blocked && candidate.slowGuard) {
                const g = candidate.slowGuard, f = slowFields(torrent);
                const family = maindata.torrents.filter(t => t && t.name === identity.name && t.size === identity.size && t.savePath === identity.savePath);
                if (age > guard.maxSnapshotAgeSeconds || !Number.isFinite(maindata.freeSpaceOnDisk) ||
                    maindata.freeSpaceOnDisk < state.latest.triggerGiB * 1073741824 || state.latest.spacePressure || state.latest.ioPressure ||
                    state.latest.bandwidthPressure || state.activeGroup || state.pendingSpace.size || at-state.lastSlowAt < g.interval ||
                    !['stalledDL','downloading'].includes(torrent.state) || torrent.completed !== identity.completed ||
                    torrent.uploaded !== identity.uploaded || torrent.downloaded !== identity.downloaded || torrent.uploadSpeed !== g.up || torrent.downloadSpeed !== g.down ||
                    f.connected !== g.f.connected || f.swarm !== g.f.swarm || f.tags !== g.f.tags || f.dlLimit !== g.f.dlLimit || f.upLimit !== g.f.upLimit ||
                    !Object.keys(g.resources).every(k => maindata[k] === g.resources[k]) ||
                    !g.members || family.length !== g.members.size || family.some(t => !g.members.has(t.hash)) || new Set(family.map(t=>t.hash)).size !== family.length)
                    blocked = 'slow-evidence-changed';
            }
            // v12：确认与保护都使用同一份新鲜计数证据；低迷全局中的相对份额不能单独否决。
            const returnGuard = candidate && candidate.lowReturnGuard;
            if (!blocked && returnGuard) {
                const validRates = Number.isFinite(torrent.uploadSpeed) && torrent.uploadSpeed >= 0 &&
                    Number.isFinite(torrent.downloadSpeed) && torrent.downloadSpeed >= 0 &&
                    Number.isFinite(maindata.uploadSpeed) && maindata.uploadSpeed >= 0 &&
                    Number.isFinite(maindata.downloadSpeed) && maindata.downloadSpeed >= 0;
                const recentUp = validRates ? Math.max(torrent.uploadSpeed, returnGuard.uploadBps) : Infinity;
                const recentDown = validRates ? Math.min(torrent.downloadSpeed, returnGuard.downloadBps) : 0;
                const share = maindata.downloadSpeed > 0 ? recentDown / maindata.downloadSpeed : 0;
                if (!validRates || recentDown < returnGuard.minDownloadBps ||
                    (recentDown < returnGuard.minCapacityBps &&
                        (recentDown < returnGuard.shareMinDownloadBps || share < returnGuard.minDownloadShare)) ||
                    maindata.downloadSpeed < returnGuard.minGlobalDownloadBps || recentUp / recentDown >= returnGuard.maxRatio)
                    blocked = 'low-return-rate-recovered';
                else if (recentUp >= returnGuard.materialUploadBps) blocked = 'low-return-upload-recovered';
                else if (torrent.uploaded !== identity.uploaded || torrent.downloaded !== identity.downloaded ||
                    torrent.completed !== identity.completed) blocked = 'low-return-counters-changed';
            }
            // 旧高速路径仍兼容；v12 的共同 guard 已处理绝对上传保护，不再追加相对份额否决。
            const highGuard = candidate && candidate.highLoadGuard;
            if (!blocked && highGuard) {
                const currentUp = torrent.uploadSpeed, currentDown = torrent.downloadSpeed;
                const validRates = Number.isFinite(currentUp) && currentUp >= 0 &&
                    Number.isFinite(currentDown) && currentDown >= 0 &&
                    Number.isFinite(maindata.uploadSpeed) && maindata.uploadSpeed >= 0 &&
                    Number.isFinite(maindata.downloadSpeed) && maindata.downloadSpeed >= 0;
                const recentUp = validRates ? Math.max(currentUp, highGuard.uploadBps) : Infinity;
                const recentDown = validRates ? Math.min(currentDown, highGuard.downloadBps) : 0;
                const share = maindata.downloadSpeed > 0 ? recentDown / maindata.downloadSpeed : 0;
                if (!validRates || recentDown < highGuard.minDownloadBps ||
                    (recentDown < highGuard.minCapacityBps && share < highGuard.minDownloadShare) ||
                    recentUp / recentDown >= highGuard.maxRatio) blocked = 'high-load-return-recovered';
                else if (!returnGuard && recentUp >= guard.activeUploadBytes && maindata.uploadSpeed > 0 &&
                    recentUp / maindata.uploadSpeed >= guard.activeUploadShare) blocked = 'current-active-upload';
                else if (torrent.uploaded !== identity.uploaded || torrent.downloaded !== identity.downloaded ||
                    torrent.completed !== identity.completed)
                    blocked = 'high-load-counters-changed';
            }
            // 组级动作只接受选择时逐成员合格的同一组；仅此有界动作路径复核组成员，不逐种扫描。
            const groupGuard = candidate && candidate.groupGuard;
            if (!blocked && groupGuard) {
                const peers = maindata.torrents.filter(t => t && t.name === identity.name &&
                    t.size === identity.size && t.savePath === identity.savePath);
                const unique = new Map(peers.map(t => [t.hash, t]));
                let totalUpload = 0;
                if (unique.size !== groupGuard.members.length) blocked = 'group-membership-changed';
                for (const member of groupGuard.members) {
                    const t = unique.get(member.hash), id = member.identity;
                    if (!t || dispatchHeld(runtime, member.hash) || t.addedTime !== id.addedTime || t.name !== id.name || t.size !== id.size ||
                        t.savePath !== id.savePath || t.category !== id.category || t.tracker !== id.tracker ||
                        t.state !== id.state || t.progress !== id.progress || t.completedTime !== id.completedTime || t.completed !== id.completed ||
                        !Number.isFinite(t.uploaded) || t.uploaded < id.uploaded ||
                        !Number.isFinite(t.downloaded) || t.downloaded < id.downloaded ||
                        !Number.isFinite(t.uploadSpeed) || t.uploadSpeed < 0) blocked = blocked || 'group-member-changed';
                    else totalUpload += Math.max(t.uploadSpeed, member.rankingUploadBps);
                }
                if (totalUpload >= groupGuard.maxUploadBps) blocked = blocked || 'group-upload-recovered';
                if (at > groupGuard.expiresAt) blocked = blocked || 'group-plan-expired';
            }
            // 库存路径独立预算/长静默证据；缓存返回仍复核目标、保留同伴、数量与资源。
            const inventory = candidate && candidate.inventoryGuard;
            const inventoryIssued = Boolean(allowed.inventoryIssued && allowed.inventoryIssued.has(torrent.hash));
            if (!blocked && inventory) {
                const store = inventory.store, cfg = inventory.config;
                const minimumSeed = inventory.minSeedSeconds;
                const lowActivity = cfg.lowActivity.enabled;
                const trafficOK = lowActivity ? inventoryActivityAllowed(inventory.activityEvidence,
                    torrent.uploaded, torrent.downloaded, torrent.uploadSpeed, torrent.downloadSpeed, cfg.lowActivity) :
                    torrent.uploadSpeed === 0 && torrent.downloadSpeed === 0 &&
                        torrent.uploaded === identity.uploaded && torrent.downloaded === identity.downloaded;
                const seedTime = torrent.originProp && torrent.originProp.seeding_time;
                const reportedSeedOK = seedTime === undefined ? inventory.record.seedSeconds >= minimumSeed :
                    Number.isFinite(seedTime) && seedTime >= minimumSeed &&
                    (!Number.isFinite(inventory.record.reportedSeed) || seedTime >= inventory.record.reportedSeed);
                if (!root.inventoryV1 || root.inventoryV1.get(key + ':' + MODE) !== store || store.signature !== inventory.signature ||
                    store.tasks.get(torrent.hash) !== inventory.record || !inventory.record.fresh ||
                    (!lowActivity && inventory.record.quietSeconds < inventory.requiredQuietSeconds) || !trafficOK || !reportedSeedOK ||
                    torrent.progress !== 1 || torrent.completed !== identity.completed || torrent.completedTime !== identity.completedTime ||
                    !Number.isFinite(torrent.completedTime) || at - torrent.completedTime < minimumSeed ||
                    !['uploading', 'stalledUP', 'forcedUP'].includes(torrent.state))
                    blocked = 'inventory-evidence-changed';
                if (!blocked && (state.latest.spacePressure || state.latest.ioPressure ||
                    (!cfg.oldSeedMode && state.latest.bandwidthPressure) ||
                    state.activeGroup || state.pendingSpace.size || !Number.isFinite(maindata.freeSpaceOnDisk) ||
                    maindata.freeSpaceOnDisk < inventory.freeFloorBytes ||
                    !Number.isFinite(maindata.downloadSpeed) || maindata.downloadSpeed < 0 ||
                    (cfg.oldSeedMode && (!Number.isFinite(maindata.uploadSpeed) || maindata.uploadSpeed < 0)) ||
                    (!cfg.oldSeedMode && maindata.downloadSpeed >= inventory.maxDownloadBps) ||
                    !Number.isFinite(maindata.queuedIO) || maindata.queuedIO < 0 || maindata.queuedIO >= state.latest.ioThresholds.queuedIO ||
                    !Number.isFinite(maindata.readCacheOverload) || maindata.readCacheOverload < 0 ||
                    !Number.isFinite(maindata.writeCacheOverload) || maindata.writeCacheOverload < 0 ||
                    Math.max(maindata.readCacheOverload, maindata.writeCacheOverload) >= state.latest.ioThresholds.overloadPercent))
                    blocked = 'inventory-resource-priority';
                if (!blocked) {
                    const hashes = new Set(); let count = 0;
                    for (const t of maindata.torrents) {
                        if (!t || typeof t.hash !== 'string' || !t.hash || hashes.has(t.hash) || t.progress !== 1) continue;
                        hashes.add(t.hash);
                        const category = typeof t.category === 'string' ? t.category.toLowerCase() : '';
                        let host = typeof t.tracker === 'string' ? t.tracker.toLowerCase() : '';
                        if (host.includes('://')) { try { host = new URL(host).hostname; } catch (_) { host = ''; } }
                        if (!inventory.excludes.some(x => category.includes(x)) &&
                            !inventory.excludedTrackers.some(x => host === x || host.endsWith('.' + x))) count++;
                    }
                    if (!store.active || count <= cfg.resumeCompleted) blocked = 'inventory-count-recovered';
                    const peer = inventory.companion && maindata.torrents.find(t => t && t.hash === inventory.companion.hash);
                    if (!blocked && inventory.companion && (!peer || dispatchHeld(runtime, peer.hash) || peer.hash === torrent.hash ||
                        peer.addedTime !== inventory.companion.addedTime || peer.name !== torrent.name ||
                        peer.size !== torrent.size || peer.savePath !== torrent.savePath || peer.progress !== 1 ||
                        !['uploading', 'stalledUP', 'forcedUP'].includes(peer.state))) blocked = 'inventory-companion-changed';
                    if (!blocked && cfg.oldSeedMode && !inventory.companion) {
                        const peers = maindata.torrents.filter(t => t && t.name === torrent.name &&
                            t.size === torrent.size && t.savePath === torrent.savePath);
                        if (typeof torrent.savePath !== 'string' || !torrent.savePath ||
                            peers.length !== 1 || peers[0].hash !== torrent.hash) blocked = 'inventory-unique-storage-changed';
                    }
                    if (!blocked && !inventoryIssued && (at < store.lastIssuedAt || at - store.lastIssuedAt < cfg.intervalSeconds ||
                        store.issuedAt.filter(t => at - t < 86400).length >= cfg.maxPerDay || store.pending.size))
                        blocked = 'inventory-budget-or-pending';
                }
            }
            // 保留有限的待确认发放记录；消失确认由后续快照完成，超时允许重试，不冒充删除成功。
            if (!blocked && space) for (const [hash, pending] of state.pendingSpace) {
                if (at - pending.at >= guard.pendingSeconds) { state.pendingSpace.delete(hash); continue; }
                if (pending.batch !== batch && (hash === torrent.hash || !critical)) {
                    blocked = hash === torrent.hash ? 'target-still-pending' : 'space-refresh-pending';
                    break;
                }
            }
            state.lastReturnGuard = { enabled: true, result: blocked || (degraded ? 'critical-ordinary-eligibility' : 'pass'),
                snapshotAgeSeconds: age, maxSnapshotAgeSeconds: guard.maxSnapshotAgeSeconds };
            if (blocked) {
                state.window.guardBlocks[blocked] = (state.window.guardBlocks[blocked] || 0) + 1;
                if (state.window.guardExamples.length < state.logExampleLimit) state.window.guardExamples.push({
                    time: at, hash: torrent.hash, reason: blocked, snapshotAgeSeconds: age,
                    candidateReason: candidate && candidate.reason, freeGiB: state.latest.freeGiB,
                    groupPlanId: candidate && candidate.groupReclaim ? candidate.groupReclaim.planId : null });
                allowed.delete(torrent.hash);
                return false;
            }
            if (state.guardedDispatch) {
                if (degraded || !candidate.storage.known || typeof candidate.storage.deleteFilesPlanned !== 'boolean') return false;
                maindata.registerDeletePermit({ eventId: [BUILD,maindata.clientId,maindata.ruleId,batch,torrent.hash,eventTime].join(':'),
                    hash:torrent.hash, reason:candidate.reason, sampleTime:state.latest.sampleTime,
                    maxAgeSeconds:guard.maxSnapshotAgeSeconds, deleteFilesPlanned:candidate.storage.deleteFilesPlanned });
            }
            if (!allowed.reported || !allowed.reported.has(torrent.hash)) {
                if (candidate.slowGuard) state.lastSlowAt = at;
                state.window.guardPassedReturns++;
                state.window.guardDegradedCriticalReturns += degraded ? 1 : 0;
                if (space) state.pendingSpace.set(torrent.hash, { at, batch });
                if (groupGuard) {
                    state.activeGroup = groupGuard.plan;
                    state.window.groupPlanReturns++;
                }
                if (tailGuard && !allowed.tailIssued) {
                    allowed.tailIssued = true;
                    state.window.recoveryTailReturns++;
                }
                if (downloadedGuard && !allowed.downloadedIssued) {
                    allowed.downloadedIssued = true;
                    state.window.criticalDownloadedReturns++;
                }
                if (capacityGuard && !allowed.capacityIssued) {
                    allowed.capacityIssued = true;
                    state.window.criticalCapacityReturns++;
                }
                // 库存预算按唯一 true 发放计，不冒充成功；不延长普通空间路径的冷却。
                if (inventory && !inventoryIssued) {
                    if (!allowed.inventoryIssued) allowed.inventoryIssued = new Set();
                    allowed.inventoryIssued.add(torrent.hash);
                    inventory.store.lastIssuedAt = at;
                    inventory.store.issuedAt = inventory.store.issuedAt.filter(t => at - t < 86400);
                    inventory.store.issuedAt.push(at);
                    inventory.store.pending.set(torrent.hash, at);
                    state.window.inventoryReturns++;
                }
                // 仅实际通过复核才消耗冷却；构建候选或拒绝不等于发出删除。
                state.issuedGeneration = state.generation;
                state.lastIssuedAt = at;
            }
        }
        returnedTrue = true;
        recordExecutionReturn(allowed, eventTime);
        return true;
    }

    // CONFIG_START：集中配置。0 是合法的关闭/零阈值，不使用 || 默认值。
    const config = {
        diskType: 'SSD',
        uploadMbps: 1000,
        downloadMbps: 1000,
        maxDelete: 2,
        disk: {
            capacityGiB: null,
            lowGiB: 20,
            criticalGiB: 10,
            recoverGiB: 30,
            lowFraction: 0,
            recoverFraction: 0,
            dynamicReserve: true,
            extraHeadroomSeconds: 10,
            cooldownSeconds: 30
        },
        observation: {
            shortSeconds: 120,
            longSeconds: 1800,
            maxGapSeconds: 900,
            minSamples: 3,
            minObservedSeconds: 60,
            hardDownloadGraceSeconds: 60,
            newDownloadGraceSeconds: 180,
            paidDownloadBudgetGiB: 3,
            minSeedAgeSeconds: 600,
            lowBenefitSeconds: 180,
            forecastSeconds: 1800
        },
        benefit: {
            freeCategoryTokens: ['FREE'],
            paidLossEnabled: true,
            paidUploadDownloadRatio: 0.15,
            lowUploadKiB: 128,
            minDownloadMiB: 1,
            activeUploadMiB: 1,
            activeUploadShare: 0.15,
            activeCapacityFraction: 0.01,
            ioUploadDownloadRatio: 0.10,
            lowDensityKiBPerGiB: 16
        },
        // 仅延长回收排序；离开 critical 后照常执行普通年龄/上传保护，不延长紧急权限。
        emergencyReclaim: { enabled: true, retainUntilRecovered: true },
        criticalLargeReclaim: { enabled: false }, // 仅实时 critical 合并无显著上传的冷/安静完成档。
        // v17 显式开启：实时 critical 中完成/未完成统一比较近期上传档，档内优先已下载直接回收量。
        criticalDownloadedReclaim: { enabled: false },
        // v16 默认关闭；仅实时 critical、已验证净消耗与同档回收不足、接近安全底线时升级已有合格直接目标。
        criticalCapacityReclaim: { enabled: false, minCriticalSeconds: 60, maxTimeToFloorSeconds: 180,
            safetyFloorGiB: 3, lowUploadSeconds: 120, maxRecentUploadKiB: 128,
            maxEvidenceGapSeconds: 60, minReclaimGiB: 1, minImprovementFactor: 2 },
        recoveryLargeReclaim: { enabled: false, minTargetGiB: 4, minPressureSeconds: 120 },
        // v19 默认关闭：持续普通压力的小缺口按有界净消耗/动作底量比较完成直接目标，不改变组启停。
        recoveryTailReclaim: { enabled: false, minUsefulGiB: 1, maxTargetGiB: 4,
            maxOvershootGiB: 2, minImprovementFactor: 2 },
        recoveryGroupFallback: { enabled: false, allowInsufficientDirect: false }, // v14 单独开启：直接回收不足一个删除节奏的净消耗时比较安全冷组。
        // 新鲜区间计数取代低回报判断的 EMA；仅已确认低回报任务改用绝对上传保护，其他路径不变。
        lowReturnEvidence: { enabled: false, maxEvidenceGapSeconds: 60, materialUploadMiB: 8 },
        smallDeficitPlanning: { enabled: false }, // 小缺口仍比较直接回收成本，不开启新组计划。
        stalledCleanup: { enabled: false, minAgeSeconds: 86400, minObservedSeconds: 21600,
            maxEvidenceGapSeconds: 90, maxResumeGapSeconds: 900 },
        guardedDispatch: false, capacityWarning: false,
        slowPartial: { enabled:false, minAgeSeconds:172800, observedSeconds:21600, recentSeconds:900,
            maxGapSeconds:90, downloadKiB:64, uploadKiB:16, maxLeechers:3, intervalSeconds:1800, verifiedFinishGraceSeconds:null,
            strictUploadWindows:false },
        // v15 默认关闭；启用 profile 的两个主要可调项：300颗进入、最低做种15小时。
        inventoryRetirement: { enabled: false, maxCompleted: 300, resumeCompleted: 280,
            minSeedSeconds: 15 * 3600, coldSeconds: 24 * 3600,
            ratioBonusSeconds: 4 * 3600, maxRatioBonusSeconds: 12 * 3600,
            intervalSeconds: 1800, maxPerDay: 24, maxEvidenceGapSeconds: 90, sharedOnly: true,
            oldSeedMode: false, oldSeedSeconds: 48 * 3600,
            lowActivity: { enabled: false, maxUploadMiBPerDay: 10240, maxDownloadMiBPerDay: 160,
                recentSeconds: 3600, maxRecentUploadMiB: 640, maxRecentDownloadMiB: 10,
                maxUploadKiB: 128, maxDownloadKiB: 4 } },
        sharedDataReclaim: { enabled: true }, // 复用 Vertex 同名/大小/路径判定；不删除整组，不查询文件。
        // 新行为默认关闭，BHS 单机部署显式启用；旧 profile 的其他阈值保持不变。
        executionGuard: { enabled: false, maxSnapshotAgeSeconds: 20, criticalMaxSnapshotAgeSeconds: 60, pendingSeconds: 60 },
        precriticalReclaim: { enabled: false, minIntervals: 3, maxEvidenceGapSeconds: 60,
            actionIntervalSeconds: 20, executionDelaySeconds: 10, maxForecastSeconds: 120 },
        // v10 开关独立，默认关闭；不修改 v9 配置值，BHS profile 仅增加以下配置。
        precriticalHold: { enabled: false, maxSeconds: 120, exitHeadroomGiB: 5, exitStableIntervals: 3 },
        reclaimPlanning: { enabled: false, minTargetGiB: 4, actionCostMiB: 32,
            overshootCostMiBPerGiB: 2, minImprovementFraction: 0.20 },
        sharedGroupReclaim: { enabled: false, maxMembers: 3, maxPlanSeconds: 120, safetyHeadroomGiB: 3 },
        groupPhaseGuard: { enabled: false }, // 旧阶段原型保持关闭；不作为v20新组准入的替代开关。
        groupStartAdmission: { enabled: false, minDirectImprovementFactor: 2 }, // v20 阶段+机会成本+有效量的保守新组准入。
        watch: { limitPerState: 3 }, // 下载中/已完成分别保留排名靠后的任务；不是删除指令。
        blackCar: {
            enabled: true,
            minDownloadMiB: 10,
            minCapacityShare: 0.20,
            dominantDownloadMiB: 50,
            minDownloadShare: 0.50,
            baseRatios: [
                { minDownloadMiB: 100, ratio: 0.10 },
                { minDownloadMiB: 50, ratio: 0.12 },
                { minDownloadMiB: 0, ratio: 0.15 }
            ],
            fastDownloadMiB: 50,
            fastMinConnectedSeeders: 4,
            fastMinCapacityShare: 0.50,
            fastMinDownloadShare: 0.50,
            fastSustainedSeconds: 60,
            fastFinishGraceSeconds: 15,
            fastFinishGraceGiB: 1,
            minConnectedSeeders: 2,
            minSwarmSeeders: 3,
            sustainedSeconds: 90,
            allowUnknownCompetition: true,
            unknownMaxRatio: 0.01,
            unknownSustainedSeconds: 180,
            maxEvidenceGapSeconds: 90,
            finishGraceSeconds: 45,
            finishGraceGiB: 4,
            reliefHorizonSeconds: 120
        },
        bandwidthCompetition: {
            enabled: true,
            enterUtilization: 0.75,
            exitUtilization: 0.60,
            pressureSeconds: 60,
            minDownloadMiB: 0.5,
            maxUploadDownloadRatio: 0.15,
            lowReturnSeconds: 180,
            maxEvidenceGapSeconds: 90,
            finishGraceSeconds: 45,
            finishGraceGiB: 4
        },
        // 独立于做种人数/全局压力计时；仅 BHS 显式开启，旧分支阈值不变。
        highLoadLowReturn: { enabled: false, minDownloadMiB: 50, minCapacityShare: 0.50,
            minDownloadShare: 0.50, maxUploadDownloadRatio: 0.03, sustainedSeconds: 120,
            maxEvidenceGapSeconds: 60, finishGraceSeconds: 45, finishGraceGiB: 4 },
        io: {
            // null 使用预设：HDD 队列32/持续90s；SSD 队列128/持续120s。
            queueThreshold: null,
            overloadPercent: 10,
            sustainedSeconds: null,
            hddQueueOnlyEnabled: true,
            hddQueueOnlyThreshold: 128,
            hddQueueOnlySeconds: 180,
            maxEvidenceGapSeconds: 90
        },
        protection: {
            excludeCategories: ['IYUU自动辅种', 'keep', 'up', '保留', '保种'],
            excludeTrackers: ['none.exists'],
            respectCategoryRequirements: true,
            skipCarLimits: [
                { tracker: 'cinematik.net', limit: 0.2 },
                { tracker: 'tracker.torrentleech.org', limit: 0 },
                { tracker: 'tracker.tleechreload.org', limit: 0 },
                { tracker: 'please.passthepopcorn.me', limit: 0.1 },
                { tracker: 'on.springsunday.net', limit: 0 },
                { tracker: 'tracker.open.cd', limit: 0 },
                { tracker: 'tracker.gazellegames.net', limit: 0 },
                { tracker: 'blutopia.cc', limit: 0 },
                { tracker: 'tracker.beyond-hd.me', limit: 0 }
            ]
        },
        maxTrackedTorrents: 20000,
        logging: { enabled: true, intervalSeconds: 60, maxCandidates: 3 }
    };
    // CONFIG_END

    const now = Date.now() / 1000;
    const started = highClock ? Number(highClock()) / 1e6 : perfClock ? perfClock.now() : Date.now();
    const GiB = 1073741824;
    const MiB = 1048576;
    const finite = value => typeof value === 'number' && Number.isFinite(value);
    const nonnegative = value => finite(value) && value >= 0;
    const empty = () => new Set();
    const signature = JSON.stringify(config);
    if (!state || state.build !== BUILD || state.mode !== MODE || state.signature !== signature) {
        state = {
            build: BUILD, mode: MODE, signature, loggingEnabled: config.logging.enabled, stats: new Map(), batches: new Map(),
            snapshot: null, generation: 0, sampleTime: null, lastFreshAt: now,
            categoryFacts: new Map(), trackerFacts: new Map(), storageIdentities: new Map(),
            guardedDispatch: config.guardedDispatch, capacityWarning: config.capacityWarning, lastSlowAt: -Infinity,
            runtimeId: [BUILD, maindata.clientId, maindata.ruleId, now, batch].join(':'),
            guardConfig: { ...config.executionGuard, activeUploadBytes: config.benefit.activeUploadMiB * MiB,
                activeCapacityBytes: config.uploadMbps * 1000000 / 8 * config.benefit.activeCapacityFraction,
                activeUploadShare: config.benefit.activeUploadShare }, pendingSpace: new Map(),
            spaceTrend: null, precriticalHoldState: null, activeGroup: null, criticalCapacitySeconds: 0,
            capacityWasCriticalFresh: false,
            logExampleLimit: config.logging.maxCandidates,
            callTiming: { from: now, clock: highClock ? 'hrtime' : perfClock ? 'performance' : 'date',
                calls: 0, totalMs: 0, maxMs: 0, cacheCalls: 0, evaluationCalls: 0, reusedCalls: 0, rejectedCalls: 0, trueReturns: 0,
                boundsMs: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 50, 100],
                histogram: new Array(15).fill(0) },
            spacePressure: false, spacePressureSeconds: 0, reclaimEpisode: false, ioSeconds: 0, queueOnlySeconds: 0,
            bandwidthEpisode: false, bandwidthSeconds: 0, lastIssuedAt: -Infinity,
            issuedGeneration: -1, lastLogAt: -Infinity, lastErrorAt: -Infinity,
            observedUploaded: 0, observedPaidDownloaded: 0, evaluations: 0,
            decision: [], latest: null
        };
        root.contexts.delete(key);
        root.contexts.set(key, state);
        while (root.contexts.size > 32) root.contexts.delete(root.contexts.keys().next().value);
    }
    const remember = allowed => {
        state.batches.set(batch, allowed);
        while (state.batches.size > 4) state.batches.delete(state.batches.keys().next().value);
        return returnAllowed(allowed);
    };
    // 固定大小的周期统计；只在新快照评估或拒绝评估时更新，不进入逐种快路径。
    const newWindow = () => ({
        from: now, to: now, evaluations: 0, candidateEvaluations: 0, candidateOccurrences: 0,
        candidateReasons: {}, candidateExamples: [],
        emergencyRankingEvaluations: 0, recoveryRankingEvaluations: 0, precriticalRankingEvaluations: 0, emergencyCandidateTiers: {},
        guardBlocks: {}, guardExamples: [], guardPassedReturns: 0, guardDegradedCriticalReturns: 0,
        precriticalHeldEvaluations: 0, precriticalHoldExits: {}, planningChangedEvaluations: 0,
        groupPlanEvaluations: 0, groupPlanReturns: 0, groupPlanCompletions: 0, groupPlanCancellations: {},
        groupCancellationExamples: [], criticalLargeEvaluations: 0, criticalLargeChangedEvaluations: 0,
        ...(config.recoveryTailReclaim && config.recoveryTailReclaim.enabled ?
            { recoveryTailEvaluations: 0, recoveryTailSelections: 0, recoveryTailReturns: 0 } : {}),
        criticalCapacityEvaluations: 0, criticalCapacitySelections: 0, criticalCapacityReturns: 0,
        ...(config.criticalDownloadedReclaim && config.criticalDownloadedReclaim.enabled ?
            { criticalDownloadedEvaluations: 0, criticalDownloadedSelections: 0, criticalDownloadedReturns: 0 } : {}),
        groupPhaseDeferredEvaluations: 0, groupPhaseDeferredGroups: 0,
        ...(config.groupStartAdmission && config.groupStartAdmission.enabled ?
            { groupStartCheckedEvaluations: 0, groupStartDeferredGroups: 0, groupStartChangedEvaluations: 0 } : {}),
        stalledQualifiedOccurrences: 0, stalledEligibleOccurrences: 0, smallDeficitPlanningEvaluations: 0,
        recoveryLargeEvaluations: 0, recoveryLargeChangedEvaluations: 0,
        recoveryGroupFallbackEvaluations: 0, recoveryGroupFallbackSelections: 0,
        recoveryInsufficientDirectEvaluations: 0, recoveryInsufficientDirectSelections: 0,
        lowReturnRecentQualifiedOccurrences: 0, lowReturnLegacyProtectionBypassed: 0, lowReturnMaterialUploadProtected: 0,
        inventoryQualifiedOccurrences: 0, inventoryEligibleOccurrences: 0, inventorySelections: 0, inventoryReturns: 0,
        sharedDataKnownOccurrences: 0, sharedDataTaskOccurrences: 0, torrentOnlyCandidateOccurrences: 0,
        spacePressureEvaluations: 0, ioHighEvaluations: 0, ioPressureEvaluations: 0,
        ioUnknownEvaluations: 0, staleBatches: 0, stateLimitBatches: 0, errorBatches: 0,
        evaluationMsTotal: 0, evaluationMsMax: 0, dataAgeSecondsMax: 0,
        queuedIOMax: null, readOverloadPercentMax: null, writeOverloadPercentMax: null,
        queueOnlyHighEvaluations: 0, queueOnlyPressureEvaluations: 0, jointPressureEvaluations: 0,
        lowValueOccurrences: 0, lowValueBlockers: {}, lowValueExamples: [],
        blackCarSuspectOccurrences: 0, blackCarQualifiedOccurrences: 0,
        blackCarEligibleOccurrences: 0, blackCarExamples: [],
        bandwidthPressureEvaluations: 0, bandwidthLowReturnOccurrences: 0,
        bandwidthQualifiedOccurrences: 0, bandwidthEligibleOccurrences: 0, bandwidthExamples: [],
        uploadedBytes: 0, paidDownloadedBytes: 0
    });
    if (!state.window) state.window = newWindow();
    const recordGroupCancellation = reason => {
        if (!state.activeGroup) return null;
        const planId = state.activeGroup.id;
        state.activeGroup = null;
        state.window.groupPlanCancellations[reason] = (state.window.groupPlanCancellations[reason] || 0) + 1;
        if (state.window.groupCancellationExamples.length < config.logging.maxCandidates)
            state.window.groupCancellationExamples.push({ time: now, planId, reason });
        return planId;
    };
    const emitLog = payload => {
        if (typeof logger === 'undefined') return false;
        const output = typeof logger.info === 'function' ? logger.info : logger.sc;
        if (typeof output !== 'function') return false;
        state.window.to = now;
        output.call(logger, 'BUFFER_POLICY ' + JSON.stringify({ ...payload, telemetryVersion: 10, window: state.window,
            // 只含已完成调用；当前调用（包含本次日志序列化）在 finally 中计入下个窗口。
            functionTiming: { ...state.callTiming, to: now } }));
        state.callTiming = { ...state.callTiming, from: now, calls: 0, totalMs: 0, maxMs: 0,
            cacheCalls: 0, evaluationCalls: 0, reusedCalls: 0, rejectedCalls: 0, trueReturns: 0,
            histogram: new Array(15).fill(0) };
        state.window = newWindow();
        state.lastLogAt = now;
        return true;
    };
    const writeLog = payload => {
        if (!config.logging.enabled || now - state.lastLogAt < config.logging.intervalSeconds) return;
        emitLog(payload);
    };

    // 仅有界低频观测；不进入库存 signature，不改变已有证据/预算兼容性。
    const inventoryDiagnostics = store => store.diagnostics || (store.diagnostics = {
        since: now, globalResetEvents: 0, globalResetReasons: {}, taskQuietResetReasons: {},
        newRecords: 0, lastResetAt: null, lastResetReason: null, lastResetTasks: 0 });
    const recordInventoryReset = (store, reason) => {
        const d = inventoryDiagnostics(store);
        if (store.tasks.size || store.lastEvaluationAt !== null && store.lastEvaluationAt !== undefined) {
            d.globalResetEvents++;
            d.globalResetReasons[reason] = (d.globalResetReasons[reason] ?? 0) + 1;
            d.lastResetAt = now; d.lastResetReason = reason; d.lastResetTasks = store.tasks.size;
        }
        store.lastProgress = null;
    };
    const recordInventoryTaskReset = (store, reason, record) => {
        if (!record || !(record.quietSeconds > 0)) return;
        const d = inventoryDiagnostics(store);
        d.taskQuietResetReasons[reason] = (d.taskQuietResetReasons[reason] ?? 0) + 1;
    };
    // 异常/陈旧批次只重置库存证据，不清空已发放预算；与原资源回收状态分离。
    const invalidateInventory = reason => {
        if (config.slowPartial?.enabled) for (const stats of state.stats.values()) delete stats.slow;
        const store = config.inventoryRetirement && config.inventoryRetirement.enabled && root.inventoryV1 && root.inventoryV1.get(key + ':' + MODE);
        if (store) { recordInventoryReset(store, reason); store.tasks.clear(); store.active = false;
            store.lastEvaluationAt = null; store.lastCounts = null; store.lastStock = null; }
    };
    try {
        const numeric = [
            config.uploadMbps, config.downloadMbps, config.maxDelete, config.disk.lowGiB,
            config.disk.criticalGiB, config.disk.recoverGiB, config.disk.lowFraction,
            config.disk.recoverFraction, config.disk.extraHeadroomSeconds, config.disk.cooldownSeconds,
            ...Object.values(config.observation), config.benefit.paidUploadDownloadRatio,
            config.benefit.lowUploadKiB, config.benefit.minDownloadMiB,
            config.benefit.activeUploadMiB, config.benefit.activeUploadShare,
            config.benefit.activeCapacityFraction, config.benefit.ioUploadDownloadRatio,
            config.benefit.lowDensityKiBPerGiB, config.watch.limitPerState,
            ...Object.entries(config.executionGuard).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.precriticalReclaim).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.precriticalHold).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.reclaimPlanning).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.sharedGroupReclaim).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.stalledCleanup).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.recoveryLargeReclaim).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.recoveryTailReclaim).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.groupStartAdmission).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.criticalCapacityReclaim).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.lowReturnEvidence).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.inventoryRetirement).filter(([k]) => !['enabled', 'sharedOnly', 'oldSeedMode', 'lowActivity'].includes(k)).map(([, v]) => v),
            ...Object.entries(config.inventoryRetirement.lowActivity).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            config.io.hddQueueOnlyThreshold, config.io.hddQueueOnlySeconds, config.io.maxEvidenceGapSeconds,
            config.io.overloadPercent, config.maxTrackedTorrents,
            ...Object.entries(config.blackCar).filter(([k]) => !['enabled', 'allowUnknownCompetition', 'baseRatios'].includes(k)).map(([, v]) => v),
            ...Object.entries(config.bandwidthCompetition).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            ...Object.entries(config.highLoadLowReturn).filter(([k]) => k !== 'enabled').map(([, v]) => v),
            config.logging.intervalSeconds, config.logging.maxCandidates
        ];
        const stringLists = [config.benefit.freeCategoryTokens, config.protection.excludeCategories,
            config.protection.excludeTrackers];
        if (!['observe', 'delete'].includes(MODE) || !['SSD', 'HDD'].includes(config.diskType) ||
            !numeric.every(nonnegative) || config.uploadMbps <= 0 || config.downloadMbps <= 0 ||
            !Number.isInteger(config.maxDelete) || config.maxDelete > 32 ||
            !Number.isInteger(config.maxTrackedTorrents) || config.maxTrackedTorrents < 1 ||
            !Number.isInteger(config.logging.maxCandidates) || config.logging.maxCandidates > 32 ||
            ![config.disk.dynamicReserve, config.benefit.paidLossEnabled,
                config.protection.respectCategoryRequirements, config.logging.enabled,
                config.io.hddQueueOnlyEnabled, config.blackCar.enabled,
                config.blackCar.allowUnknownCompetition, config.bandwidthCompetition.enabled, config.highLoadLowReturn.enabled,
                config.emergencyReclaim.enabled, config.emergencyReclaim.retainUntilRecovered,
                config.sharedDataReclaim.enabled, config.executionGuard.enabled, config.precriticalReclaim.enabled,
                config.precriticalHold.enabled, config.reclaimPlanning.enabled, config.sharedGroupReclaim.enabled,
                config.groupPhaseGuard.enabled, config.groupStartAdmission.enabled,
                config.criticalLargeReclaim.enabled, config.criticalCapacityReclaim.enabled, config.criticalDownloadedReclaim.enabled,
                config.smallDeficitPlanning.enabled, config.stalledCleanup.enabled,
                config.recoveryLargeReclaim.enabled, config.recoveryTailReclaim.enabled, config.recoveryGroupFallback.enabled,
                config.recoveryGroupFallback.allowInsufficientDirect,
                config.lowReturnEvidence.enabled, config.inventoryRetirement.enabled,
                config.inventoryRetirement.sharedOnly, config.inventoryRetirement.oldSeedMode,
                config.inventoryRetirement.lowActivity.enabled].every(x => typeof x === 'boolean') ||
            (config.inventoryRetirement.enabled && config.inventoryRetirement.lowActivity.enabled && !config.inventoryRetirement.oldSeedMode) ||
            Object.keys(config.inventoryRetirement.lowActivity).sort().join(',') !==
                'enabled,maxDownloadKiB,maxDownloadMiBPerDay,maxRecentDownloadMiB,maxRecentUploadMiB,maxUploadKiB,maxUploadMiBPerDay,recentSeconds' ||
            config.inventoryRetirement.lowActivity.maxUploadMiBPerDay > 16384 || config.inventoryRetirement.lowActivity.maxDownloadMiBPerDay > 1024 ||
            config.inventoryRetirement.lowActivity.maxRecentUploadMiB > 1024 || config.inventoryRetirement.lowActivity.maxRecentDownloadMiB > 64 ||
            config.inventoryRetirement.lowActivity.maxUploadKiB > 1024 || config.inventoryRetirement.lowActivity.maxDownloadKiB > 128 ||
            config.inventoryRetirement.lowActivity.recentSeconds < 300 || config.inventoryRetirement.lowActivity.recentSeconds > 3600 ||
            (config.inventoryRetirement.enabled && (!config.executionGuard.enabled || !config.sharedDataReclaim.enabled || config.maxDelete !== 1)) ||
            !Number.isInteger(config.inventoryRetirement.maxCompleted) || config.inventoryRetirement.maxCompleted < 1 ||
            !Number.isInteger(config.inventoryRetirement.resumeCompleted) ||
            config.inventoryRetirement.resumeCompleted >= config.inventoryRetirement.maxCompleted ||
            config.inventoryRetirement.minSeedSeconds <= 0 || config.inventoryRetirement.coldSeconds <= 0 ||
            config.inventoryRetirement.oldSeedSeconds <= 0 || config.inventoryRetirement.oldSeedSeconds > 30 * 86400 ||
            config.inventoryRetirement.coldSeconds + config.inventoryRetirement.maxRatioBonusSeconds > 7 * 86400 ||
            config.inventoryRetirement.intervalSeconds <= 0 || !Number.isInteger(config.inventoryRetirement.maxPerDay) ||
            config.inventoryRetirement.maxPerDay < 1 || config.inventoryRetirement.maxPerDay > 256 ||
            config.inventoryRetirement.maxEvidenceGapSeconds <= 0 || config.inventoryRetirement.maxEvidenceGapSeconds > 300 ||
            (config.recoveryGroupFallback.enabled && (!config.recoveryLargeReclaim.enabled ||
                !config.reclaimPlanning.enabled || !config.sharedGroupReclaim.enabled || !config.executionGuard.enabled)) ||
            (config.recoveryGroupFallback.enabled && config.recoveryGroupFallback.allowInsufficientDirect &&
                !config.precriticalReclaim.enabled) ||
            (config.recoveryLargeReclaim.enabled && (!config.emergencyReclaim.enabled || !config.executionGuard.enabled)) ||
            config.recoveryLargeReclaim.minTargetGiB < 1 || config.recoveryLargeReclaim.minPressureSeconds < 60 ||
            (config.recoveryTailReclaim.enabled && (!config.recoveryLargeReclaim.enabled || !config.precriticalReclaim.enabled ||
                !config.reclaimPlanning.enabled || !config.smallDeficitPlanning.enabled || !config.sharedDataReclaim.enabled ||
                !config.executionGuard.enabled || config.maxDelete !== 1 ||
                config.recoveryTailReclaim.maxTargetGiB > config.recoveryLargeReclaim.minTargetGiB)) ||
            config.recoveryTailReclaim.minUsefulGiB <= 0 ||
            config.recoveryTailReclaim.minUsefulGiB > config.recoveryTailReclaim.maxTargetGiB ||
            config.recoveryTailReclaim.maxTargetGiB > 4 || config.recoveryTailReclaim.maxOvershootGiB > 2 ||
            config.recoveryTailReclaim.minImprovementFactor < 2 || config.recoveryTailReclaim.minImprovementFactor > 16 ||
            (config.lowReturnEvidence.enabled && !config.executionGuard.enabled) ||
            config.lowReturnEvidence.maxEvidenceGapSeconds <= 0 || config.lowReturnEvidence.maxEvidenceGapSeconds > 60 ||
            config.lowReturnEvidence.materialUploadMiB < config.benefit.activeUploadMiB ||
            config.lowReturnEvidence.materialUploadMiB > 100 ||
            (config.criticalDownloadedReclaim.enabled && (!config.emergencyReclaim.enabled ||
                !config.executionGuard.enabled || !config.sharedDataReclaim.enabled || config.maxDelete !== 1)) ||
            (config.criticalCapacityReclaim.enabled && (!config.emergencyReclaim.enabled ||
                !config.criticalLargeReclaim.enabled || !config.precriticalReclaim.enabled ||
                !config.executionGuard.enabled || !config.lowReturnEvidence.enabled ||
                !config.sharedDataReclaim.enabled || config.maxDelete !== 1)) ||
            config.criticalCapacityReclaim.minCriticalSeconds < 40 ||
            config.criticalCapacityReclaim.maxTimeToFloorSeconds < 60 ||
            config.criticalCapacityReclaim.maxTimeToFloorSeconds > 300 ||
            config.criticalCapacityReclaim.safetyFloorGiB <= 0 ||
            (config.criticalCapacityReclaim.enabled && config.criticalCapacityReclaim.safetyFloorGiB >= config.disk.criticalGiB) ||
            config.criticalCapacityReclaim.lowUploadSeconds < 120 ||
            config.criticalCapacityReclaim.maxRecentUploadKiB <= 0 ||
            config.criticalCapacityReclaim.maxRecentUploadKiB > 128 ||
            config.criticalCapacityReclaim.maxEvidenceGapSeconds <= 0 ||
            config.criticalCapacityReclaim.maxEvidenceGapSeconds > 60 ||
            config.criticalCapacityReclaim.minReclaimGiB < 1 ||
            config.criticalCapacityReclaim.minImprovementFactor < 2 ||
            config.criticalCapacityReclaim.minImprovementFactor > 16 ||
            (config.criticalLargeReclaim.enabled && (!config.emergencyReclaim.enabled || !config.executionGuard.enabled)) ||
            (config.smallDeficitPlanning.enabled && !config.reclaimPlanning.enabled) ||
            typeof config.guardedDispatch !== 'boolean' || typeof config.capacityWarning !== 'boolean' || typeof config.slowPartial.enabled !== 'boolean' ||
            (config.guardedDispatch && (!config.executionGuard.enabled || !config.sharedDataReclaim.enabled || config.maxDelete !== 1)) ||
            (config.slowPartial.enabled && (!config.guardedDispatch || !config.protection.respectCategoryRequirements ||
                typeof config.slowPartial.strictUploadWindows !== 'boolean' ||
                !Object.entries(config.slowPartial).every(([k,v]) => k === 'enabled' || k === 'strictUploadWindows' ||
                    (k === 'verifiedFinishGraceSeconds' ? v === null || (Number.isSafeInteger(v) && v >= 60 && v <= 3600) :
                        Number.isSafeInteger(v) && v > 0)) ||
                config.slowPartial.minAgeSeconds < 86400 || config.slowPartial.observedSeconds < 3600 || config.slowPartial.observedSeconds > 86400 ||
                config.slowPartial.recentSeconds < 120 || config.slowPartial.recentSeconds > config.slowPartial.observedSeconds ||
                config.slowPartial.maxGapSeconds > 90 || config.slowPartial.intervalSeconds < 300)) ||
            (config.stalledCleanup.enabled && !config.executionGuard.enabled) ||
            config.stalledCleanup.minAgeSeconds <= 0 || config.stalledCleanup.minObservedSeconds <= 0 ||
            config.stalledCleanup.maxEvidenceGapSeconds <= 0 ||
            config.stalledCleanup.maxResumeGapSeconds < config.stalledCleanup.maxEvidenceGapSeconds ||
            config.precriticalHold.maxSeconds <= 0 || config.precriticalHold.maxSeconds > 300 ||
            config.precriticalHold.exitHeadroomGiB <= 0 ||
            !Number.isInteger(config.precriticalHold.exitStableIntervals) || config.precriticalHold.exitStableIntervals < 2 ||
            config.precriticalHold.exitStableIntervals > 10 ||
            config.reclaimPlanning.minTargetGiB <= 0 || config.reclaimPlanning.actionCostMiB <= 0 ||
            config.reclaimPlanning.minImprovementFraction <= 0 || config.reclaimPlanning.minImprovementFraction >= 1 ||
            !Number.isInteger(config.sharedGroupReclaim.maxMembers) || config.sharedGroupReclaim.maxMembers < 2 ||
            config.sharedGroupReclaim.maxMembers > 4 || config.sharedGroupReclaim.maxPlanSeconds <= 0 ||
            config.sharedGroupReclaim.maxPlanSeconds > 300 || config.sharedGroupReclaim.safetyHeadroomGiB <= 0 ||
            (config.sharedGroupReclaim.enabled && (!config.reclaimPlanning.enabled || !config.executionGuard.enabled ||
                !config.sharedDataReclaim.enabled || config.maxDelete !== 1)) ||
            (config.groupPhaseGuard.enabled && (!config.recoveryLargeReclaim.enabled ||
                !config.sharedGroupReclaim.enabled || !config.executionGuard.enabled)) ||
            (config.groupStartAdmission.enabled && (!config.recoveryLargeReclaim.enabled || !config.precriticalReclaim.enabled ||
                !config.sharedGroupReclaim.enabled || !config.executionGuard.enabled || config.groupPhaseGuard.enabled)) ||
            config.groupStartAdmission.minDirectImprovementFactor < 2 || config.groupStartAdmission.minDirectImprovementFactor > 8 ||
            (config.reclaimPlanning.enabled && config.maxDelete !== 1) ||
            (config.precriticalHold.enabled && !config.precriticalReclaim.enabled) ||
            config.executionGuard.maxSnapshotAgeSeconds <= 0 ||
            config.executionGuard.criticalMaxSnapshotAgeSeconds < config.executionGuard.maxSnapshotAgeSeconds ||
            config.executionGuard.pendingSeconds <= 0 ||
            !Number.isInteger(config.precriticalReclaim.minIntervals) || config.precriticalReclaim.minIntervals < 2 ||
            config.precriticalReclaim.maxEvidenceGapSeconds <= 0 || config.precriticalReclaim.actionIntervalSeconds <= 0 ||
            config.precriticalReclaim.maxForecastSeconds < config.precriticalReclaim.actionIntervalSeconds ||
            (config.highLoadLowReturn.enabled && !config.executionGuard.enabled) ||
            config.highLoadLowReturn.minDownloadMiB <= 0 || config.highLoadLowReturn.sustainedSeconds <= 0 ||
            config.highLoadLowReturn.maxEvidenceGapSeconds <= 0 ||
            config.highLoadLowReturn.maxEvidenceGapSeconds > config.highLoadLowReturn.sustainedSeconds ||
            config.highLoadLowReturn.minCapacityShare <= 0 || config.highLoadLowReturn.minCapacityShare > 1 ||
            config.highLoadLowReturn.minDownloadShare <= 0 || config.highLoadLowReturn.minDownloadShare > 1 ||
            config.highLoadLowReturn.maxUploadDownloadRatio <= 0 || config.highLoadLowReturn.maxUploadDownloadRatio > 1 ||
            config.bandwidthCompetition.enterUtilization <= config.bandwidthCompetition.exitUtilization ||
            config.bandwidthCompetition.enterUtilization > 1 || config.bandwidthCompetition.exitUtilization <= 0 ||
            config.bandwidthCompetition.pressureSeconds <= 0 || config.bandwidthCompetition.lowReturnSeconds <= 0 ||
            config.bandwidthCompetition.minDownloadMiB <= 0 || config.bandwidthCompetition.maxEvidenceGapSeconds <= 0 ||
            config.bandwidthCompetition.maxUploadDownloadRatio <= 0 || config.bandwidthCompetition.maxUploadDownloadRatio > 1 ||
            config.blackCar.minDownloadMiB <= 0 || config.blackCar.sustainedSeconds <= 0 ||
            config.blackCar.unknownSustainedSeconds < config.blackCar.sustainedSeconds ||
            config.blackCar.maxEvidenceGapSeconds <= 0 ||
            config.blackCar.minCapacityShare <= 0 || config.blackCar.minCapacityShare > 1 ||
            config.blackCar.minDownloadShare <= 0 || config.blackCar.minDownloadShare > 1 ||
            !Array.isArray(config.blackCar.baseRatios) || config.blackCar.baseRatios.length < 1 ||
            config.blackCar.baseRatios.length > 16 ||
            config.blackCar.baseRatios.some((tier, i, tiers) => !tier || !nonnegative(tier.minDownloadMiB) ||
                !finite(tier.ratio) || tier.ratio <= 0 || tier.ratio > 1 ||
                tier.ratio < config.blackCar.unknownMaxRatio ||
                (i > 0 && tier.minDownloadMiB >= tiers[i - 1].minDownloadMiB)) ||
            config.blackCar.baseRatios[config.blackCar.baseRatios.length - 1].minDownloadMiB !== 0 ||
            config.blackCar.fastDownloadMiB < config.blackCar.minDownloadMiB ||
            config.blackCar.fastSustainedSeconds <= 0 || config.blackCar.fastSustainedSeconds > config.blackCar.sustainedSeconds ||
            config.blackCar.fastMinCapacityShare <= 0 || config.blackCar.fastMinCapacityShare > 1 ||
            config.blackCar.fastMinDownloadShare <= 0 || config.blackCar.fastMinDownloadShare > 1 ||
            !Number.isInteger(config.blackCar.fastMinConnectedSeeders) ||
            config.blackCar.fastMinConnectedSeeders < config.blackCar.minConnectedSeeders ||
            !Number.isInteger(config.blackCar.minConnectedSeeders) || config.blackCar.minConnectedSeeders < 2 ||
            !Number.isInteger(config.blackCar.minSwarmSeeders) || config.blackCar.minSwarmSeeders < 2 ||
            !Number.isInteger(config.watch.limitPerState) || config.watch.limitPerState > 10 ||
            config.benefit.activeCapacityFraction > 1 || config.benefit.activeCapacityFraction <= 0 ||
            config.benefit.ioUploadDownloadRatio > 1 || config.io.hddQueueOnlyThreshold <= 0 ||
            config.io.hddQueueOnlySeconds <= 0 || config.io.maxEvidenceGapSeconds <= 0 ||
            config.disk.criticalGiB >= config.disk.lowGiB || config.disk.lowGiB >= config.disk.recoverGiB ||
            config.disk.lowFraction > config.disk.recoverFraction || config.disk.recoverFraction >= 1 ||
            (config.disk.capacityGiB !== null && (!finite(config.disk.capacityGiB) || config.disk.capacityGiB <= 0)) ||
            (config.io.queueThreshold !== null && !nonnegative(config.io.queueThreshold)) ||
            (config.io.sustainedSeconds !== null && !nonnegative(config.io.sustainedSeconds)) ||
            config.observation.shortSeconds <= 0 || config.observation.longSeconds < config.observation.shortSeconds ||
            config.observation.maxGapSeconds <= 0 || config.observation.forecastSeconds <= 0 ||
            !Number.isInteger(config.observation.minSamples) || config.observation.minSamples < 2 ||
            config.observation.newDownloadGraceSeconds < config.observation.hardDownloadGraceSeconds ||
            config.benefit.activeUploadShare > 1 || config.benefit.paidUploadDownloadRatio > 1 ||
            !stringLists.every(list => Array.isArray(list) && list.every(s => typeof s === 'string' && s.length > 0)) ||
            !Array.isArray(config.protection.skipCarLimits) ||
            !config.protection.skipCarLimits.every(x => typeof x.tracker === 'string' && x.tracker.length > 0 && nonnegative(x.limit) && x.limit <= 1)) {
            throw new Error('invalid configuration');
        }

        const runtime = global.runningClient && global.runningClient[maindata.clientId];
        const stamp = runtime && runtime.maindata && runtime.maindata.torrents === maindata.torrents &&
            finite(runtime.lastMaindataSuccessTime) && runtime.lastMaindataSuccessTime > 0
            ? runtime.lastMaindataSuccessTime : null;
        const newSnapshot = state.snapshot !== maindata.torrents;
        const stale = stamp !== null ? now - stamp > config.observation.maxGapSeconds
            : !newSnapshot && now - state.lastFreshAt > config.observation.maxGapSeconds;
        if (stale || maindata.torrents.length > config.maxTrackedTorrents) {
            callPath = 'rejected';
            invalidateInventory(stale ? 'stale-snapshot' : 'state-limit');
            state.spaceTrend = null;
            state.precriticalHoldState = null;
            recordGroupCancellation(stale ? 'stale-snapshot' : 'state-limit');
            state.pendingSpace.clear();
            const reason = stale ? 'stale-snapshot' : 'state-limit';
            state.window[stale ? 'staleBatches' : 'stateLimitBatches']++;
            state.window.dataAgeSecondsMax = Math.max(state.window.dataAgeSecondsMax,
                Math.max(0, now - (stamp ?? state.lastFreshAt)));
            state.snapshot = maindata.torrents;
            state.reclaimEpisode = false;
            state.batches.clear();
            state.decision = [];
            state.validUntil = 0;
            state.latest = { build: BUILD, clientId: maindata.clientId, clientAlias: maindata.clientAlias,
                time: now, runtimeId: state.runtimeId, mode: MODE, reason, candidates: [] };
            writeLog(state.latest);
            return remember(empty());
        }

        callPath = newSnapshot ? 'evaluation' : 'reused';
        if (newSnapshot) {
            state.batches.clear();
            const sampleTime = stamp ?? now;
            const elapsed = state.sampleTime === null ? 0 : sampleTime - state.sampleTime;
            const continuous = elapsed > 0 && elapsed <= config.observation.maxGapSeconds;
            const interval = continuous ? elapsed : 0;
            state.snapshot = maindata.torrents;
            state.sampleTime = sampleTime;
            state.lastFreshAt = now;
            state.validUntil = sampleTime + config.observation.maxGapSeconds;
            state.generation++;
            state.evaluations++;

            const free = maindata.freeSpaceOnDisk;
            const validSpace = nonnegative(free);
            const up = nonnegative(maindata.uploadSpeed) ? maindata.uploadSpeed : 0;
            const down = nonnegative(maindata.downloadSpeed) ? maindata.downloadSpeed : 0;
            const bw = config.bandwidthCompetition;
            const downloadUtilization = down / (config.downloadMbps * 1000000 / 8);
            const previousBandwidthEpisode = state.bandwidthEpisode;
            const bandwidthContinuous = continuous && interval <= bw.maxEvidenceGapSeconds;
            if (!bandwidthContinuous) state.bandwidthEpisode = false;
            if (!bw.enabled || !nonnegative(maindata.downloadSpeed) || downloadUtilization <= bw.exitUtilization)
                state.bandwidthEpisode = false;
            else if (downloadUtilization >= bw.enterUtilization) state.bandwidthEpisode = true;
            state.bandwidthSeconds = state.bandwidthEpisode ?
                (bandwidthContinuous && previousBandwidthEpisode ? state.bandwidthSeconds + interval : 0) : 0;
            const bandwidthPressure = state.bandwidthEpisode && state.bandwidthSeconds >= bw.pressureSeconds;
            const capacity = (config.disk.capacityGiB ?? 0) * GiB;
            const baseLow = Math.max(config.disk.lowGiB * GiB, capacity * config.disk.lowFraction);
            const baseRecover = Math.max(config.disk.recoverGiB * GiB, capacity * config.disk.recoverFraction);
            const dynamic = config.disk.dynamicReserve && interval > 0
                ? down * (interval * 2 + config.disk.extraHeadroomSeconds) : 0;
            const low = Math.max(baseLow, dynamic);
            const recover = Math.max(baseRecover, low + baseRecover - baseLow);
            const previousSpacePressure = state.spacePressure;
            if (validSpace) {
                if (free < low) state.spacePressure = true;
                else if (free >= recover) state.spacePressure = false;
            } else state.spacePressure = false;
            const pressureFresh = stamp !== null && now >= sampleTime &&
                now - sampleTime <= config.executionGuard.maxSnapshotAgeSeconds && runtime.status !== false;
            state.spacePressureSeconds = state.spacePressure && pressureFresh && state.pressureWasFresh && continuous && interval <= 60
                ? (previousSpacePressure ? state.spacePressureSeconds + interval : 0) : 0;
            state.pressureWasFresh = pressureFresh;
            const critical = validSpace && free < config.disk.criticalGiB * GiB;
            const criticalDownloadedActive = critical && config.criticalDownloadedReclaim.enabled;
            const cc = config.criticalCapacityReclaim;
            state.criticalCapacitySeconds = cc.enabled && critical && pressureFresh &&
                state.capacityWasCriticalFresh && continuous && interval <= cc.maxEvidenceGapSeconds
                ? state.criticalCapacitySeconds + interval : 0;
            state.capacityWasCriticalFresh = critical && pressureFresh;
            const targetBytes = state.spacePressure ? Math.max(0, recover - free) : 0;
            if (!continuous || !validSpace || !state.spacePressure || !config.emergencyReclaim.enabled)
                state.reclaimEpisode = false;
            if (critical && config.emergencyReclaim.enabled && config.emergencyReclaim.retainUntilRecovered)
                state.reclaimEpisode = true;
            // 仅使用连续、下降/持平的磁盘空闲证据；上涨（可能是回收）、断档和未知均重新预热。
            // 传输下载量不等同实际写盘，不用下载速率单独触发预紧急。
            const pc = config.precriticalReclaim;
            const previousTrend = state.spaceTrend;
            const trendContinuous = validSpace && continuous && interval <= pc.maxEvidenceGapSeconds &&
                previousTrend && previousTrend.free >= free;
            const consumedBps = trendContinuous ? Math.min((previousTrend.free - free) / interval,
                config.downloadMbps * 1000000 / 8) : 0;
            state.spaceTrend = validSpace ? { free, intervals: trendContinuous ? previousTrend.intervals + 1 : 0,
                rate: trendContinuous ? (previousTrend.intervals ? previousTrend.rate * 0.5 + consumedBps * 0.5 : consumedBps) : 0 } : null;
            const cooldownRemaining = Math.max(0, config.disk.cooldownSeconds - (now - state.lastIssuedAt));
            const horizonSeconds = Math.min(pc.maxForecastSeconds, Math.max(0, now - sampleTime) +
                pc.actionIntervalSeconds + cooldownRemaining + pc.executionDelaySeconds);
            const projectedFree = validSpace ? free - (state.spaceTrend ? state.spaceTrend.rate : 0) * horizonSeconds : null;
            const precriticalForecast = config.emergencyReclaim.enabled && pc.enabled && !critical &&
                !state.reclaimEpisode && state.spacePressure && state.spaceTrend &&
                state.spaceTrend.intervals >= pc.minIntervals && now - sampleTime <= pc.maxEvidenceGapSeconds &&
                projectedFree < config.disk.criticalGiB * GiB;
            const hold = config.precriticalHold;
            let holdExitReason = null;
            const holdInvalid = !hold.enabled || !continuous || interval > pc.maxEvidenceGapSeconds ||
                now - sampleTime > pc.maxEvidenceGapSeconds || !validSpace || !state.spacePressure ||
                critical || state.reclaimEpisode;
            if (state.precriticalHoldState) {
                const h = state.precriticalHoldState;
                const safe = validSpace && free >= (config.disk.criticalGiB + hold.exitHeadroomGiB) * GiB &&
                    projectedFree >= (config.disk.criticalGiB + hold.exitHeadroomGiB) * GiB;
                h.safeIntervals = !holdInvalid && safe ? h.safeIntervals + 1 : 0;
                holdExitReason = holdInvalid ? (!validSpace ? 'missing-space' : critical ? 'critical' :
                    !state.spacePressure ? 'recovered' : 'evidence-reset') : now >= h.until ? 'expired' :
                    h.safeIntervals >= hold.exitStableIntervals ? 'stable-headroom' : null;
                if (holdExitReason) {
                    state.precriticalHoldState = null;
                    state.window.precriticalHoldExits[holdExitReason] = (state.window.precriticalHoldExits[holdExitReason] || 0) + 1;
                }
            }
            if (hold.enabled && !holdInvalid && precriticalForecast && !state.precriticalHoldState && !holdExitReason)
                state.precriticalHoldState = { from: now, until: now + hold.maxSeconds, safeIntervals: 0 };
            const precriticalHeld = Boolean(state.precriticalHoldState && !precriticalForecast);
            const precriticalRanking = precriticalForecast || precriticalHeld;
            const recoveryLargeActive = config.recoveryLargeReclaim.enabled && !critical && state.spacePressure && pressureFresh &&
                targetBytes >= config.recoveryLargeReclaim.minTargetGiB * GiB &&
                (state.reclaimEpisode || state.spacePressureSeconds >= config.recoveryLargeReclaim.minPressureSeconds);
            const emergencyRanking = config.emergencyReclaim.enabled &&
                (critical || (state.reclaimEpisode && state.spacePressure) || precriticalRanking || recoveryLargeActive);
            const recoveryRanking = emergencyRanking && !critical && !precriticalRanking;
            // 每个删除名额应尽量覆盖其分担的缺口；超过该目标的体积不再获得额外优先级。
            const emergencyTargetPerSlotBytes = Math.max(1, targetBytes / Math.max(1, config.maxDelete));
            const emergencyEligibleByTier = {};

            const queue = maindata.queuedIO;
            const read = maindata.readCacheOverload;
            const write = maindata.writeCacheOverload;
            const ioKnown = nonnegative(queue) && (nonnegative(read) || nonnegative(write));
            const ioQueueThreshold = config.io.queueThreshold ?? (config.diskType === 'HDD' ? 32 : 128);
            const ioDuration = config.io.sustainedSeconds ?? (config.diskType === 'HDD' ? 90 : 120);
            const ioHigh = ioKnown && queue >= ioQueueThreshold &&
                Math.max(nonnegative(read) ? read : 0, nonnegative(write) ? write : 0) >= config.io.overloadPercent;
            const evidenceContinuous = continuous && interval <= config.io.maxEvidenceGapSeconds;
            state.ioSeconds = ioHigh ? (evidenceContinuous && state.previousIOHigh ? state.ioSeconds + interval : 0) : 0;
            state.previousIOHigh = ioHigh;
            const jointPressure = ioHigh && state.ioSeconds >= ioDuration;
            // HDD 的高队列是独立的持续压力线索，不能用单次峰值触发。
            const queueOnlyHigh = config.diskType === 'HDD' && config.io.hddQueueOnlyEnabled &&
                nonnegative(queue) && queue >= config.io.hddQueueOnlyThreshold;
            state.queueOnlySeconds = queueOnlyHigh ?
                (evidenceContinuous && state.previousQueueOnlyHigh ? state.queueOnlySeconds + interval : 0) : 0;
            state.previousQueueOnlyHigh = queueOnlyHigh;
            const queueOnlyPressure = queueOnlyHigh && state.queueOnlySeconds >= config.io.hddQueueOnlySeconds;
            const ioPressure = jointPressure || queueOnlyPressure;
            const ioPressureSource = jointPressure && queueOnlyPressure ? 'joint-and-sustained-queue' :
                jointPressure ? 'joint' : queueOnlyPressure ? 'sustained-queue' : 'none';

            const freeTokens = new Set(config.benefit.freeCategoryTokens.map(s => s.toUpperCase()));
            const excludes = config.protection.excludeCategories.map(s => s.toLowerCase());
            const excludedTrackers = config.protection.excludeTrackers.map(s => s.toLowerCase());
            const shortAlpha = continuous ? -Math.expm1(-interval / config.observation.shortSeconds) : 0;
            const longAlpha = continuous ? -Math.expm1(-interval / config.observation.longSeconds) : 0;
            const trackerMatches = (host, pattern) => host === pattern || host.endsWith('.' + pattern);
            // 有界纯值缓存：仅类别/Tracker规范化与静态配置匹配，不缓存年龄、上传或动态资格。
            const categoryFact = category => {
                let fact = state.categoryFacts.get(category);
                if (!fact) {
                    fact = { free: category.toUpperCase().split(/[|,;\s]+/).some(token => freeTokens.has(token)),
                        excluded: excludes.some(x => category.toLowerCase().includes(x)),
                        required: category.match(/(?:^|\|)(\d+)\s*H(?:\|R(\d+(?:\.\d+)?))?(?=\||$)/i),
                        stalledRequired: /(?:^|\|)\d+\s*H(?=\||$)/i.test(category) };
                    if (state.categoryFacts.size >= 256) state.categoryFacts.clear();
                    state.categoryFacts.set(category, fact);
                }
                return fact;
            };
            const trackerFact = raw => {
                const key = typeof raw === 'string' ? raw : '';
                let fact = state.trackerFacts.get(key);
                if (!fact) {
                    let host = key.toLowerCase();
                    if (host.includes('://')) { try { host = new URL(host).hostname; } catch (_) { host = ''; } }
                    fact = { host, excluded: excludedTrackers.some(x => trackerMatches(host, x)) };
                    if (state.trackerFacts.size >= 256) state.trackerFacts.clear();
                    state.trackerFacts.set(key, fact);
                }
                return fact;
            };
            // 与 Client.deleteTorrent 的严格 name/size/savePath 比较一致；仅在内存保留路径。
            // 受保护/无效状态的其他任务也会阻止 Vertex 删文件，必须一起参与分组；重复 hash 不增计。
            const storageGroups = new Map();
            const storageKeys = new Map();
            if (config.sharedDataReclaim.enabled) for (const t of maindata.torrents) {
                if (!t || typeof t.hash !== 'string' || !t.hash || typeof t.name !== 'string' ||
                    !finite(t.size) || t.size <= 0 || typeof t.savePath !== 'string' || !t.savePath) continue;
                let identity = state.storageIdentities.get(t.hash);
                if (!identity || identity.name !== t.name || identity.size !== t.size || identity.path !== t.savePath) {
                    identity = { name: t.name, size: t.size, path: t.savePath,
                        key: JSON.stringify([t.name, t.size, t.savePath]) };
                    state.storageIdentities.set(t.hash, identity);
                }
                const groupKey = identity.key;
                if (!storageGroups.has(groupKey)) storageGroups.set(groupKey, new Set());
                storageGroups.get(groupKey).add(t.hash);
                storageKeys.set(t.hash, groupKey);
            }
            for (const hash of state.storageIdentities.keys()) if (!storageKeys.has(hash)) state.storageIdentities.delete(hash);
            const planner = config.reclaimPlanning, groupConfig = config.sharedGroupReclaim;
            const smallPlanning = config.smallDeficitPlanning.enabled && targetBytes > 0 && targetBytes < planner.minTargetGiB * GiB;
            const planningActive = planner.enabled && state.spacePressure && !critical &&
                (targetBytes >= planner.minTargetGiB * GiB || smallPlanning);
            const criticalLargeActive = critical && config.criticalLargeReclaim.enabled;
            const cadence = Math.ceil(config.disk.cooldownSeconds / pc.actionIntervalSeconds) * pc.actionIntervalSeconds;
            const effectiveTrendReady = Boolean(pressureFresh && state.spaceTrend && state.spaceTrend.intervals >= pc.minIntervals &&
                continuous && interval <= pc.maxEvidenceGapSeconds);
            const consumptionPerSlotBytes = effectiveTrendReady ? Math.min(targetBytes,
                state.spaceTrend.rate * Math.max(pc.actionIntervalSeconds, cadence)) : 0;
            const capacityMinimumDirectBytes = Math.min(targetBytes,
                Math.max(cc.minReclaimGiB * GiB, consumptionPerSlotBytes * cc.minImprovementFactor));
            const tail = config.recoveryTailReclaim;
            // spacePressure/其持续时间本身有恢复滞回；不修改原4GiB恢复/组阶段开关，不制造新权限。
            const tailActive = tail.enabled && pressureFresh && continuous && interval <= Math.min(60, pc.maxEvidenceGapSeconds) &&
                validSpace && !critical && !precriticalRanking &&
                state.spacePressure && targetBytes > 0 && targetBytes < config.recoveryLargeReclaim.minTargetGiB * GiB &&
                (state.reclaimEpisode || state.spacePressureSeconds >= config.recoveryLargeReclaim.minPressureSeconds);
            const tailHorizon = Math.min(pc.maxForecastSeconds, Math.max(0, now - sampleTime) +
                Math.max(pc.actionIntervalSeconds, cadence) + pc.executionDelaySeconds);
            const tailTrendUsed = tailActive && effectiveTrendReady && state.spaceTrend.rate > 0;
            const tailTargetBytes = tailActive ? Math.min(tail.maxTargetGiB * GiB,
                Math.max(tail.minUsefulGiB * GiB, targetBytes + (tailTrendUsed ? state.spaceTrend.rate * tailHorizon : 0))) : 0;
            const tailMaxDirectBytes = tailTargetBytes + tail.maxOvershootGiB * GiB;
            const tailCost = candidate => (Math.max(0, candidate.futureBenefitBytes) + planner.actionCostMiB * MiB +
                Math.max(0, candidate.storage.directReclaimBytes - tailTargetBytes) / GiB * planner.overshootCostMiBPerGiB * MiB) /
                Math.max(1, Math.min(candidate.storage.directReclaimBytes, tailTargetBytes));
            const startAdmission = config.groupStartAdmission;
            const startPhaseDue = config.recoveryLargeReclaim.minPressureSeconds - state.spacePressureSeconds;
            const startNextSlot = Math.max(0, now - sampleTime) + cooldownRemaining + Math.max(pc.actionIntervalSeconds, cadence);
            const startWindow = startAdmission.enabled && !state.activeGroup && !recoveryLargeActive && !critical &&
                !state.reclaimEpisode && !precriticalRanking && pressureFresh && effectiveTrendReady &&
                interval <= Math.min(60, pc.maxEvidenceGapSeconds) && consumptionPerSlotBytes > 0 &&
                targetBytes >= config.recoveryLargeReclaim.minTargetGiB * GiB && startPhaseDue > 0 && startPhaseDue <= startNextSlot;
            const tailDirectOptions = [];
            let bestTailDirect = null;
            let legacyEmergencyBest = null;
            const stallConfig = config.stalledCleanup;
            // 小型独立证据仓库跨规则 build 重建保留；不读外部数据库，不把停机时间当有效观察。
            // 进程重启后安全预热。只保留零字节任务，空间/带宽等无关参数变更不重置六小时证据。
            let stallStore = null;
            if (stallConfig.enabled) {
                if (!root.stalledV1) root.stalledV1 = new Map();
                const stallSignature = JSON.stringify([stallConfig, config.protection]);
                stallStore = root.stalledV1.get(key);
                if (!stallStore || stallStore.signature !== stallSignature) {
                    stallStore = { signature: stallSignature, tasks: new Map() };
                    root.stalledV1.set(key, stallStore);
                }
                while (root.stalledV1.size > 32) root.stalledV1.delete(root.stalledV1.keys().next().value);
            }
            const inv = config.inventoryRetirement;
            const inventoryMinSeedSeconds = inv.oldSeedMode ? Math.max(inv.minSeedSeconds, inv.oldSeedSeconds) : inv.minSeedSeconds;
            // 调度目标不是资格/断档阈值；放在库存 signature 外，兼容热更新不清空已有证据/预算。
            const inventoryEvidenceInterval = Math.min(40, inv.maxEvidenceGapSeconds / 3);
            const inventoryExcluded = (category, host) => categoryFact(category).excluded ||
                excludedTrackers.some(x => trackerMatches(host, x));
            let inventoryStore = null, inventoryEvaluate = false, managedCompleted = 0, completedCount = 0;
            const inventoryOptions = [], inventorySeen = new Set(), inventoryCounted = new Set();
            if (inv.enabled) {
                if (!root.inventoryV1) root.inventoryV1 = new Map();
                const storeKey = key + ':' + MODE;
                const inventorySignature = JSON.stringify(['strict-cold-v2', inv, config.protection,
                    config.executionGuard.maxSnapshotAgeSeconds]);
                inventoryStore = root.inventoryV1.get(storeKey);
                if (!inventoryStore) inventoryStore = { tasks: new Map(), active: false,
                    issuedAt: [], lastIssuedAt: -Infinity, pending: new Map() };
                inventoryDiagnostics(inventoryStore);
                // v21：动作策略可迁移，观察口径必须逐字段一致；不把旧15h封顶种龄补成48h。
                // 只在进入/退出老种模式时兼容白名单；旧模式间仍只兼容原预算变更。
                if (inventorySignature !== inventoryStore.signature) {
                    try {
                        const previous = JSON.parse(inventoryStore.signature);
                        const actionKeys = ['oldSeedMode', 'oldSeedSeconds', 'sharedOnly', 'intervalSeconds',
                            'maxPerDay', 'maxCompleted', 'resumeCompleted'];
                        const evidence = value => Object.fromEntries(Object.entries(value).filter(([k]) => !actionKeys.includes(k) && k !== 'lowActivity'));
                        const previousLow = previous && previous[1] && previous[1].lowActivity;
                        const knownLow = previousLow === undefined || (previousLow && typeof previousLow === 'object' &&
                            !Array.isArray(previousLow) && typeof previousLow.enabled === 'boolean' &&
                            Object.keys(previousLow).sort().join(',') === Object.keys(inv.lowActivity).sort().join(',') &&
                            Object.entries(previousLow).every(([k, v]) => k === 'enabled' || nonnegative(v)) &&
                            (!previousLow.enabled || inventoryStore.activitySchema === 'bounded-transfer-v1'));
                        if (Array.isArray(previous) && previous.length === 4 && previous[0] === 'strict-cold-v2' &&
                            previous[1] && typeof previous[1] === 'object' && !Array.isArray(previous[1]) &&
                            knownLow && (inv.oldSeedMode || previous[1].oldSeedMode === true) &&
                            JSON.stringify([previous[0], evidence(previous[1]), previous[2], previous[3]]) ===
                                JSON.stringify(['strict-cold-v2', evidence(inv), config.protection, config.executionGuard.maxSnapshotAgeSeconds])) {
                            if (previous[1].maxCompleted !== inv.maxCompleted || previous[1].resumeCompleted !== inv.resumeCompleted)
                                inventoryStore.active = false;
                            inventoryStore.signature = inventorySignature;
                            // 强制按当前门槛重算候选；保留任务记录、诊断、pending 与已发放预算。
                            inventoryStore.lastEvaluationAt = null; inventoryStore.lastCounts = null; inventoryStore.lastStock = null;
                        }
                    } catch (_) { /* Unknown evidence signatures still reset below. */ }
                }
                // Budget-only reloads preserve evidence and the existing attempt ledger.
                // Every eligibility/protection field still participates in the exact strict-cold-v2 signature.
                if (inventoryStore.signature !== inventorySignature) {
                    try {
                        const previous = JSON.parse(inventoryStore.signature);
                        if (Array.isArray(previous) && previous.length === 4 && previous[0] === 'strict-cold-v2' &&
                            previous[1] && typeof previous[1] === 'object' && !Array.isArray(previous[1]) &&
                            Number.isInteger(previous[1].maxPerDay) && previous[1].maxPerDay >= 1 && previous[1].maxPerDay <= 256 &&
                            JSON.stringify([previous[0], { ...previous[1], maxPerDay: inv.maxPerDay }, previous[2], previous[3]]) === inventorySignature)
                            inventoryStore.signature = inventorySignature;
                    } catch (_) { /* Unknown signatures keep the original fail-closed evidence reset. */ }
                }
                if (inventoryStore.signature !== inventorySignature) {
                    if (inventoryStore.signature !== undefined) recordInventoryReset(inventoryStore, 'configuration-changed');
                    inventoryStore.tasks.clear(); inventoryStore.active = false;
                    inventoryStore.lastEvaluationAt = null; inventoryStore.lastCounts = null; inventoryStore.lastStock = null;
                    inventoryStore.signature = inventorySignature;
                }
                if (inv.lowActivity.enabled) inventoryStore.activitySchema = 'bounded-transfer-v1';
                root.inventoryV1.delete(storeKey); root.inventoryV1.set(storeKey, inventoryStore);
                while (root.inventoryV1.size > 32) root.inventoryV1.delete(root.inventoryV1.keys().next().value);
                inventoryStore.issuedAt = inventoryStore.issuedAt.filter(t => now - t < 86400);
                // 90秒硬上限时提前至30秒调度目标（原20秒资源轮次通常每40秒实际采样）。
                // 上一轮未到目标只会差<30秒；下一有效资源间隔<=60秒时不会自行拖过90秒。
                // 真正>90秒断档仍由逐任务 connected 检查重置，绝不补时间或放宽资格。
                inventoryEvaluate = !finite(inventoryStore.lastEvaluationAt) || sampleTime < inventoryStore.lastEvaluationAt ||
                    sampleTime - inventoryStore.lastEvaluationAt >= inventoryEvidenceInterval;
                if (!pressureFresh) {
                    recordInventoryReset(inventoryStore, runtime && runtime.status === false ? 'runtime-unhealthy' : 'snapshot-age-or-clock');
                    inventoryStore.tasks.clear(); inventoryStore.lastCounts = null; inventoryStore.lastStock = null;
                    inventoryStore.lastEvaluationAt = null; inventoryEvaluate = false;
                } else if (inventoryEvaluate) inventoryStore.lastEvaluationAt = sampleTime;
                if (!inventoryEvaluate && inventoryStore.lastStock) {
                    completedCount = inventoryStore.lastStock.completedCount;
                    managedCompleted = inventoryStore.lastStock.managedCompleted;
                }
            }
            const planGroups = new Map();
            let bestPlannedDirect = null, maxSafeCompletedDirectBytes = 0;
            let capacityBest = null, capacitySafeDirectBytes = 0, capacityQualified = 0, phaseDirectBest = null;
            let storageKnown = 0;
            let sharedDataTasks = 0;
            const shortlist = [];
            const watchDownloading = [];
            const watchCompleted = [];
            const blackCarWatch = [];
            const bandwidthWatch = [];
            const stalledWatch = [];
            const slowCounts = {}; let slowLongest = 0;
            let stalledQualifiedCount = 0, stalledEligibleCount = 0;
            let bandwidthLowReturnCount = 0;
            let bandwidthQualifiedCount = 0;
            let bandwidthEligibleCount = 0;
            let blackCarSuspects = 0;
            let blackCarQualifiedCount = 0;
            let blackCarEligibleCount = 0;
            const lowValueBlockers = {};
            let lowValueCount = 0;
            let sampleUpload = 0;
            let samplePaidDownload = 0;
            let validCount = 0;
            let matureCount = 0;
            let protectedCount = 0;
            let eligibleCount = 0, dispatchHeldCount = 0;
            const compare = (a, b) => (a.priority ?? 1) - (b.priority ?? 1) || a.value - b.value ||
                (b.bandwidthReliefBps ?? 0) - (a.bandwidthReliefBps ?? 0) || b.reclaimBytes - a.reclaimBytes ||
                (a.hash < b.hash ? -1 : a.hash > b.hash ? 1 : 0);
            // 普通价值/黑车/观察名单的排序完全保留；紧急删除名单单独使用风险与回收目标。
            const torrentOnlyOrder = (a, b) => Number(a.storage.deleteFilesPlanned === false) -
                Number(b.storage.deleteFilesPlanned === false);
            const compareSpace = (a, b) => a.priority - b.priority || torrentOnlyOrder(a, b) || compare(a, b);
            // 非 critical 恢复阶段保留黑车/带宽优先级；只有实时 critical 才沿用应急抢占。
            // 确定只删任务的候选不能靠逻辑体积抢占可直接回收目标；仍作为受保护约束下的最后手段。
            const compareEmergencyLegacy = (a, b) => (!critical ? a.priority - b.priority : 0) ||
                torrentOnlyOrder(a, b) || a.emergency.rank - b.emergency.rank ||
                b.emergency.usefulReclaimBytes - a.emergency.usefulReclaimBytes ||
                a.futureBenefitBytes - b.futureBenefitBytes || compare(a, b);
            // 不再将完成/年轻/历史 EMA 档放在体积前；大逻辑共享体积仍不能压过真实直接回收。
            const compareCriticalDownloaded = (a, b) => torrentOnlyOrder(a, b) ||
                a.criticalDownloadedReclaim.uploadRank - b.criticalDownloadedReclaim.uploadRank ||
                b.storage.directReclaimBytes - a.storage.directReclaimBytes ||
                a.criticalDownloadedReclaim.recentUploadBps - b.criticalDownloadedReclaim.recentUploadBps ||
                a.emergency.rank - b.emergency.rank || (a.hash < b.hash ? -1 : a.hash > b.hash ? 1 : 0);
            const compareEmergency = (a, b) => criticalDownloadedActive ? compareCriticalDownloaded(a, b) :
                !criticalLargeActive && !recoveryLargeActive ? compareEmergencyLegacy(a, b) :
                (!critical ? a.priority - b.priority : 0) || torrentOnlyOrder(a, b) || a.emergency.reclaimRank - b.emergency.reclaimRank ||
                b.emergency.usefulReclaimBytes - a.emergency.usefulReclaimBytes ||
                a.futureBenefitBytes - b.futureBenefitBytes || a.storage.directReclaimBytes - b.storage.directReclaimBytes || compare(a, b);
            const insert = (list, item, limit, order = compare) => {
                if (limit === 0 || (list.length === limit && order(item, list[list.length - 1]) >= 0)) return;
                let index = list.length;
                while (index > 0 && order(item, list[index - 1]) < 0) index--;
                list.splice(index, 0, item);
                if (list.length > limit) list.pop();
            };

            for (const t of maindata.torrents) {
                if (!t || typeof t.hash !== 'string' || !t.hash || !finite(t.size) || t.size <= 0 ||
                    !nonnegative(t.progress) || t.progress > 1 || !nonnegative(t.uploaded) ||
                    !nonnegative(t.downloaded) || !finite(t.addedTime) || t.addedTime <= 0 ||
                    t.addedTime > sampleTime || typeof t.state !== 'string') continue;
                // 同一快照重复 hash 只处理一次。
                let s = state.stats.get(t.hash);
                if (s && s.seen === state.generation) continue;
                validCount++;
                const category = typeof t.category === 'string' ? t.category : '';
                const categoryInfo = categoryFact(category);
                const isFree = categoryInfo.free;
                const complete = t.progress >= 1;
                const paid = !isFree && !complete;
                const uploadSpeed = nonnegative(t.uploadSpeed) ? t.uploadSpeed : 0;
                const downloadSpeed = nonnegative(t.downloadSpeed) ? t.downloadSpeed : 0;
                const reset = !s || !continuous || s.added !== t.addedTime ||
                    t.uploaded < s.uploaded || t.downloaded < s.downloaded || s.free !== isFree;
                let intervalUp = null, intervalDown = null;
                if (reset) {
                    s = {
                        uploaded: t.uploaded, downloaded: t.downloaded, added: t.addedTime,
                        free: isFree, shortUp: uploadSpeed, longUp: uploadSpeed, down: downloadSpeed,
                        samples: 1, observedSeconds: 0, paidBytes: 0,
                        lowSeconds: 0, previousLow: false, blackSeconds: 0, blackRoute: null, fastBlackSeconds: 0, previousFastBlack: false,
                        bandwidthLowSeconds: 0, previousBandwidthLow: false,
                        highLoadSeconds: 0, highLoadFresh: false, returnFresh: false, seen: state.generation
                    };
                    state.stats.set(t.hash, s);
                } else {
                    const du = t.uploaded - s.uploaded;
                    const dd = t.downloaded - s.downloaded;
                    intervalUp = du / interval;
                    intervalDown = dd / interval;
                    s.shortUp += shortAlpha * (du / interval - s.shortUp);
                    s.longUp += longAlpha * (du / interval - s.longUp);
                    s.down += shortAlpha * (dd / interval - s.down);
                    s.uploaded = t.uploaded;
                    s.downloaded = t.downloaded;
                    s.samples++;
                    s.observedSeconds += interval;
                    s.seen = state.generation;
                    sampleUpload += du;
                    if (!isFree) { samplePaidDownload += dd; s.paidBytes += dd; }
                }
                const mature = s.samples >= config.observation.minSamples &&
                    s.observedSeconds >= config.observation.minObservedSeconds;
                if (mature) matureCount++;
                const conservativeUp = Math.max(s.shortUp, s.longUp * 0.5);
                const remaining = complete ? 0 : Math.max(0, t.size - (nonnegative(t.completed) ? t.completed : t.size * t.progress));
                const futureBenefit = conservativeUp * config.observation.forecastSeconds - (paid ? remaining : 0);
                const weakUpload = s.shortUp < config.benefit.lowUploadKiB * 1024;
                const busyDownload = s.down >= config.benefit.minDownloadMiB * MiB;
                const paidLoss = paid && config.benefit.paidLossEnabled && busyDownload &&
                    s.shortUp < s.down * config.benefit.paidUploadDownloadRatio && futureBenefit < 0;
                const poorIOReturn = !complete && busyDownload &&
                    conservativeUp < s.down * config.benefit.ioUploadDownloadRatio;
                const lowBenefit = !complete && busyDownload && (paidLoss || weakUpload || poorIOReturn);
                s.lowSeconds = lowBenefit ? (!reset && s.previousLow ? s.lowSeconds + interval : 0) : 0;
                s.previousLow = lowBenefit;

                // 竞争证据仅为线索；必须同时出现持续高下载占用和低上传回报。
                const downloading = ['downloading', 'forcedDL', 'stalledDL'].includes(t.state) && !complete;
                const bc = config.blackCar;
                const connectedSeeders = nonnegative(t.seeder) ? t.seeder :
                    nonnegative(t.originProp?.num_seeds) ? t.originProp.num_seeds : null;
                const swarmSeeders = nonnegative(t.totalSeeder) ? t.totalSeeder :
                    nonnegative(t.originProp?.num_complete) ? t.originProp.num_complete : null;
                const competition = connectedSeeders !== null && connectedSeeders >= bc.minConnectedSeeders ? 'connected-seeders' :
                    swarmSeeders !== null && swarmSeeders >= bc.minSwarmSeeders ? 'swarm-seeders' : null;
                const competitionUnknown = connectedSeeders === null && swarmSeeders === null;
                const lr = config.lowReturnEvidence;
                const returnFresh = lr.enabled && stamp !== null && now >= sampleTime &&
                    now - sampleTime <= config.executionGuard.maxSnapshotAgeSeconds && runtime.status !== false &&
                    nonnegative(t.uploadSpeed) && nonnegative(t.downloadSpeed) &&
                    nonnegative(maindata.uploadSpeed) && nonnegative(maindata.downloadSpeed);
                const returnInterval = returnFresh && s.returnFresh && !reset && continuous && interval <= lr.maxEvidenceGapSeconds;
                const returnDown = returnInterval ? Math.min(intervalDown, downloadSpeed) : 0;
                const returnUp = returnInterval ? Math.max(intervalUp, uploadSpeed) : 0;
                s.returnFresh = returnFresh;
                let downloadedRecentUp = 0, downloadedUploadRank = 0, downloadedUploadInterval = false;
                if (config.criticalDownloadedReclaim.enabled) {
                    const fresh = pressureFresh && nonnegative(t.uploadSpeed) && nonnegative(t.downloadSpeed) &&
                        nonnegative(maindata.uploadSpeed) && nonnegative(maindata.downloadSpeed);
                    downloadedUploadInterval = fresh && s.downloadedWasFresh && !reset && continuous &&
                        interval <= config.lowReturnEvidence.maxEvidenceGapSeconds && nonnegative(intervalUp);
                    downloadedRecentUp = downloadedUploadInterval ? Math.max(uploadSpeed, intervalUp) : Math.max(uploadSpeed, conservativeUp);
                    downloadedUploadRank = downloadedRecentUp < config.benefit.activeUploadMiB * MiB ? 0 :
                        downloadedRecentUp >= config.uploadMbps * 1000000 / 8 * config.benefit.activeCapacityFraction ||
                        (up > 0 && downloadedRecentUp / up >= config.benefit.activeUploadShare) ? 2 : 1;
                    s.downloadedWasFresh = fresh;
                }
                if (cc.enabled) {
                    const id = s.capacityIdentity;
                    const identityMatches = id && id.name === t.name && id.size === t.size && id.category === category &&
                        id.tracker === t.tracker && id.path === t.savePath && id.complete === complete &&
                        id.completedTime === t.completedTime;
                    const low = returnInterval && interval <= cc.maxEvidenceGapSeconds &&
                        Math.max(intervalUp, uploadSpeed) <= cc.maxRecentUploadKiB * 1024 &&
                        (complete ? ['uploading', 'stalledUP', 'forcedUP'].includes(t.state) : downloading);
                    s.capacityLowSeconds = low && identityMatches && s.capacityWasLow
                        ? Math.min(cc.lowUploadSeconds, (s.capacityLowSeconds ?? 0) + interval) : 0;
                    s.capacityWasLow = Boolean(low);
                    if (!identityMatches) s.capacityIdentity = { name: t.name, size: t.size, category,
                        tracker: t.tracker, path: t.savePath, complete, completedTime: t.completedTime };
                }
                const effectiveDown = lr.enabled ? returnDown : Math.min(s.down, downloadSpeed);
                const effectiveUp = lr.enabled ? returnUp : Math.max(s.shortUp, uploadSpeed);
                const downloadShare = down > 0 ? Math.min(1, effectiveDown / down) : 0;
                const capacityShare = effectiveDown / (config.downloadMbps * 1000000 / 8);
                const bandwidthHeavy = effectiveDown >= bc.minDownloadMiB * MiB &&
                    (capacityShare >= bc.minCapacityShare ||
                        (effectiveDown >= bc.dominantDownloadMiB * MiB && downloadShare >= bc.minDownloadShare));
                const transferRatio = effectiveDown > 0 ? effectiveUp / effectiveDown : null;
                const blackRoute = competition || (competitionUnknown && bc.allowUnknownCompetition ? 'unknown-competition' : null);
                const ratioTier = bc.baseRatios.find(tier => effectiveDown >= tier.minDownloadMiB * MiB);
                const blackRatioLimit = competition ? ratioTier.ratio : bc.unknownMaxRatio;
                const fastEvidence = connectedSeeders !== null && connectedSeeders >= bc.fastMinConnectedSeeders &&
                    effectiveDown >= bc.fastDownloadMiB * MiB &&
                    (capacityShare >= bc.fastMinCapacityShare || downloadShare >= bc.fastMinDownloadShare);
                const normalRequiredSeconds = competition ? bc.sustainedSeconds : bc.unknownSustainedSeconds;
                const blackRequiredSeconds = fastEvidence ? bc.fastSustainedSeconds : normalRequiredSeconds;
                const blackSuspect = bc.enabled && downloading && bandwidthHeavy && blackRoute !== null &&
                    transferRatio !== null && transferRatio < blackRatioLimit;
                const blackContinuous = !reset && continuous && interval <= bc.maxEvidenceGapSeconds &&
                    s.blackRoute === blackRoute && (!lr.enabled || returnInterval);
                s.blackSeconds = blackSuspect ? (blackContinuous ? s.blackSeconds + interval : 0) : 0;
                const fastSuspect = blackSuspect && fastEvidence;
                s.fastBlackSeconds = fastSuspect ?
                    (blackContinuous && s.previousFastBlack ? s.fastBlackSeconds + interval : 0) : 0;
                s.previousFastBlack = fastSuspect;
                s.blackRoute = blackSuspect ? blackRoute : null;
                const blackQualified = blackSuspect && mature &&
                    sampleTime - t.addedTime >= config.observation.hardDownloadGraceSeconds &&
                    (s.blackSeconds >= normalRequiredSeconds || (fastSuspect && s.fastBlackSeconds >= bc.fastSustainedSeconds));
                const finishGraceGiB = fastEvidence ? bc.fastFinishGraceGiB : bc.finishGraceGiB;
                const finishGraceSeconds = fastEvidence ? bc.fastFinishGraceSeconds : bc.finishGraceSeconds;
                const finishSoon = effectiveDown > 0 && remaining > 0 &&
                    remaining <= finishGraceGiB * GiB && remaining / effectiveDown <= finishGraceSeconds;
                const blackReady = blackQualified && !finishSoon;
                // 全局带宽竞争路径：单种不必高速，也不要求多个做种者；免费仍有机会成本。
                const globalBandwidthLowReturn = bw.enabled && downloading && effectiveDown >= bw.minDownloadMiB * MiB &&
                    transferRatio !== null && transferRatio < bw.maxUploadDownloadRatio;
                s.bandwidthLowSeconds = globalBandwidthLowReturn ?
                    (!reset && bandwidthContinuous && s.previousBandwidthLow ? s.bandwidthLowSeconds + interval : 0) : 0;
                s.previousBandwidthLow = globalBandwidthLowReturn;
                const globalBandwidthQualified = globalBandwidthLowReturn && mature && bandwidthPressure &&
                    s.bandwidthLowSeconds >= bw.lowReturnSeconds;
                const globalBandwidthFinishSoon = effectiveDown > 0 && remaining > 0 &&
                    remaining <= bw.finishGraceGiB * GiB && remaining / effectiveDown <= bw.finishGraceSeconds;

                // 仅累计相邻新鲜快照间真实计数差支持的低回报区间，不再串联旧 EMA + 120 秒等待。
                // 首次/重加/回退/过期/断档不能填补证据；当前上传恢复或下载负荷下降立即清零。
                const hl = config.highLoadLowReturn;
                const highLoadFresh = hl.enabled && stamp !== null && now >= sampleTime &&
                    now - sampleTime <= config.executionGuard.maxSnapshotAgeSeconds && runtime.status !== false &&
                    nonnegative(t.uploadSpeed) && nonnegative(t.downloadSpeed) &&
                    nonnegative(maindata.uploadSpeed) && nonnegative(maindata.downloadSpeed);
                const highLoadInterval = highLoadFresh && s.highLoadFresh && !reset &&
                    continuous && interval <= hl.maxEvidenceGapSeconds;
                const recentDown = highLoadInterval ? Math.min(intervalDown, downloadSpeed) : 0;
                const recentUp = highLoadInterval ? Math.max(intervalUp, uploadSpeed) : 0;
                const recentRatio = recentDown > 0 ? recentUp / recentDown : null;
                const recentDownloadShare = down > 0 ? Math.min(1, recentDown / down) : 0;
                const recentCapacityShare = recentDown / (config.downloadMbps * 1000000 / 8);
                const highLoadSuspect = highLoadInterval && downloading && recentDown >= hl.minDownloadMiB * MiB &&
                    (recentCapacityShare >= hl.minCapacityShare || recentDownloadShare >= hl.minDownloadShare) &&
                    recentRatio !== null && recentRatio < hl.maxUploadDownloadRatio;
                s.highLoadSeconds = highLoadSuspect ? Math.min(hl.sustainedSeconds, s.highLoadSeconds + interval) : 0;
                s.highLoadFresh = highLoadFresh;
                const highLoadQualified = highLoadSuspect && mature &&
                    sampleTime - t.addedTime >= config.observation.hardDownloadGraceSeconds &&
                    s.highLoadSeconds >= hl.sustainedSeconds;
                const highLoadFinishSoon = recentDown > 0 && remaining > 0 &&
                    remaining <= hl.finishGraceGiB * GiB && remaining / recentDown <= hl.finishGraceSeconds;
                const highLoadReady = highLoadQualified && !highLoadFinishSoon;
                const useHighLoad = highLoadReady || (!globalBandwidthQualified && highLoadSuspect);
                const bandwidthLowReturn = globalBandwidthLowReturn || highLoadSuspect;
                const bandwidthQualified = globalBandwidthQualified || highLoadQualified;
                const bandwidthFinishSoon = useHighLoad ? highLoadFinishSoon : globalBandwidthFinishSoon;
                const bandwidthReady = highLoadReady || (globalBandwidthQualified && !globalBandwidthFinishSoon);
                const bandwidthRatio = useHighLoad ? recentRatio : transferRatio;
                const bandwidthDown = useHighLoad ? recentDown : effectiveDown;

                const trackerInfo = trackerFact(t.tracker), host = trackerInfo.host;
                const unsafeState = /checking|allocating|metaDL|error|missingFiles/i.test(t.state);
                const blockers = [];
                const held = dispatchHeld(runtime, t.hash);
                if (held) { blockers.push('dispatch-pending'); dispatchHeldCount++; }
                if (unsafeState) blockers.push('unsafe-state');
                if (!host) blockers.push('missing-tracker');
                if (categoryInfo.excluded) blockers.push('excluded-category');
                if (trackerInfo.excluded) blockers.push('excluded-tracker');
                if (!complete && config.protection.skipCarLimits.some(x =>
                    trackerMatches(host, x.tracker.toLowerCase()) && t.progress >= x.limit)) blockers.push('skip-car-protection');
                if (complete && config.protection.respectCategoryRequirements) {
                    const required = categoryInfo.required;
                    if (required) {
                        const timeMet = finite(t.completedTime) && t.completedTime > 0 &&
                            sampleTime - t.completedTime >= Number(required[1]) * 3600;
                        const ratioMet = required[2] !== undefined && t.uploaded / t.size >= Number(required[2]);
                        if (!timeMet && !ratioMet) blockers.push('category-requirement');
                    }
                }
                // 正在下载的 HR 不能凭添加时间冒充已履行做种要求；显式 HR 标签同样保留。
                if (criticalDownloadedActive && config.protection.respectCategoryRequirements &&
                    ((!complete && categoryInfo.required) || /(?:^|[|,;\s])HR(?=$|[|,;\s])/i.test(category)) &&
                    !blockers.includes('category-requirement')) blockers.push('category-requirement');
                const hardProtected = blockers.length > 0;
                if (hardProtected) protectedCount++;
                let inventoryRecord = null, inventoryQualified = false, inventoryRequiredQuiet = 0, inventoryProtected = hardProtected;
                const inventoryCategoryRequirement = inv.oldSeedMode && config.protection.respectCategoryRequirements && categoryInfo.required;
                const inventoryRequiredSeed = inventoryCategoryRequirement && !(inventoryCategoryRequirement[2] !== undefined &&
                    t.uploaded / t.size >= Number(inventoryCategoryRequirement[2])) ?
                    Math.max(inventoryMinSeedSeconds, Number(inventoryCategoryRequirement[1]) * 3600) : inventoryMinSeedSeconds;
                if (inventoryEvaluate && complete) {
                    inventoryCounted.add(t.hash);
                    completedCount++;
                    const managed = !inventoryExcluded(category, host);
                    if (managed) managedCompleted++;
                    const seedState = ['uploading', 'stalledUP', 'forcedUP'].includes(t.state);
                    if (inventoryEvaluate && managed && seedState && nonnegative(t.completed) && finite(t.completedTime) && t.completedTime > 0 && t.completedTime <= sampleTime) {
                        inventorySeen.add(t.hash);
                        const reportedSeed = t.originProp && t.originProp.seeding_time;
                        const seedKnown = reportedSeed === undefined || nonnegative(reportedSeed);
                        const fresh = pressureFresh && seedKnown && nonnegative(t.uploadSpeed) && nonnegative(t.downloadSpeed);
                        inventoryRecord = inventoryStore.tasks.get(t.hash);
                        const gap = inventoryRecord ? sampleTime - inventoryRecord.at : 0;
                        const id = inventoryRecord && inventoryRecord.identity;
                        const validRecord = id && id.addedTime === t.addedTime && id.completedTime === t.completedTime &&
                            id.completed === t.completed && id.size === t.size && id.name === t.name &&
                            id.category === category && id.tracker === t.tracker && id.savePath === t.savePath &&
                            t.uploaded >= inventoryRecord.uploaded && t.downloaded >= inventoryRecord.downloaded &&
                            !(nonnegative(reportedSeed) && nonnegative(inventoryRecord.reportedSeed) && reportedSeed < inventoryRecord.reportedSeed);
                        const connected = validRecord && fresh && inventoryRecord.fresh && gap > 0 && gap <= inv.maxEvidenceGapSeconds;
                        const sameStamp = validRecord && fresh && inventoryRecord.fresh && gap === 0;
                        const activity = inventoryRecord && (t.uploaded !== inventoryRecord.uploaded ||
                            t.downloaded !== inventoryRecord.downloaded || t.uploadSpeed !== 0 || t.downloadSpeed !== 0);
                        if (inventoryRecord) {
                            const resetReason = !validRecord ? (t.uploaded < inventoryRecord.uploaded || t.downloaded < inventoryRecord.downloaded ||
                                (nonnegative(reportedSeed) && nonnegative(inventoryRecord.reportedSeed) && reportedSeed < inventoryRecord.reportedSeed)
                                ? 'counter-rollback' : 'identity-changed') : !fresh ? 'invalid-seed-or-speed' :
                                !sameStamp && !connected ? 'evidence-gap' : activity ? 'activity' : null;
                            if (resetReason) recordInventoryTaskReset(inventoryStore, resetReason, inventoryRecord);
                        } else inventoryDiagnostics(inventoryStore).newRecords++;
                        if (!validRecord) inventoryRecord = { identity: { addedTime: t.addedTime, completedTime: t.completedTime,
                            completed: t.completed, size: t.size, name: t.name, category, tracker: t.tracker, savePath: t.savePath },
                            quietSeconds: 0, seedSeconds: 0 };
                        // 严格零流量证据继续独立维护，用于无损回退；低贡献窗口只从实际增量或已证实的零流量前缀建立。
                        if (inv.lowActivity.enabled) inventoryRecord.activityEvidence = inventoryActivityWindow(inventoryRecord,
                            sampleTime, t.uploaded, t.downloaded,
                            inv.coldSeconds + Math.min(inv.maxRatioBonusSeconds, inv.ratioBonusSeconds * Math.log2(1 + t.uploaded / t.size)),
                            inv.coldSeconds + inv.maxRatioBonusSeconds, inv.lowActivity.recentSeconds, connected, sameStamp);
                        if (connected) {
                            inventoryRecord.seedSeconds = Math.min(inventoryRequiredSeed, inventoryRecord.seedSeconds + gap);
                            inventoryRecord.quietSeconds = t.uploaded === inventoryRecord.uploaded && t.downloaded === inventoryRecord.downloaded &&
                                t.uploadSpeed === 0 && t.downloadSpeed === 0 ? Math.min(30 * 86400, inventoryRecord.quietSeconds + gap) : 0;
                        } else if (!sameStamp) { inventoryRecord.quietSeconds = 0; inventoryRecord.seedSeconds = 0; }
                        if (t.uploadSpeed !== 0 || t.downloadSpeed !== 0 ||
                            (sameStamp && (t.uploaded !== inventoryRecord.uploaded || t.downloaded !== inventoryRecord.downloaded)))
                            inventoryRecord.quietSeconds = 0;
                        if (inventoryRecord.requiredQuietSeconds === undefined || inventoryRecord.uploaded !== t.uploaded)
                            inventoryRecord.requiredQuietSeconds = inv.coldSeconds + Math.min(inv.maxRatioBonusSeconds,
                                inv.ratioBonusSeconds * Math.log2(1 + t.uploaded / t.size));
                        inventoryRecord.at = sampleTime; inventoryRecord.fresh = fresh;
                        inventoryRecord.uploaded = t.uploaded; inventoryRecord.downloaded = t.downloaded;
                        inventoryRecord.reportedSeed = reportedSeed;
                        inventoryStore.tasks.set(t.hash, inventoryRecord);
                        inventoryRequiredQuiet = inventoryRecord.requiredQuietSeconds;
                        const effectiveSeed = nonnegative(reportedSeed) ? reportedSeed : inventoryRecord.seedSeconds;
                        // 仅加强老种库存保护，不改变原空间/带宽链的类别资格。完成年龄不能冒充实际 HR 做种时长。
                        if (inv.oldSeedMode && config.protection.respectCategoryRequirements) {
                            const required = categoryInfo.required;
                            if (/(?:^|[|,;\s])HR(?=$|[|,;\s])/i.test(category) || (required &&
                                effectiveSeed < Number(required[1]) * 3600 &&
                                !(required[2] !== undefined && t.uploaded / t.size >= Number(required[2])))) inventoryProtected = true;
                        }
                        inventoryQualified = fresh && !inventoryProtected && mature &&
                            sampleTime - t.completedTime >= inventoryRequiredSeed && effectiveSeed >= inventoryRequiredSeed &&
                            (inv.lowActivity.enabled ? inventoryActivityAllowed(inventoryRecord.activityEvidence,
                                t.uploaded, t.downloaded, t.uploadSpeed, t.downloadSpeed, inv.lowActivity) :
                                inventoryRecord.quietSeconds >= inventoryRequiredQuiet && t.uploadSpeed === 0 && t.downloadSpeed === 0);
                    }
                }
                let stallSeconds = 0;
                const zeroProgress = stallConfig.enabled && downloading && !hardProtected &&
                    !(config.protection.respectCategoryRequirements && categoryInfo.stalledRequired) &&
                    t.progress === 0 && t.completed === 0 && t.uploaded === 0 && t.downloaded === 0 &&
                    t.uploadSpeed === 0 && t.downloadSpeed === 0;
                if (stallStore) {
                    if (!zeroProgress) stallStore.tasks.delete(t.hash);
                    else {
                        const fresh = stamp !== null && now >= sampleTime &&
                            now - sampleTime <= config.executionGuard.maxSnapshotAgeSeconds && runtime.status !== false;
                        let record = stallStore.tasks.get(t.hash);
                        const gap = record ? sampleTime - record.at : 0;
                        // 当前选中的 Tracker 会随重试/轮换改变，不是同一 hash 任务的稳定身份。
                        // 每轮仍先按当前 host 检查原保护；缺失/受保护 Tracker 不会进入这里，绝不补记观察。
                        if (!record || record.added !== t.addedTime || record.size !== t.size || record.category !== category ||
                            gap < 0 || gap > stallConfig.maxResumeGapSeconds) {
                            record = { added: t.addedTime, size: t.size, category, tracker: host, seconds: 0, at: sampleTime, fresh: false };
                            stallStore.tasks.set(t.hash, record);
                        } else if (fresh && record.fresh && gap > 0 && gap <= stallConfig.maxEvidenceGapSeconds)
                            record.seconds = Math.min(stallConfig.minObservedSeconds, record.seconds + gap);
                        // 保留当前值仅供旧代码安全回退兼容，不再作为观察计时重置条件。
                        record.tracker = host; record.at = sampleTime; record.fresh = fresh;
                        stallSeconds = record.seconds;
                    }
                }
                const stalledQualified = zeroProgress && stallStore.tasks.get(t.hash).fresh && mature &&
                    sampleTime - t.addedTime >= stallConfig.minAgeSeconds &&
                    stallSeconds >= stallConfig.minObservedSeconds;
                const stalledReady = stalledQualified && validSpace && !state.spacePressure && !ioPressure && !bandwidthPressure;

                const downloadAge = sampleTime - t.addedTime;
                const seedAge = finite(t.completedTime) && t.completedTime > 0 ? sampleTime - t.completedTime : -1;
                const graceMet = complete ? seedAge >= config.observation.minSeedAgeSeconds :
                    downloadAge >= config.observation.hardDownloadGraceSeconds &&
                    (blackReady || highLoadReady || downloadAge >= config.observation.newDownloadGraceSeconds ||
                        (paid && config.observation.paidDownloadBudgetGiB > 0 && s.paidBytes >= config.observation.paidDownloadBudgetGiB * GiB));
                const uploadShare = up > 0 ? Math.min(1, s.shortUp / up) : 0;
                // 已确认黑车只保留显著的当前上传贡献保护；不能仅凭达到网口1%就一直保留低回报下载。
                const activeUp = highLoadReady && !blackReady ? recentUp : s.shortUp;
                const legacyActive = activeUp >= config.benefit.activeUploadMiB * MiB &&
                    ((!blackReady && !bandwidthReady && activeUp >= config.uploadMbps * 1000000 / 8 * config.benefit.activeCapacityFraction) ||
                        (up > 0 && activeUp / up >= config.benefit.activeUploadShare));
                const recentQualified = lr.enabled && returnInterval && (blackReady || bandwidthReady);
                const active = recentQualified ? returnUp >= lr.materialUploadMiB * MiB : legacyActive;
                const returnEvidence = lr.enabled ? { intervalValid: Boolean(returnInterval), intervalSeconds: returnInterval ? interval : 0,
                    uploadBps: returnUp, downloadBps: returnDown, protectionMode: recentQualified ? 'recent-absolute-upload' : 'ordinary',
                    materialUploadMiB: lr.materialUploadMiB, legacyProtectionBypassed: recentQualified && legacyActive && !active } : null;
                if (recentQualified) {
                    state.window.lowReturnRecentQualifiedOccurrences++;
                    state.window.lowReturnLegacyProtectionBypassed += legacyActive && !active ? 1 : 0;
                    state.window.lowReturnMaterialUploadProtected += active ? 1 : 0;
                }
                if (!critical) {
                    // 新保护仅补当前上传，不改变原有黑车/带宽确认阈值或 critical 兜底。
                    if (config.executionGuard.enabled && state.spacePressure && !blackReady && !bandwidthReady &&
                        uploadSpeed >= config.benefit.activeUploadMiB * MiB &&
                        (uploadSpeed >= config.uploadMbps * 1000000 / 8 * config.benefit.activeCapacityFraction ||
                            (up > 0 && uploadSpeed / up >= config.benefit.activeUploadShare))) blockers.push('current-active-upload');
                    if (!mature) blockers.push('insufficient-history');
                    if (!graceMet) blockers.push('minimum-age');
                    if (active) blockers.push('active-upload');
                }
                // 暂停/排队任务不能被当成正在争用下载 IO 或持续亏损的活跃任务。
                let reason = null;
                if (criticalDownloadedActive) reason = 'space-critical';
                else if (blackReady) reason = 'competitive-black-car';
                else if (critical) reason = 'space-critical';
                else if (bandwidthReady) reason = 'bandwidth-low-return';
                else if (state.spacePressure) reason = critical ? 'space-critical' : 'space-low';
                else if (stalledReady) reason = 'stalled-zero-progress';
                else if (downloading && s.lowSeconds >= config.observation.lowBenefitSeconds) {
                    if (ioPressure && (weakUpload || poorIOReturn) && busyDownload) reason = 'io-low-benefit';
                    else if (paidLoss) reason = 'paid-negative-benefit';
                }
                let slow = null;
                if (config.slowPartial.enabled && !complete) {
                    const group = storageGroups.get(storageKeys.get(t.hash)), hint = t.originProp?.bufferStorage;
                    const count = group ? group.size-1 : MODE === 'observe' && hint?.known ? hint.sharedPeers : null;
                    slow = slowEvidence(t,s,sampleTime,pressureFresh,!hardProtected && !categoryInfo.required,count,config.slowPartial,excludes);
                    if (slow) {
                        slowCounts[slow.status] = (slowCounts[slow.status] || 0) + 1;
                        slowLongest = Math.max(slowLongest,slow.observedSeconds);
                        if (!reason && slow.status === 'qualified' && validSpace && ioKnown && !ioHigh && !state.spacePressure &&
                            !ioPressure && !bandwidthPressure && !state.activeGroup && !state.pendingSpace.size &&
                            now-state.lastSlowAt >= config.slowPartial.intervalSeconds) reason = 'slow-partial-low-demand';
                    }
                } else if (s.slow) delete s.slow;
                const reclaimBytes = Math.min(t.size, nonnegative(t.completed) ? t.completed : t.size * t.progress);
                const groupKey = storageKeys.get(t.hash);
                // 只读采集器的脱敏回放字段：不包含路径；旧历史没有此字段，保持 unknown，不猜同名共享。
                const recordedStorage = t.originProp && t.originProp.bufferStorage;
                const recordedKnown = recordedStorage && recordedStorage.known === true &&
                    Number.isInteger(recordedStorage.sharedPeers) && recordedStorage.sharedPeers >= 0 &&
                    recordedStorage.sharedPeers < maindata.torrents.length;
                const known = config.sharedDataReclaim.enabled && (groupKey !== undefined || Boolean(recordedKnown));
                const sharedPeers = !known ? null : groupKey !== undefined ?
                    storageGroups.get(groupKey).size - 1 : recordedStorage.sharedPeers;
                const deleteFilesPlanned = known ? sharedPeers === 0 : null;
                const storage = { known, sharedPeers, deleteFilesPlanned, logicalReclaimBytes: reclaimBytes,
                    directReclaimBytes: deleteFilesPlanned === false ? 0 : reclaimBytes,
                    estimateSource: !known ? 'logical-upper-bound-unknown-sharing' :
                        sharedPeers > 0 ? 'vertex-torrent-only' : 'logical-upper-bound-delete-files' };
                storageKnown += known ? 1 : 0;
                sharedDataTasks += sharedPeers > 0 ? 1 : 0;
                if (criticalDownloadedActive) {
                    if (!nonnegative(t.completed) || t.completed > t.size) blockers.push('invalid-completed-bytes');
                    if (!known) blockers.push('unknown-reclaim-storage');
                    if (!nonnegative(t.uploadSpeed) || !nonnegative(t.downloadSpeed) ||
                        !nonnegative(maindata.uploadSpeed) || !nonnegative(maindata.downloadSpeed)) blockers.push('unknown-current-rates');
                }
                if (!reason) {
                    if (blackSuspect && !blackQualified) blockers.push('black-car-observing');
                    if (blackQualified && finishSoon) blockers.push('finishing-soon');
                    if (bandwidthLowReturn && (bandwidthPressure || highLoadSuspect) && !bandwidthQualified) blockers.push('bandwidth-return-observing');
                    if (bandwidthQualified && bandwidthFinishSoon && !blockers.includes('finishing-soon')) blockers.push('finishing-soon');
                    if (!state.spacePressure && !ioPressure && !paidLoss && !blackSuspect &&
                        !(bandwidthLowReturn && (bandwidthPressure || highLoadSuspect))) blockers.push('no-resource-pressure');
                    if (complete && ioPressure) blockers.push('completed-not-download-io-target');
                    if (!complete && !downloading) blockers.push('inactive-download');
                    if (downloading && (paidLoss || (ioPressure && (weakUpload || poorIOReturn)))) {
                        if (!busyDownload) blockers.push('insufficient-download-load');
                        if (s.lowSeconds < config.observation.lowBenefitSeconds) blockers.push('low-benefit-not-sustained');
                    } else if (!complete && ioPressure) blockers.push('acceptable-io-return');
                }
                if (state.spacePressure && reclaimBytes <= 0) blockers.push('no-reclaimable-space');
                // 持续评价价值，独立于资源触发和保护：即使不能删除，也给出原因。
                const retentionValue = futureBenefit / Math.max(1 / 1024, reclaimBytes / GiB);
                const density = conservativeUp / Math.max(1 / 1024, reclaimBytes / GiB) / 1024;
                const concerns = [];
                if (futureBenefit < 0) concerns.push('negative-projected-buffer');
                if (conservativeUp < config.benefit.lowUploadKiB * 1024) concerns.push('low-upload');
                if (reclaimBytes > 0 && density < config.benefit.lowDensityKiBPerGiB) concerns.push('low-space-return');
                if (poorIOReturn) concerns.push('low-download-return');
                if (blackSuspect) concerns.push('competitive-black-car');
                if (bandwidthLowReturn) concerns.push('low-bandwidth-return');
                const lowValue = mature && concerns.length > 0;
                const canDelete = Boolean(reason) && blockers.length === 0;
                const stalledInfo = zeroProgress ? { observedSeconds: stallSeconds, requiredSeconds: stallConfig.minObservedSeconds,
                    ageSeconds: sampleTime - t.addedTime, minAgeSeconds: stallConfig.minAgeSeconds,
                    qualified: stalledQualified, resourcePriorityBlocked: stalledQualified && !stalledReady } : null;
                if (zeroProgress) {
                    if (stalledQualified) stalledQualifiedCount++;
                    if (canDelete && reason === 'stalled-zero-progress') stalledEligibleCount++;
                    insert(stalledWatch, { hash: t.hash, value: -stallSeconds, ...stalledInfo,
                        blockers, canDelete: canDelete && reason === 'stalled-zero-progress' }, config.watch.limitPerState);
                }
                const blackInfo = blackSuspect ? {
                    competitionSource: blackRoute, connectedSeeders, swarmSeeders, transferRatio,
                    evidenceSource: lr.enabled ? 'fresh-counter-interval' : 'ema',
                    ratioLimit: blackRatioLimit, ratioTierMinDownloadMiB: competition ? ratioTier.minDownloadMiB : null,
                    confirmationPath: fastEvidence ? 'fast-connected' : competition ? 'normal-competition' : 'unknown-competition',
                    downloadShare, capacityShare, effectiveDownloadBps: effectiveDown,
                    sustainedSeconds: s.blackSeconds, fastSustainedSeconds: s.fastBlackSeconds,
                    requiredSeconds: blackRequiredSeconds, normalRequiredSeconds, finishGraceGiB, finishGraceSeconds,
                    qualified: blackQualified, finishSoon, remainingBytes: remaining,
                    bandwidthReliefBps: effectiveDown,
                    futureWriteAvoidedBytes: Math.min(remaining, effectiveDown * bc.reliefHorizonSeconds)
                } : null;
                if (blackSuspect) {
                    blackCarSuspects++;
                    if (blackQualified) blackCarQualifiedCount++;
                    if (canDelete && reason === 'competitive-black-car') blackCarEligibleCount++;
                    insert(blackCarWatch, { hash: t.hash, value: transferRatio, reclaimBytes, free: isFree,
                        ...blackInfo, blockers, canDelete, deletionReason: canDelete ? reason : null,
                        lowReturnEvidence: returnEvidence }, config.watch.limitPerState);
                }
                const bandwidthInfo = bandwidthLowReturn ? {
                    confirmationPath: useHighLoad ? (lr.enabled ? 'high-load-recent' : 'high-load-120s') : 'global-pressure',
                    evidenceSource: lr.enabled || useHighLoad ? 'fresh-counter-interval' : 'ema',
                    globalPressure: bandwidthPressure, globalUtilization: downloadUtilization,
                    globalPressureSeconds: state.bandwidthSeconds, transferRatio: bandwidthRatio,
                    ratioLimit: useHighLoad ? hl.maxUploadDownloadRatio : bw.maxUploadDownloadRatio,
                    sustainedSeconds: useHighLoad ? s.highLoadSeconds : s.bandwidthLowSeconds,
                    requiredSeconds: useHighLoad ? hl.sustainedSeconds : bw.lowReturnSeconds, qualified: bandwidthQualified,
                    finishSoon: bandwidthFinishSoon, bandwidthReliefBps: bandwidthDown,
                    highLoad: hl.enabled ? { suspect: highLoadSuspect, qualified: highLoadQualified,
                        sustainedSeconds: s.highLoadSeconds, requiredSeconds: hl.sustainedSeconds,
                        intervalValid: Boolean(highLoadInterval), intervalSeconds: highLoadInterval ? interval : 0,
                        uploadBps: recentUp, downloadBps: recentDown, transferRatio: recentRatio,
                        downloadShare: recentDownloadShare, capacityShare: recentCapacityShare,
                        finishSoon: highLoadFinishSoon, finishGraceGiB: hl.finishGraceGiB, finishGraceSeconds: hl.finishGraceSeconds } : null
                } : null;
                if (bandwidthLowReturn) {
                    bandwidthLowReturnCount++;
                    if (bandwidthQualified) bandwidthQualifiedCount++;
                    if (canDelete && reason === 'bandwidth-low-return') bandwidthEligibleCount++;
                    insert(bandwidthWatch, { hash: t.hash, value: bandwidthRatio, reclaimBytes, free: isFree,
                        ...bandwidthInfo, blockers, canDelete, deletionReason: canDelete ? reason : null,
                        lowReturnEvidence: returnEvidence }, config.watch.limitPerState);
                }
                if (lowValue) {
                    lowValueCount++;
                    for (const blocker of blockers) lowValueBlockers[blocker] = (lowValueBlockers[blocker] ?? 0) + 1;
                }
                if (finite(retentionValue)) insert(complete ? watchCompleted : watchDownloading, {
                    hash: t.hash, value: retentionValue, reclaimBytes, storage, complete, free: isFree,
                    assessment: !mature ? 'warming' : lowValue ? 'low-value' : 'relative-low-rank',
                    concerns, blockers, canDelete, deletionReason: canDelete ? reason : null,
                    shortUploadBps: s.shortUp, longUploadBps: s.longUp, downloadBps: s.down,
                    uploadShare, uploadKiBPerGiB: density, futureBenefitBytes: futureBenefit,
                    lowSeconds: s.lowSeconds, observedSeconds: s.observedSeconds,
                    ioPressureSource, blackCar: blackInfo, bandwidthCompetition: bandwidthInfo, stalledCleanup: stalledInfo,
                    lowReturnEvidence: returnEvidence
                }, config.watch.limitPerState);
                if (inventoryEvaluate && complete && !held && ['uploading', 'stalledUP', 'forcedUP'].includes(t.state))
                    inventoryOptions.push({ t, storage, record: inventoryRecord, qualified: inventoryQualified && !active,
                        requiredQuietSeconds: inventoryRequiredQuiet, minSeedSeconds: inventoryRequiredSeed,
                        evidenceSeconds: inv.lowActivity.enabled && inventoryRecord && inventoryRecord.activityEvidence ?
                            inventoryRecord.activityEvidence.coverageSeconds : inventoryRecord ? inventoryRecord.quietSeconds : 0,
                        activityEvidence: inv.lowActivity.enabled && inventoryRecord ? inventoryRecord.activityEvidence : null,
                        groupKey, mature, hardProtected: inventoryProtected, active,
                        seedAge: sampleTime - t.completedTime, shortUp: s.shortUp, longUp: s.longUp,
                        futureBenefit, isFree });
                if (!canDelete) continue;
                const value = reason === 'competitive-black-car' ? transferRatio : reason === 'bandwidth-low-return' ? bandwidthRatio :
                    state.spacePressure ? futureBenefit / Math.max(1 / 1024, reclaimBytes / GiB) :
                    s.shortUp - (paid ? s.down : 0);
                if (!finite(value)) continue;
                eligibleCount++;
                if (config.maxDelete === 0) continue;
                const candidate = { hash: t.hash, reason, value, reclaimBytes, storage,
                    shortUploadBps: s.shortUp, longUploadBps: s.longUp, downloadBps: s.down,
                    futureBenefitBytes: futureBenefit, free: isFree, complete, lowSeconds: s.lowSeconds,
                    ioPressureSource, priority: reason === 'competitive-black-car' ? 0 : reason === 'bandwidth-low-return' ? 1 : reason === 'stalled-zero-progress' ? 3 : reason === 'slow-partial-low-demand' ? 4 : 2,
                    bandwidthReliefBps: reason === 'competitive-black-car' ? effectiveDown : reason === 'bandwidth-low-return' ? bandwidthDown : 0,
                    blackCar: blackInfo, bandwidthCompetition: bandwidthInfo, stalledCleanup: stalledInfo, lowReturnEvidence: returnEvidence };
                if (reason === 'slow-partial-low-demand') {
                    candidate.slowPartial = slow;
                    Object.defineProperty(candidate,'slowGuard',{value:{f:slowFields(t),up:t.uploadSpeed,down:t.downloadSpeed,
                        interval:config.slowPartial.intervalSeconds,members:storageGroups.get(groupKey),
                        resources:Object.fromEntries(['freeSpaceOnDisk','downloadSpeed','uploadSpeed','queuedIO','readCacheOverload','writeCacheOverload'].map(k => [k,maindata[k]]))}});
                }
                if (recentQualified && ['competitive-black-car', 'bandwidth-low-return'].includes(reason)) {
                    const black = reason === 'competitive-black-car', high = !black && useHighLoad;
                    Object.defineProperty(candidate, 'lowReturnGuard', { value: {
                        uploadBps: returnUp, downloadBps: returnDown, materialUploadBps: lr.materialUploadMiB * MiB,
                        maxRatio: black ? blackRatioLimit : high ? hl.maxUploadDownloadRatio : bw.maxUploadDownloadRatio,
                        minDownloadBps: (black ? bc.minDownloadMiB : high ? hl.minDownloadMiB : bw.minDownloadMiB) * MiB,
                        minCapacityBps: (black ? bc.minCapacityShare : high ? hl.minCapacityShare : 0) * config.downloadMbps * 1000000 / 8,
                        shareMinDownloadBps: (black ? bc.dominantDownloadMiB : high ? hl.minDownloadMiB : 0) * MiB,
                        minDownloadShare: black ? bc.minDownloadShare : high ? hl.minDownloadShare : 0,
                        minGlobalDownloadBps: !black && !high ? bw.exitUtilization * config.downloadMbps * 1000000 / 8 : 0
                    } });
                }
                if (reason === 'bandwidth-low-return' && highLoadReady) Object.defineProperty(candidate, 'highLoadGuard', { value: {
                    uploadBps: recentUp, downloadBps: recentDown, maxRatio: hl.maxUploadDownloadRatio,
                    minDownloadBps: hl.minDownloadMiB * MiB,
                    minCapacityBps: config.downloadMbps * 1000000 / 8 * hl.minCapacityShare,
                    minDownloadShare: hl.minDownloadShare
                } });
                if (config.executionGuard.enabled) Object.defineProperty(candidate, 'guardIdentity', { value: {
                    addedTime: t.addedTime, size: t.size, name: t.name, category: t.category, tracker: t.tracker,
                    savePath: t.savePath, state: t.state, progress: t.progress, completedTime: t.completedTime, completed: t.completed,
                    uploaded: t.uploaded, downloaded: t.downloaded
                } }); // 不可枚举：原始路径及 Tracker 永不进入候选 JSON/展开日志。
                if (emergencyRanking) {
                    // 当前上传恢复也立即抬高风险；不能只看滞后的短期 EMA。
                    const rankingUpload = Math.max(uploadSpeed, conservativeUp);
                    const significantUpload = rankingUpload >= config.benefit.activeUploadMiB * MiB &&
                        (rankingUpload >= config.uploadMbps * 1000000 / 8 * config.benefit.activeCapacityFraction ||
                            (up > 0 && rankingUpload / up >= config.benefit.activeUploadShare));
                    const softReasons = [];
                    if (!mature) softReasons.push('insufficient-history');
                    if (!graceMet) softReasons.push('minimum-age');
                    if (active || significantUpload) softReasons.push('active-upload');
                    if (!complete && (finishSoon || bandwidthFinishSoon)) softReasons.push('finishing-soon');
                    const rank = softReasons.length ? 3 : complete ?
                        (rankingUpload < config.benefit.lowUploadKiB * 1024 ? 0 : 1) : 2;
                    const tier = ['cold-completed', 'quiet-completed', 'other-reclaimable', 'soft-protected-fallback'][rank];
                    candidate.emergency = { rank, tier, softReasons, rankingUploadBps: rankingUpload,
                        reclaimRank: (criticalLargeActive || recoveryLargeActive) && rank <= 1 ? 0 : rank,
                        largeReclaimActive: criticalLargeActive || recoveryLargeActive,
                        usefulReclaimBytes: Math.min(storage.directReclaimBytes, emergencyTargetPerSlotBytes),
                        targetPerSlotBytes: emergencyTargetPerSlotBytes };
                    emergencyEligibleByTier[tier] = (emergencyEligibleByTier[tier] ?? 0) + 1;
                    if (criticalDownloadedActive) {
                        candidate.criticalDownloadedReclaim = { uploadRank: downloadedUploadRank, recentUploadBps: downloadedRecentUp,
                            uploadEvidence: downloadedUploadInterval ? 'fresh-counter-and-speed' : 'current-speed-and-history',
                            downloadedBytes: t.completed, directReclaimBytes: storage.directReclaimBytes,
                            sizeFirstWithinUploadRank: true, completedAndDownloadingTogether: true };
                        Object.defineProperty(candidate, 'criticalDownloadedGuard', { value: {
                            criticalBytes: config.disk.criticalGiB * GiB, uploadRank: downloadedUploadRank,
                            uploadBps: downloadedRecentUp, members: groupKey === undefined ? null : storageGroups.get(groupKey) } });
                    }
                    if (criticalLargeActive && !criticalDownloadedActive && rank <= 1) Object.defineProperty(candidate, 'criticalLargeGuard', { value: true });
                    if (recoveryLargeActive && rank <= 1) Object.defineProperty(candidate, 'recoveryLargeGuard', { value: true });
                    if ((criticalLargeActive || recoveryLargeActive) && (!legacyEmergencyBest || compareEmergencyLegacy(candidate, legacyEmergencyBest) < 0))
                        legacyEmergencyBest = candidate;
                }
                if (cc.enabled && critical && candidate.emergency && storage.known &&
                    storage.deleteFilesPlanned === true && storage.directReclaimBytes > 0) {
                    if (candidate.emergency.rank <= 1)
                        capacitySafeDirectBytes = Math.max(capacitySafeDirectBytes, storage.directReclaimBytes);
                    // 不增加原可删集合：仅升级已通过硬保护、成熟/年龄、非临近完成、持续低上传的直接目标。
                    const finishRate = Math.max(downloadSpeed, nonnegative(intervalDown) ? intervalDown : 0);
                    const capacityFinishSoon = !complete && finishRate > 0 &&
                        remaining <= Math.max(bc.finishGraceGiB, bw.finishGraceGiB) * GiB &&
                        remaining / finishRate <= Math.max(bc.finishGraceSeconds, bw.finishGraceSeconds);
                    if (reason === 'space-critical' && candidate.emergency.rank >= 2 && mature && graceMet &&
                        typeof t.name === 'string' && t.name && nonnegative(t.completed) && t.completed > 0 && t.completed <= t.size &&
                        storage.directReclaimBytes >= capacityMinimumDirectBytes &&
                        candidate.emergency.softReasons.every(x => x === 'active-upload') &&
                        s.capacityWasLow && s.capacityLowSeconds >= cc.lowUploadSeconds &&
                        (complete ? ['uploading', 'stalledUP', 'forcedUP'].includes(t.state) :
                            downloading && !finishSoon && !bandwidthFinishSoon && !capacityFinishSoon)) {
                        capacityQualified++;
                        if (!capacityBest || candidate.emergency.rank < capacityBest.emergency.rank ||
                            (candidate.emergency.rank === capacityBest.emergency.rank &&
                                (candidate.emergency.usefulReclaimBytes > capacityBest.emergency.usefulReclaimBytes ||
                                    (candidate.emergency.usefulReclaimBytes === capacityBest.emergency.usefulReclaimBytes &&
                                        (candidate.futureBenefitBytes < capacityBest.futureBenefitBytes ||
                                            (candidate.futureBenefitBytes === capacityBest.futureBenefitBytes &&
                                                (storage.directReclaimBytes < capacityBest.storage.directReclaimBytes ||
                                                    (storage.directReclaimBytes === capacityBest.storage.directReclaimBytes && candidate.hash < capacityBest.hash))))))))
                            capacityBest = candidate;
                    }
                }
                // 仅对已通过全部普通资格的空间候选建成本选项，critical 仍走原应急链。
                if (planner.enabled && !critical && state.spacePressure && candidate.priority === 2) {
                    const rankingUpload = Math.max(uploadSpeed, conservativeUp);
                    const risk = complete ? (rankingUpload < config.benefit.lowUploadKiB * 1024 ? 0 : 1) : 2;
                    const useful = Math.min(storage.directReclaimBytes, targetBytes);
                    const cost = useful > 0 ? (Math.max(0, futureBenefit) + planner.actionCostMiB * MiB +
                        Math.max(0, storage.directReclaimBytes - targetBytes) / GiB * planner.overshootCostMiBPerGiB * MiB) / useful : Infinity;
                    const option = { candidate, risk, cost, rankingUpload };
                    if (tailActive && complete && storage.known && storage.deleteFilesPlanned === true &&
                        (groupKey !== undefined && storageGroups.get(groupKey).size === 1 ||
                            MODE === 'observe' && recordedKnown && sharedPeers === 0) && nonnegative(t.completed) &&
                        t.completed > 0 && t.completed <= t.size && nonnegative(t.uploadSpeed) && nonnegative(t.downloadSpeed) &&
                        nonnegative(maindata.uploadSpeed) && nonnegative(maindata.downloadSpeed) &&
                        storage.directReclaimBytes > 0 && storage.directReclaimBytes <= tailMaxDirectBytes &&
                        !(rankingUpload >= config.benefit.activeUploadMiB * MiB &&
                            (rankingUpload >= config.uploadMbps * 1000000 / 8 * config.benefit.activeCapacityFraction ||
                                (up > 0 && rankingUpload / up >= config.benefit.activeUploadShare)))) {
                        tailDirectOptions.push({ candidate, cost: tailCost(candidate) });
                    }
                    // 只比较同一已合并的冷/安静完成安全档；不拿更高风险的未完成或软保护
                    // 大目标冒充当前安全直接回收能力，也不为选组放宽其资格。
                    if (candidate.complete && candidate.emergency && candidate.emergency.rank <= 1)
                        maxSafeCompletedDirectBytes = Math.max(maxSafeCompletedDirectBytes, storage.directReclaimBytes);
                    if ((config.groupPhaseGuard.enabled || startWindow) &&
                        !recoveryLargeActive && complete && mature && graceMet &&
                        (!config.groupStartAdmission.enabled || (nonnegative(t.completed) && t.completed <= t.size &&
                            nonnegative(t.uploadSpeed) && nonnegative(t.downloadSpeed) &&
                            nonnegative(maindata.uploadSpeed) && nonnegative(maindata.downloadSpeed))) &&
                        storage.known && storage.deleteFilesPlanned === true && storage.directReclaimBytes > 0 &&
                        !(rankingUpload >= config.benefit.activeUploadMiB * MiB &&
                            (rankingUpload >= config.uploadMbps * 1000000 / 8 * config.benefit.activeCapacityFraction ||
                                (up > 0 && rankingUpload / up >= config.benefit.activeUploadShare)))) {
                        const before = phaseDirectBest;
                        if (!before || Math.min(storage.directReclaimBytes, targetBytes) > Math.min(before.storage.directReclaimBytes, targetBytes) ||
                            (Math.min(storage.directReclaimBytes, targetBytes) === Math.min(before.storage.directReclaimBytes, targetBytes) &&
                                (futureBenefit < before.futureBenefitBytes ||
                                    (futureBenefit === before.futureBenefitBytes && (storage.directReclaimBytes < before.storage.directReclaimBytes ||
                                        (storage.directReclaimBytes === before.storage.directReclaimBytes && candidate.hash < before.hash))))))
                            phaseDirectBest = candidate;
                    }
                    Object.defineProperty(candidate, 'planOption', { value: option });
                    if (planningActive && useful > 0 && (!bestPlannedDirect || risk < bestPlannedDirect.risk ||
                        (risk === bestPlannedDirect.risk && (cost < bestPlannedDirect.cost ||
                            (cost === bestPlannedDirect.cost && compare(candidate, bestPlannedDirect.candidate) < 0))))) bestPlannedDirect = option;
                    const group = groupKey !== undefined && storageGroups.get(groupKey);
                    if (groupConfig.enabled && group && group.size <= groupConfig.maxMembers &&
                        complete && mature && graceMet && !hardProtected && !active && risk === 0 &&
                        Number.isFinite(t.uploadSpeed) && t.uploadSpeed >= 0) {
                        if (!planGroups.has(groupKey)) planGroups.set(groupKey, []);
                        planGroups.get(groupKey).push(option);
                    }
                }
                insert(shortlist, candidate, config.maxDelete, emergencyRanking ? compareEmergency :
                    state.spacePressure && config.sharedDataReclaim.enabled ? compareSpace : compare);
            }
            // 单步成本近似，不做组合搜索；共享组最多 3(配置上限4)成员，每次仍仅发放一个。
            const baseline = shortlist[0];
            // v13 保持任意正直接回收优先；v14 单独 opt-in 仅在新鲜物理趋势证明所有
            // 同等安全档的冷/安静完成直接目标均不足一个删除节奏净消耗时，允许原冷组成本比较；无更优安全组则回退。
            // 黑车/带宽、critical、普通资格不变；现有组最后成员本身是基线时可完成闭环。
            const activeMembers = state.activeGroup && storageGroups.get(state.activeGroup.key);
            const finishingRecoveryGroup = Boolean(activeMembers && activeMembers.size === 1 && baseline &&
                activeMembers.has(baseline.hash) && baseline.storage.directReclaimBytes > 0 &&
                planGroups.has(state.activeGroup.key));
            const capacitySecondsToFloor = effectiveTrendReady && state.spaceTrend.rate > 0
                ? Math.max(0, free - cc.safetyFloorGiB * GiB) / state.spaceTrend.rate : null;
            const capacityPending = [...state.pendingSpace].some(([hash, p]) => state.stats.has(hash) &&
                now - p.at < config.executionGuard.pendingSeconds);
            const capacityActive = cc.enabled && !criticalDownloadedActive && critical && effectiveTrendReady &&
                state.criticalCapacitySeconds >= cc.minCriticalSeconds && consumptionPerSlotBytes > 0 &&
                capacitySafeDirectBytes < consumptionPerSlotBytes && capacitySecondsToFloor !== null &&
                capacitySecondsToFloor <= cc.maxTimeToFloorSeconds && !capacityPending;
            const capacitySelected = Boolean(capacityActive && baseline && baseline.storage.known && capacityBest &&
                capacityBest.hash !== baseline.hash && capacityBest.storage.directReclaimBytes >= capacityMinimumDirectBytes &&
                capacityBest.storage.directReclaimBytes >= baseline.storage.directReclaimBytes * cc.minImprovementFactor);
            const capacitySummary = { enabled: cc.enabled, active: capacityActive, selected: capacitySelected,
                trendReady: effectiveTrendReady, criticalSeconds: state.criticalCapacitySeconds,
                secondsToSafetyFloor: capacitySecondsToFloor, safetyFloorGiB: cc.safetyFloorGiB,
                maxSafeCompletedDirectEstimateGiB: capacitySafeDirectBytes / GiB,
                consumptionPerSlotGiB: consumptionPerSlotBytes / GiB, qualified: capacityQualified,
                baselineHash: baseline ? baseline.hash : null,
                baselineDirectEstimateGiB: baseline ? baseline.storage.directReclaimBytes / GiB : null,
                pending: capacityPending, note: 'estimated release, not physical credit; critical-only bounded risk upgrade' };
            if (capacitySelected) {
                capacityBest.criticalCapacityReclaim = { ...capacitySummary, lowUploadSeconds: cc.lowUploadSeconds,
                    maxRecentUploadKiB: cc.maxRecentUploadKiB, originalRiskRank: capacityBest.emergency.rank };
                const stats = state.stats.get(capacityBest.hash);
                Object.defineProperty(capacityBest, 'criticalCapacityGuard', { value: { stats,
                    requiredSeconds: cc.lowUploadSeconds, maxUploadBps: cc.maxRecentUploadKiB * 1024,
                    criticalBytes: config.disk.criticalGiB * GiB,
                    remainingBytes: Math.max(0, capacityBest.guardIdentity.size - capacityBest.guardIdentity.completed),
                    finishBytes: Math.max(config.blackCar.finishGraceGiB, config.bandwidthCompetition.finishGraceGiB) * GiB,
                    finishSeconds: Math.max(config.blackCar.finishGraceSeconds, config.bandwidthCompetition.finishGraceSeconds) } });
                shortlist[0] = capacityBest;
            }
            const insufficientRecoveryDirect = Boolean(config.recoveryGroupFallback.enabled &&
                config.recoveryGroupFallback.allowInsufficientDirect && recoveryLargeActive && effectiveTrendReady &&
                baseline && baseline.priority === 2 && baseline.complete && maxSafeCompletedDirectBytes > 0 &&
                maxSafeCompletedDirectBytes < consumptionPerSlotBytes);
            const recoveryGroupFallbackActive = config.recoveryGroupFallback.enabled && recoveryLargeActive &&
                Boolean(baseline && baseline.priority === 2 &&
                    ((baseline.storage.directReclaimBytes === 0 && !bestPlannedDirect) || finishingRecoveryGroup || insufficientRecoveryDirect));
            const effectiveRecoveryDirectPriority = recoveryLargeActive && !recoveryGroupFallbackActive;
            const planningSummary = { enabled: planner.enabled, active: planningActive, changed: false,
                baselineHash: baseline ? baseline.hash : null, eligibleGroups: 0, blockedGroups: {},
                activePlanId: state.activeGroup ? state.activeGroup.id : null, cancellation: null,
                ...(config.groupPhaseGuard.enabled ? { phaseGuard: { deferredGroups: 0, examples: [] } } : {}) };
            const cancelGroup = reason => {
                if (!state.activeGroup) return;
                planningSummary.cancellation = reason;
                planningSummary.cancellationPlanId = recordGroupCancellation(reason);
            };
            if (state.activeGroup) {
                const plan = state.activeGroup, members = storageGroups.get(plan.key);
                if (!members || members.size === 0) {
                    if (maindata.torrents.some(t => t && plan.identities.has(t.hash))) cancelGroup('membership-changed');
                    else { state.window.groupPlanCompletions++; state.activeGroup = null; }
                } else if (effectiveRecoveryDirectPriority) cancelGroup('effective-recovery-priority');
                else if (!groupConfig.enabled || !state.spacePressure || critical || !continuous ||
                    interval > pc.maxEvidenceGapSeconds || !validSpace || now > plan.until)
                    cancelGroup(!state.spacePressure ? 'pressure-ended' : critical ? 'critical' : now > plan.until ? 'expired' : 'evidence-reset');
                else if ([...members].some(hash => !plan.identities.has(hash))) cancelGroup('membership-changed');
                else if (!planGroups.has(plan.key) || planGroups.get(plan.key).length !== members.size ||
                    planGroups.get(plan.key).some(o => o.candidate.guardIdentity.addedTime !== plan.identities.get(o.candidate.hash)))
                    cancelGroup('member-ineligible');
            }
            const startDirectUseful = startWindow && phaseDirectBest ? Math.min(phaseDirectBest.storage.directReclaimBytes, targetBytes) : 0;
            const startDirectCost = startWindow && phaseDirectBest ? phaseDirectBest.planOption.cost : null;
            const startSummary = startAdmission.enabled ? { enabled: true, checked: false, changed: false,
                deferredGroups: 0, examples: [], originalGroupHash: null, selectedHash: null,
                note: 'new groups only; opportunity-cost dominance, not a cancellation/success or physical credit' } : null;
            const groupOptions = [];
            if (groupConfig.enabled && !critical && !effectiveRecoveryDirectPriority && state.spacePressure) for (const [groupKey, options] of planGroups) {
                const members = storageGroups.get(groupKey), continuing = Boolean(state.activeGroup && state.activeGroup.key === groupKey);
                if ((!planningActive && !continuing) || (!continuing && (members.size < 2 || smallPlanning))) continue;
                let blocked = options.length !== members.size ? 'member-ineligible' : null;
                const totalUpload = options.reduce((sum, o) => sum + o.rankingUpload, 0);
                if (totalUpload >= config.benefit.lowUploadKiB * 1024) blocked = blocked || 'group-upload';
                const delay = Math.max(0, now - sampleTime) + cooldownRemaining +
                    Math.max(0, members.size - 1) * cadence + pc.executionDelaySeconds;
                // 缺乏新鲜连续的写盘趋势不能主动开始组；持平证据也必须预热，不用下载字节冒充写盘。
                const trendReady = state.spaceTrend && state.spaceTrend.intervals >= pc.minIntervals &&
                    continuous && interval <= pc.maxEvidenceGapSeconds && now - sampleTime <= config.executionGuard.maxSnapshotAgeSeconds;
                const freeAtRelease = trendReady ? free - state.spaceTrend.rate * delay : null;
                if (!continuing && (!trendReady || freeAtRelease < (config.disk.criticalGiB + groupConfig.safetyHeadroomGiB) * GiB))
                    blocked = blocked || 'release-headroom';
                if (delay > groupConfig.maxPlanSeconds || (continuing && now + delay > state.activeGroup.until)) blocked = blocked || 'release-deadline';
                // 继续多步计划仍需安全余量；最后一个可立即回收的成员不依赖过期趋势预测。
                if (continuing && members.size > 1 && (!trendReady || freeAtRelease < (config.disk.criticalGiB + groupConfig.safetyHeadroomGiB) * GiB))
                    blocked = blocked || 'release-headroom';
                if (blocked) {
                    planningSummary.blockedGroups[blocked] = (planningSummary.blockedGroups[blocked] || 0) + 1;
                    if (continuing) cancelGroup(blocked);
                    continue;
                }
                const eventual = Math.min(...options.map(o => o.candidate.reclaimBytes));
                // 只看当时已知的合格直接能力；不猜未来新任务，不禁止继续/取消，也不一刀切 pressure+delay>=120。
                const phaseDue = config.recoveryLargeReclaim.minPressureSeconds - state.spacePressureSeconds;
                const nextSlot = cooldownRemaining + Math.max(pc.actionIntervalSeconds, cadence);
                const directSufficient = phaseDirectBest &&
                    phaseDirectBest.storage.directReclaimBytes >= consumptionPerSlotBytes;
                const phaseConflict = config.groupPhaseGuard.enabled && !continuing && !recoveryLargeActive &&
                    !state.reclaimEpisode && effectiveTrendReady && consumptionPerSlotBytes > 0 && directSufficient &&
                    targetBytes >= config.recoveryLargeReclaim.minTargetGiB * GiB && phaseDue > 0 && phaseDue <= nextSlot &&
                    (members.size > 2 || Math.min(phaseDirectBest.storage.directReclaimBytes, targetBytes) > Math.min(eventual, targetBytes));
                if (phaseConflict) {
                    planningSummary.blockedGroups['recovery-phase-conflict'] = (planningSummary.blockedGroups['recovery-phase-conflict'] ?? 0) + 1;
                    planningSummary.phaseGuard.deferredGroups++;
                    if (planningSummary.phaseGuard.examples.length < config.logging.maxCandidates)
                        planningSummary.phaseGuard.examples.push({ pressureSeconds: state.spacePressureSeconds,
                            nextSlotSeconds: nextSlot, phaseDueSeconds: phaseDue, members: members.size,
                            eventualReclaimGiB: eventual / GiB, directHash: phaseDirectBest.hash,
                            directEstimateGiB: phaseDirectBest.storage.directReclaimBytes / GiB });
                    continue;
                }
                planningSummary.eligibleGroups++;
                const benefit = options.reduce((sum, o) => sum + Math.max(0, o.candidate.futureBenefitBytes), 0);
                const cost = (benefit + members.size * planner.actionCostMiB * MiB +
                    Math.max(0, eventual - targetBytes) / GiB * planner.overshootCostMiBPerGiB * MiB) / Math.max(1, Math.min(eventual, targetBytes));
                // v20 只用当时已合格、当前/历史均无显著贡献的完成直接目标；旧原型不参与新判断。
                // 首次动作是0直接回收；若下一动作就切换恢复排序，显式计入至多一次空转动作成本。
                let startDeferred = false;
                if (startWindow && !continuing) {
                    startSummary.checked = true;
                    const groupUseful = Math.min(eventual, targetBytes);
                    const exposedGroupCost = cost + planner.actionCostMiB * MiB / Math.max(1, groupUseful);
                    startDeferred = Boolean(phaseDirectBest && groupUseful > 0 &&
                        startDirectUseful >= consumptionPerSlotBytes &&
                        startDirectUseful >= groupUseful * startAdmission.minDirectImprovementFactor &&
                        startDirectCost < exposedGroupCost * (1 - planner.minImprovementFraction));
                    if (startDeferred) {
                        planningSummary.eligibleGroups--;
                        startSummary.deferredGroups++;
                        planningSummary.blockedGroups['group-start-dominated'] = (planningSummary.blockedGroups['group-start-dominated'] ?? 0) + 1;
                        if (startSummary.examples.length < config.logging.maxCandidates) startSummary.examples.push({
                            pressureSeconds: state.spacePressureSeconds, phaseDueSeconds: startPhaseDue,
                            nextSlotSeconds: startNextSlot, members: members.size,
                            memberHashes: options.map(o => o.candidate.hash).sort(), eventualReclaimGiB: eventual / GiB,
                            groupUsefulGiB: groupUseful / GiB, groupCost: cost, exposedGroupCost,
                            directHash: phaseDirectBest.hash, directUsefulGiB: startDirectUseful, directCost: startDirectCost,
                            directFutureBenefitMiB: phaseDirectBest.futureBenefitBytes / MiB,
                            consumptionPerSlotGiB: consumptionPerSlotBytes / GiB });
                    }
                }
                // 成员顺序确定，禁止把全组体积计入此次直接回收或一次发放多个成员。
                const selected = options.reduce((a, b) => compare(a.candidate, b.candidate) <= 0 ? a : b).candidate;
                groupOptions.push({ candidate: selected, risk: 0, cost, continuing, key: groupKey, options,
                    eventual, benefit, delay, freeAtRelease, ...(startAdmission.enabled ? { startDeferred } : {}) });
            }
            // 默认保持 capped-useful；v14 只允许通过原资格/预测/改善门槛的冷组替代低效直接目标。
            if (baseline && baseline.priority === 2 && !critical && !effectiveRecoveryDirectPriority && (planningActive || state.activeGroup)) {
                let choice = baseline.planOption;
                if (choice && bestPlannedDirect && bestPlannedDirect.risk <= choice.risk &&
                    bestPlannedDirect.cost < choice.cost * (1 - planner.minImprovementFraction)) choice = bestPlannedDirect;
                // 先确定全局最佳组再应用一次改善门槛，避免 Map 遍历顺序影响选择。
                let bestGroup = null, originalGroup = null;
                const preferGroup = (a, b) => !b || (a.continuing && !b.continuing) ||
                    (a.continuing === b.continuing && (a.cost < b.cost ||
                        (a.cost === b.cost && compare(a.candidate, b.candidate) < 0)));
                for (const option of groupOptions) {
                    if (startAdmission.enabled && preferGroup(option, originalGroup)) originalGroup = option;
                    if (!option.startDeferred && preferGroup(option, bestGroup)) bestGroup = option;
                }
                if (startSummary && originalGroup && originalGroup.startDeferred &&
                    choice && originalGroup.risk <= choice.risk && originalGroup.cost < choice.cost * (1 - planner.minImprovementFraction)) {
                    startSummary.changed = true;
                    startSummary.originalGroupHash = originalGroup.candidate.hash;
                }
                if (bestGroup && (bestGroup.continuing || (choice && bestGroup.risk <= choice.risk &&
                    bestGroup.cost < choice.cost * (1 - planner.minImprovementFraction)))) choice = bestGroup;
                // v14 没有安全且成本显著更优的组时不重排直接候选、不改变原基线。
                if (choice && (!insufficientRecoveryDirect || choice.options)) {
                    const selected = choice.candidate;
                    if (choice.options) {
                        const plan = choice.continuing ? state.activeGroup : {
                            id: [state.runtimeId, state.generation, selected.hash].join(':'), key: choice.key,
                            until: now + groupConfig.maxPlanSeconds,
                            identities: new Map(choice.options.map(o => [o.candidate.hash, o.candidate.guardIdentity.addedTime])) };
                        selected.groupReclaim = { planId: plan.id, continuing: choice.continuing, memberHashes: choice.options.map(o => o.candidate.hash),
                            stepsToSpace: choice.options.length, eventualReclaimGiB: choice.eventual / GiB,
                            totalFutureBenefitGiB: choice.benefit / GiB,
                            estimatedDelaySeconds: choice.delay, projectedFreeAtReleaseGiB: choice.freeAtRelease === null ? null : choice.freeAtRelease / GiB,
                            expiresAt: plan.until };
                        Object.defineProperty(selected, 'groupGuard', { value: { plan, expiresAt: plan.until,
                            maxUploadBps: config.benefit.lowUploadKiB * 1024, members: choice.options.map(o => ({
                                hash: o.candidate.hash, identity: o.candidate.guardIdentity, rankingUploadBps: o.rankingUpload })) } });
                    }
                    selected.reclaimPlanning = { costPerUsefulByte: Number.isFinite(choice.cost) ? choice.cost : null,
                        riskRank: choice.risk, actionCostMiB: planner.actionCostMiB, overshootCostMiBPerGiB: planner.overshootCostMiBPerGiB };
                    shortlist[0] = selected;
                    planningSummary.changed = selected.hash !== baseline.hash;
                }
            }
            if (startSummary && startSummary.changed) startSummary.selectedHash = shortlist[0] ? shortlist[0].hash : null;
            // 原普通/恢复/共享组决策先完成；尾段只替换已选的完成直接目标，绝不新开/取消/抢占组。
            const tailBaseline = shortlist[0];
            const tailBaselineCost = tailActive && tailBaseline && tailBaseline.priority === 2 && tailBaseline.complete &&
                tailBaseline.storage.known && tailBaseline.storage.deleteFilesPlanned === true && tailBaseline.storage.directReclaimBytes > 0
                ? tailCost(tailBaseline) : null;
            if (tailBaselineCost !== null && !state.activeGroup && !tailBaseline.groupReclaim) for (const option of tailDirectOptions) {
                const candidate = option.candidate;
                if (candidate.hash === tailBaseline.hash ||
                    candidate.storage.directReclaimBytes < tailBaseline.storage.directReclaimBytes * tail.minImprovementFactor) continue;
                if (!bestTailDirect || option.cost < bestTailDirect.cost ||
                    (option.cost === bestTailDirect.cost && (candidate.storage.directReclaimBytes < bestTailDirect.candidate.storage.directReclaimBytes ||
                        (candidate.storage.directReclaimBytes === bestTailDirect.candidate.storage.directReclaimBytes && candidate.hash < bestTailDirect.candidate.hash))))
                    bestTailDirect = option;
            }
            const tailSelected = Boolean(bestTailDirect && bestTailDirect.cost < tailBaselineCost * (1 - planner.minImprovementFraction));
            if (tailSelected) {
                const selected = bestTailDirect.candidate;
                selected.recoveryTailReclaim = { targetGiB: tailTargetBytes / GiB, maxDirectGiB: tailMaxDirectBytes / GiB,
                    baselineHash: tailBaseline.hash, baselineDirectGiB: tailBaseline.storage.directReclaimBytes / GiB,
                    baselineFutureBenefitBytes: tailBaseline.futureBenefitBytes, baselineCost: tailBaselineCost,
                    selectedCost: bestTailDirect.cost, trendUsed: tailTrendUsed };
                Object.defineProperty(selected, 'recoveryTailGuard', { value: { freeBytes: free, recoverBytes: recover } });
                shortlist[0] = selected;
            }
            const tailSummary = tail.enabled ? { enabled: true, active: tailActive, selected: tailSelected,
                pressureSeconds: state.spacePressureSeconds, deficitGiB: targetBytes / GiB, targetGiB: tailTargetBytes / GiB,
                minUsefulGiB: tail.minUsefulGiB, maxTargetGiB: tail.maxTargetGiB, maxOvershootGiB: tail.maxOvershootGiB,
                trendUsed: tailTrendUsed, horizonSeconds: tailHorizon, actionCadenceSeconds: Math.max(pc.actionIntervalSeconds, cadence),
                baselineHash: tailBaseline ? tailBaseline.hash : null, baselineCost: tailBaselineCost,
                bestDirectCost: bestTailDirect ? bestTailDirect.cost : null,
                note: 'bounded ordinary completed direct reranking; estimates not physical credit; groups unchanged' } : null;
            planningSummary.activePlanId = state.activeGroup ? state.activeGroup.id : null;
            for (const [hash, s] of state.stats) if (s.seen !== state.generation) state.stats.delete(hash);
            if (stallStore) for (const hash of stallStore.tasks.keys()) {
                const s = state.stats.get(hash);
                if (!s || s.seen !== state.generation) stallStore.tasks.delete(hash);
            }
            for (const [hash, pending] of state.pendingSpace)
                if (!state.stats.has(hash) || now - pending.at >= config.executionGuard.pendingSeconds) state.pendingSpace.delete(hash);
            let reclaim = 0;
            let logicalReclaim = 0;
            const decision = [];
            for (const candidate of shortlist) {
                if (state.spacePressure && reclaim >= targetBytes) break;
                decision.push(candidate);
                reclaim += candidate.storage.directReclaimBytes;
                logicalReclaim += candidate.reclaimBytes;
            }
            // 只在原资源链没有动作时考虑库存；不改变空间/共享组排序、取消或回收反馈时序。
            let inventorySummary;
            if (inventoryStore) {
                const countedCompleted = inventoryCounted;
                if (inventoryEvaluate) for (const t of maindata.torrents) {
                    if (!t || typeof t.hash !== 'string' || !t.hash || countedCompleted.has(t.hash) || t.progress !== 1) continue;
                    countedCompleted.add(t.hash); completedCount++;
                    const category = typeof t.category === 'string' ? t.category : '';
                    let host = typeof t.tracker === 'string' ? t.tracker.toLowerCase() : '';
                    if (host.includes('://')) { try { host = new URL(host).hostname; } catch (_) { host = ''; } }
                    if (!inventoryExcluded(category, host)) managedCompleted++;
                }
                if (inventoryEvaluate) for (const hash of inventoryStore.tasks.keys())
                    if (!inventorySeen.has(hash)) {
                        recordInventoryTaskReset(inventoryStore, 'removed-or-untracked', inventoryStore.tasks.get(hash));
                        inventoryStore.tasks.delete(hash);
                    }
                for (const [hash, at] of inventoryStore.pending)
                    if (!state.stats.has(hash) || now - at >= config.executionGuard.pendingSeconds) inventoryStore.pending.delete(hash);
                if (inventoryEvaluate) {
                    inventoryStore.lastStock = { completedCount, managedCompleted };
                    if (managedCompleted >= inv.maxCompleted) inventoryStore.active = true;
                    else if (managedCompleted <= inv.resumeCompleted) inventoryStore.active = false;
                }
                const qualified = inventoryOptions.filter(o => o.qualified);
                // 没有合格库存目标时，同伴选择的结果不会被使用；仍完整汇总每个任务的证据进度。
                // 有资格时照常保留原组同伴排序，受保护/活跃的非候选同伴不能漏算。
                const keepers = new Map();
                const keepOrder = (a, b) => Number(a.qualified) - Number(b.qualified) ||
                    (inv.lowActivity.enabled ? (b.activityEvidence ? b.activityEvidence.uploadedBytes / b.requiredQuietSeconds : 0) -
                        (a.activityEvidence ? a.activityEvidence.uploadedBytes / a.requiredQuietSeconds : 0) : 0) ||
                    (a.record ? a.record.quietSeconds : 0) - (b.record ? b.record.quietSeconds : 0) ||
                    (a.t.hash < b.t.hash ? 1 : a.t.hash > b.t.hash ? -1 : 0);
                const progress = inventoryEvaluate ? { longestQuietSeconds: 0, minimumRemainingQuietSeconds: null,
                    evidenceRecords: 0, quietBuckets: { zero: 0, lt6h: 0, h6to12: 0, h12to24: 0, h24plus: 0 },
                    ...(inv.lowActivity.enabled ? { longestLowContributionSeconds: 0, minimumRemainingLowContributionSeconds: null } : {}),
                    blocked: { minimumSeed: 0, quietEvidence: 0, protectionOrHistory: 0, activeUpload: 0,
                        ...(inv.lowActivity.enabled ? { lowContributionCoverage: 0, transferBudgetOrRate: 0 } : {}) } } : inventoryStore.lastProgress;
                for (const o of inventoryOptions) {
                    if (qualified.length > 0 && o.groupKey !== undefined && (!keepers.has(o.groupKey) || keepOrder(o, keepers.get(o.groupKey)) < 0))
                        keepers.set(o.groupKey, o);
                    if (o.record && progress) {
                        const quiet = o.record.quietSeconds, remaining = Math.max(0, o.requiredQuietSeconds - quiet);
                        progress.evidenceRecords++;
                        progress.longestQuietSeconds = Math.max(progress.longestQuietSeconds, quiet);
                        progress.minimumRemainingQuietSeconds = progress.minimumRemainingQuietSeconds === null ? remaining :
                            Math.min(progress.minimumRemainingQuietSeconds, remaining);
                        progress.quietBuckets[quiet === 0 ? 'zero' : quiet < 21600 ? 'lt6h' : quiet < 43200 ? 'h6to12' :
                            quiet < 86400 ? 'h12to24' : 'h24plus']++;
                        const seed = nonnegative(o.record.reportedSeed) ? o.record.reportedSeed : o.record.seedSeconds;
                        if (inv.lowActivity.enabled && o.activityEvidence) {
                            const coverage = o.activityEvidence.coverageSeconds;
                            const left = Math.max(0, o.requiredQuietSeconds - coverage);
                            progress.longestLowContributionSeconds = Math.max(progress.longestLowContributionSeconds, coverage);
                            progress.minimumRemainingLowContributionSeconds = progress.minimumRemainingLowContributionSeconds === null ? left :
                                Math.min(progress.minimumRemainingLowContributionSeconds, left);
                            progress.blocked.lowContributionCoverage += left > 0 ? 1 : 0;
                            progress.blocked.transferBudgetOrRate += coverage >= o.requiredQuietSeconds && !inventoryActivityAllowed(o.activityEvidence,
                                o.t.uploaded, o.t.downloaded, o.t.uploadSpeed, o.t.downloadSpeed, inv.lowActivity) ? 1 : 0;
                        }
                        progress.blocked.minimumSeed += o.seedAge < o.minSeedSeconds || seed < o.minSeedSeconds ? 1 : 0;
                        progress.blocked.quietEvidence += remaining > 0 ? 1 : 0;
                        progress.blocked.protectionOrHistory += o.hardProtected || !o.mature ? 1 : 0;
                        progress.blocked.activeUpload += o.active ? 1 : 0;
                    }
                }
                if (inventoryEvaluate) inventoryStore.lastProgress = progress;
                const storageEligible = o => o.storage.known &&
                    (!inv.sharedOnly || (o.storage.sharedPeers > 0 && keepers.get(o.groupKey) && keepers.get(o.groupKey) !== o)) &&
                    (o.storage.sharedPeers === 0 || (keepers.get(o.groupKey) && keepers.get(o.groupKey) !== o)) &&
                    (!inv.oldSeedMode || MODE === 'observe' || o.groupKey !== undefined);
                const options = qualified.filter(storageEligible);
                // 数量目标不以体积排序：静默超额每6h一档；同档优先安全去重，再比较静默/完成种龄。
                const coldBand = o => Math.floor(Math.max(0, o.evidenceSeconds - o.requiredQuietSeconds) / 21600);
                options.sort((a, b) => (inv.lowActivity.enabled ?
                    a.activityEvidence.uploadedBytes / a.requiredQuietSeconds - b.activityEvidence.uploadedBytes / b.requiredQuietSeconds ||
                    a.activityEvidence.recentUploadedBytes - b.activityEvidence.recentUploadedBytes : 0) ||
                    (inv.oldSeedMode ? coldBand(b) - coldBand(a) : 0) ||
                    Number(a.storage.sharedPeers === 0) - Number(b.storage.sharedPeers === 0) ||
                    b.record.quietSeconds - a.record.quietSeconds || b.seedAge - a.seedAge ||
                    (a.t.hash < b.t.hash ? -1 : a.t.hash > b.t.hash ? 1 : 0));
                // 库存仍须达到原恢复水位；即使 build 重建丢失空间锁存，也不能抢在救场结束前发放。
                const freeFloorBytes = recover;
                // 老种模式不要求全局空闲；真实资源动作/空间锁存/IO/待确认仍无条件优先。
                const inventoryIOClear = !inv.oldSeedMode || (nonnegative(read) && nonnegative(write) &&
                    queue < ioQueueThreshold && Math.max(read, write) < config.io.overloadPercent);
                const resourceClear = pressureFresh && validSpace && free >= freeFloorBytes && ioKnown && !ioHigh && inventoryIOClear &&
                    !state.spacePressure && !ioPressure && (inv.oldSeedMode ? nonnegative(maindata.downloadSpeed) &&
                        nonnegative(maindata.uploadSpeed) : !bandwidthPressure && downloadUtilization < bw.enterUtilization) &&
                    !state.activeGroup && state.pendingSpace.size === 0 && inventoryStore.pending.size === 0 && decision.length === 0;
                const budgetReady = now >= inventoryStore.lastIssuedAt && now - inventoryStore.lastIssuedAt >= inv.intervalSeconds &&
                    inventoryStore.issuedAt.length < inv.maxPerDay;
                if (inventoryEvaluate) inventoryStore.lastCounts = { qualified: qualified.length, eligible: options.length,
                    eligibleUnique: options.filter(o => o.storage.sharedPeers === 0).length,
                    eligibleShared: options.filter(o => o.storage.sharedPeers > 0).length };
                const lastCounts = inventoryStore.lastCounts || { qualified: 0, eligible: 0, eligibleUnique: 0, eligibleShared: 0 };
                const selected = inventoryEvaluate && inventoryStore.active && resourceClear && budgetReady && options.length > 0;
                const stockKnown = pressureFresh && Boolean(inventoryStore.lastStock);
                inventorySummary = { enabled: true, active: inventoryStore.active, stockKnown,
                    completedCount: stockKnown ? completedCount : null, managedCompleted: stockKnown ? managedCompleted : null,
                    policy: inv.oldSeedMode ? 'count-old-low-value' : 'shared-cold-inventory',
                    evidenceMode: inv.lowActivity.enabled ? 'bounded-transfer-v1' : 'strict-zero-transfer',
                    ...(inv.lowActivity.enabled ? { lowActivity: { ...inv.lowActivity }, bucketSeconds: { long: 3600, recent: 300 } } : {}),
                    maxCompleted: inv.maxCompleted, resumeCompleted: inv.resumeCompleted, minSeedSeconds: inventoryMinSeedSeconds,
                    baseMinSeedSeconds: inv.minSeedSeconds, oldSeedMode: inv.oldSeedMode, oldSeedSeconds: inv.oldSeedSeconds,
                    excludedCompleted: stockKnown ? completedCount - managedCompleted : null,
                    overLimit: stockKnown ? Math.max(0, managedCompleted - inv.maxCompleted) : null,
                    remainingToResume: stockKnown && inventoryStore.active ? Math.max(0, managedCompleted - inv.resumeCompleted) : 0,
                    tracked: inventoryStore.tasks.size, qualified: stockKnown ? lastCounts.qualified : null,
                    eligible: stockKnown ? lastCounts.eligible : null,
                    eligibleUnique: stockKnown ? lastCounts.eligibleUnique : null, eligibleShared: stockKnown ? lastCounts.eligibleShared : null,
                    evidenceStatus: stockKnown ? 'fresh-or-cached' : 'invalid', progress: stockKnown ? progress : null,
                    diagnostics: { ...inventoryDiagnostics(inventoryStore),
                        globalResetReasons: { ...inventoryStore.diagnostics.globalResetReasons },
                        taskQuietResetReasons: { ...inventoryStore.diagnostics.taskQuietResetReasons } },
                    blockers: { storageOrCompanion: stockKnown ? lastCounts.qualified - lastCounts.eligible : null,
                        noCompanion: stockKnown ? lastCounts.qualified - lastCounts.eligible : null,
                        resourcePriority: stockKnown && !resourceClear ? lastCounts.eligible : 0,
                        budgetOrPending: stockKnown && !budgetReady ? lastCounts.eligible : 0 },
                    evaluated: inventoryEvaluate, evidenceSampleTime: inventoryStore.lastEvaluationAt,
                    evidenceIntervalSeconds: inventoryEvidenceInterval,
                    maxEvidenceGapSeconds: inv.maxEvidenceGapSeconds,
                    evidenceHeadroomSeconds: inv.maxEvidenceGapSeconds - inventoryEvidenceInterval,
                    selected, resourceClear, budgetReady, issuedLast24h: inventoryStore.issuedAt.length,
                    intervalSeconds: inv.intervalSeconds, maxPerDay: inv.maxPerDay, sharedOnly: inv.sharedOnly,
                    note: (inv.lowActivity.enabled ? 'fresh bounded actual-counter windows; conservative bucket edges; ' : 'strict fresh zero-counter evidence; ') +
                        'selections/true budgets are not successful deletions' };
                if (selected) {
                    const o = options[0], t = o.t;
                    const metadata = { policy: inventorySummary.policy, minSeedSeconds: o.minSeedSeconds,
                        seedAgeSeconds: o.seedAge, quietSeconds: o.record.quietSeconds,
                        ...(inv.lowActivity.enabled ? { evidenceMode: 'bounded-transfer-v1',
                            lowContributionSeconds: o.evidenceSeconds, trafficEvidence: { ...o.activityEvidence } } : {}),
                        requiredQuietSeconds: o.requiredQuietSeconds, historicalUploadOverSize: t.uploaded / t.size,
                        seedingSeconds: nonnegative(o.record.reportedSeed) ? o.record.reportedSeed : o.record.seedSeconds,
                        companionHash: o.storage.sharedPeers > 0 ? keepers.get(o.groupKey).t.hash : null };
                    const candidate = { hash: t.hash, reason: 'inventory-cold-completed', value: -o.evidenceSeconds,
                        reclaimBytes: o.storage.logicalReclaimBytes, storage: o.storage, shortUploadBps: o.shortUp,
                        longUploadBps: o.longUp, downloadBps: 0, futureBenefitBytes: o.futureBenefit, free: o.isFree,
                        complete: true, lowSeconds: 0, priority: 4, bandwidthReliefBps: 0, ioPressureSource,
                        blackCar: null, bandwidthCompetition: null, stalledCleanup: null, inventoryRetirement: metadata };
                    Object.defineProperty(candidate, 'guardIdentity', { value: {
                        addedTime: t.addedTime, size: t.size, name: t.name, category: t.category, tracker: t.tracker,
                        savePath: t.savePath, state: t.state, progress: t.progress, completedTime: t.completedTime,
                        completed: t.completed, uploaded: t.uploaded, downloaded: t.downloaded } });
                    const peer = metadata.companionHash && keepers.get(o.groupKey).t;
                    Object.defineProperty(candidate, 'inventoryGuard', { value: { store: inventoryStore,
                        signature: inventoryStore.signature, record: o.record, config: inv, minSeedSeconds: o.minSeedSeconds,
                        freeFloorBytes, requiredQuietSeconds: o.requiredQuietSeconds, activityEvidence: o.activityEvidence,
                        companion: peer ? { hash: peer.hash, addedTime: peer.addedTime } : null, excludes, excludedTrackers,
                        maxDownloadBps: config.downloadMbps * 1000000 / 8 * bw.enterUtilization } });
                    decision.push(candidate); eligibleCount++;
                    reclaim += candidate.storage.directReclaimBytes; logicalReclaim += candidate.reclaimBytes;
                }
                state.window.inventoryQualifiedOccurrences += qualified.length;
                state.window.inventoryEligibleOccurrences += options.length;
                state.window.inventorySelections += selected ? 1 : 0;
            }
            state.decision = decision;
            state.observedUploaded += sampleUpload;
            state.observedPaidDownloaded += samplePaidDownload;
            const finished = highClock ? Number(highClock()) / 1e6 : perfClock ? perfClock.now() : Date.now();
            state.latest = {
                build: BUILD, mode: MODE, clientId: maindata.clientId, clientAlias: maindata.clientAlias,
                time: now, sampleTime, clock: stamp === null ? 'observed' : 'vertex',
                runtimeId: state.runtimeId, generation: state.generation, evaluations: state.evaluations, intervalSeconds: interval,
                torrents: maindata.torrents.length, tracked: state.stats.size, valid: validCount,
                mature: matureCount, hardProtected: protectedCount, eligible: eligibleCount,
                lowValueCount, lowValueBlockers,
                watchList: { downloading: watchDownloading, completed: watchCompleted },
                blackCarSuspects, blackCarQualifiedCount, blackCarEligibleCount, blackCarWatch,
                bandwidthLowReturnCount, bandwidthQualifiedCount, bandwidthEligibleCount, bandwidthWatch,
                bandwidthPressure, bandwidthPressureSeconds: state.bandwidthSeconds,
                lowReturnEvidence: { ...config.lowReturnEvidence, fastSeconds: config.blackCar.fastSustainedSeconds,
                    normalSeconds: config.blackCar.sustainedSeconds, unknownSeconds: config.blackCar.unknownSustainedSeconds,
                    bandwidthSeconds: config.bandwidthCompetition.lowReturnSeconds, highLoadSeconds: config.highLoadLowReturn.sustainedSeconds },
                ...(inventorySummary ? { inventoryRetirement: inventorySummary } : {}),
                ...(tailSummary ? { recoveryTailReclaim: tailSummary } : {}),
                ...(startSummary ? { groupStartAdmission: startSummary } : {}),
                ...(cc.enabled ? { criticalCapacityReclaim: capacitySummary } : {}),
                ...(config.criticalDownloadedReclaim.enabled ? { criticalDownloadedReclaim: {
                    enabled: true, active: criticalDownloadedActive, lowUploadMiB: config.benefit.activeUploadMiB,
                    selected: criticalDownloadedActive && decision.length > 0,
                    note: 'hard protections retained; recent upload rank then actual downloaded direct estimate, not physical credit' } } : {}),
                recoveryLargePriorityNote: recoveryLargeActive ? 'fresh qualified completed direct reclaim; ordinary protections retained' : null,
                criticalLargeReclaim: { enabled: config.criticalLargeReclaim.enabled, active: criticalLargeActive,
                    changed: criticalLargeActive && Boolean(legacyEmergencyBest && decision[0] && legacyEmergencyBest.hash !== decision[0].hash),
                    baselineHash: legacyEmergencyBest ? legacyEmergencyBest.hash : null },
                recoveryLargeReclaim: { enabled: config.recoveryLargeReclaim.enabled, active: recoveryLargeActive,
                    pressureSeconds: state.spacePressureSeconds, targetGiB: targetBytes / GiB,
                    changed: recoveryLargeActive && Boolean(legacyEmergencyBest && decision[0] && legacyEmergencyBest.hash !== decision[0].hash),
                    baselineHash: recoveryLargeActive && legacyEmergencyBest ? legacyEmergencyBest.hash : null },
                recoveryGroupFallback: { enabled: config.recoveryGroupFallback.enabled, active: recoveryGroupFallbackActive,
                    finishing: recoveryGroupFallbackActive && finishingRecoveryGroup,
                    selected: recoveryGroupFallbackActive && Boolean(decision[0] && decision[0].groupReclaim),
                    allowInsufficientDirect: config.recoveryGroupFallback.allowInsufficientDirect,
                    insufficientDirect: insufficientRecoveryDirect, trendReady: effectiveTrendReady,
                    maxSafeCompletedDirectEstimateGiB: maxSafeCompletedDirectBytes / GiB,
                    consumptionPerSlotGiB: consumptionPerSlotBytes / GiB,
                    actionCadenceSeconds: Math.max(pc.actionIntervalSeconds, cadence) },

                ...(config.slowPartial.enabled ? {slowPartial:{counts:slowCounts,longestObservedSeconds:slowLongest,
                    requiredSeconds:config.slowPartial.observedSeconds, ...(config.slowPartial.strictUploadWindows ? {
                        uploadMeanBelowKiB:config.slowPartial.uploadKiB, recentSeconds:config.slowPartial.recentSeconds } : {})}} : {}),
                stalledCleanup: { enabled: stallConfig.enabled, tracked: stallStore ? stallStore.tasks.size : 0,
                    qualified: stalledQualifiedCount, eligible: stalledEligibleCount, watch: stalledWatch },
                evaluationMs: Math.round((finished - started) * 1000) / 1000,
                freeGiB: validSpace ? free / GiB : null, triggerGiB: low / GiB, recoverGiB: recover / GiB,
                spacePressure: state.spacePressure, critical, targetGiB: targetBytes / GiB,
                reclaimGiB: reclaim / GiB, logicalReclaimGiB: logicalReclaim / GiB,
                sharedData: { enabled: config.sharedDataReclaim.enabled, known: storageKnown,
                    unknown: validCount - storageKnown, sharedTasks: sharedDataTasks,
                    selectedTorrentOnly: decision.filter(c => c.storage.deleteFilesPlanned === false).length },
                emergencyReclaim: { enabled: config.emergencyReclaim.enabled, active: emergencyRanking,
                    retainUntilRecovered: config.emergencyReclaim.retainUntilRecovered,
                    phase: critical && emergencyRanking ? 'critical' : recoveryRanking ? 'recovering' : precriticalHeld ? 'precritical-held' : precriticalRanking ? 'precritical' : 'inactive',
                    latched: state.reclaimEpisode,
                    targetPerSlotGiB: emergencyRanking ? emergencyTargetPerSlotBytes / GiB : null,
                    eligibleByTier: emergencyEligibleByTier },
                precriticalReclaim: { enabled: pc.enabled, active: Boolean(precriticalRanking),
                    evidenceIntervals: state.spaceTrend ? state.spaceTrend.intervals : 0,
                    diskConsumptionBps: state.spaceTrend ? state.spaceTrend.rate : 0,
                    horizonSeconds, projectedFreeGiB: projectedFree === null ? null : projectedFree / GiB },
                precriticalHold: { enabled: hold.enabled, active: Boolean(state.precriticalHoldState), held: precriticalHeld,
                    forecastActive: Boolean(precriticalForecast), exitReason: holdExitReason, state: state.precriticalHoldState },
                reclaimPlanning: planningSummary,
                executionGuard: { ...config.executionGuard, pendingSpaceTasks: state.pendingSpace.size,
                    ...(config.guardedDispatch ? { dispatchHeldTasks: dispatchHeldCount } : {}) },
                ioKnown, ioHigh, ioPressure, ioSeconds: state.ioSeconds,
                jointPressure, queueOnlyHigh, queueOnlyPressure, queueOnlySeconds: state.queueOnlySeconds,
                ioPressureSource,
                ioRaw: { queuedIO: nonnegative(queue) ? queue : null,
                    readOverloadPercent: nonnegative(read) ? read : null,
                    writeOverloadPercent: nonnegative(write) ? write : null },
                ioThresholds: { queuedIO: ioQueueThreshold, overloadPercent: config.io.overloadPercent,
                    sustainedSeconds: ioDuration, hddQueueOnlyEnabled: config.io.hddQueueOnlyEnabled,
                    hddQueueOnlyThreshold: config.io.hddQueueOnlyThreshold,
                    hddQueueOnlySeconds: config.io.hddQueueOnlySeconds,
                    maxEvidenceGapSeconds: config.io.maxEvidenceGapSeconds },
                dataAgeSeconds: Math.max(0, now - sampleTime),
                uploadBps: up, downloadBps: down,
                uploadUtilization: up / (config.uploadMbps * 1000000 / 8),
                downloadUtilization,
                sampleUploadBytes: sampleUpload, samplePaidDownloadBytes: samplePaidDownload,
                observedBufferBytes: state.observedUploaded - state.observedPaidDownloaded,
                candidateCount: decision.length,
                candidates: decision.slice(0, config.logging.maxCandidates)
            };
            const w = state.window;
            w.evaluations++;
            w.candidateEvaluations += decision.length > 0 ? 1 : 0;
            w.candidateOccurrences += decision.length;
            w.emergencyRankingEvaluations += emergencyRanking ? 1 : 0;
            w.recoveryRankingEvaluations += recoveryRanking ? 1 : 0;
            w.precriticalRankingEvaluations += precriticalRanking ? 1 : 0;
            w.precriticalHeldEvaluations += precriticalHeld ? 1 : 0;
            w.planningChangedEvaluations += planningSummary.changed ? 1 : 0;
            w.smallDeficitPlanningEvaluations += planningActive && smallPlanning ? 1 : 0;
            w.criticalLargeEvaluations += criticalLargeActive ? 1 : 0;
            w.criticalLargeChangedEvaluations += state.latest.criticalLargeReclaim.changed ? 1 : 0;
            w.criticalCapacityEvaluations += capacityActive ? 1 : 0;
            w.criticalCapacitySelections += capacitySelected ? 1 : 0;
            if (config.criticalDownloadedReclaim.enabled) {
                w.criticalDownloadedEvaluations += criticalDownloadedActive ? 1 : 0;
                w.criticalDownloadedSelections += criticalDownloadedActive && decision.length > 0 ? 1 : 0;
            }
            if (tail.enabled) {
                w.recoveryTailEvaluations += tailActive ? 1 : 0;
                w.recoveryTailSelections += tailSelected ? 1 : 0;
            }
            w.recoveryLargeEvaluations += recoveryLargeActive ? 1 : 0;
            w.recoveryLargeChangedEvaluations += state.latest.recoveryLargeReclaim.changed ? 1 : 0;
            w.recoveryGroupFallbackEvaluations += recoveryGroupFallbackActive ? 1 : 0;
            w.recoveryGroupFallbackSelections += state.latest.recoveryGroupFallback.selected ? 1 : 0;
            w.recoveryInsufficientDirectEvaluations += insufficientRecoveryDirect ? 1 : 0;
            w.recoveryInsufficientDirectSelections += insufficientRecoveryDirect && state.latest.recoveryGroupFallback.selected ? 1 : 0;
            w.stalledQualifiedOccurrences += stalledQualifiedCount;
            w.stalledEligibleOccurrences += stalledEligibleCount;
            w.groupPlanEvaluations += decision.some(c => c.groupReclaim) ? 1 : 0;
            w.groupPhaseDeferredEvaluations += planningSummary.phaseGuard && planningSummary.phaseGuard.deferredGroups > 0 ? 1 : 0;
            w.groupPhaseDeferredGroups += planningSummary.phaseGuard ? planningSummary.phaseGuard.deferredGroups : 0;
            if (startSummary) {
                w.groupStartCheckedEvaluations += startSummary.checked ? 1 : 0;
                w.groupStartDeferredGroups += startSummary.deferredGroups;
                w.groupStartChangedEvaluations += startSummary.changed ? 1 : 0;
            }
            w.sharedDataKnownOccurrences += storageKnown;
            w.sharedDataTaskOccurrences += sharedDataTasks;
            w.torrentOnlyCandidateOccurrences += state.latest.sharedData.selectedTorrentOnly;
            for (const candidate of decision) if (candidate.emergency) {
                const tier = candidate.emergency.tier;
                w.emergencyCandidateTiers[tier] = (w.emergencyCandidateTiers[tier] ?? 0) + 1;
            }
            w.spacePressureEvaluations += state.spacePressure ? 1 : 0;
            w.ioHighEvaluations += ioHigh ? 1 : 0;
            w.ioPressureEvaluations += ioPressure ? 1 : 0;
            w.queueOnlyHighEvaluations += queueOnlyHigh ? 1 : 0;
            w.queueOnlyPressureEvaluations += queueOnlyPressure ? 1 : 0;
            w.jointPressureEvaluations += jointPressure ? 1 : 0;
            w.lowValueOccurrences += lowValueCount;
            w.blackCarSuspectOccurrences += blackCarSuspects;
            w.blackCarQualifiedOccurrences += blackCarQualifiedCount;
            w.blackCarEligibleOccurrences += blackCarEligibleCount;
            w.bandwidthPressureEvaluations += bandwidthPressure ? 1 : 0;
            w.bandwidthLowReturnOccurrences += bandwidthLowReturnCount;
            w.bandwidthQualifiedOccurrences += bandwidthQualifiedCount;
            w.bandwidthEligibleOccurrences += bandwidthEligibleCount;
            for (const item of bandwidthWatch) {
                if (w.bandwidthExamples.length < config.logging.maxCandidates &&
                    !w.bandwidthExamples.some(x => x.hash === item.hash)) w.bandwidthExamples.push({ ...item, observedAt: now });
            }
            for (const item of blackCarWatch) {
                if (w.blackCarExamples.length < config.logging.maxCandidates &&
                    !w.blackCarExamples.some(x => x.hash === item.hash)) w.blackCarExamples.push({ ...item, observedAt: now });
            }
            for (const [blocker, count] of Object.entries(lowValueBlockers))
                w.lowValueBlockers[blocker] = (w.lowValueBlockers[blocker] ?? 0) + count;
            for (const item of [...watchDownloading, ...watchCompleted]) {
                if (item.assessment === 'low-value' && w.lowValueExamples.length < config.logging.maxCandidates &&
                    !w.lowValueExamples.some(x => x.hash === item.hash)) w.lowValueExamples.push({ ...item, observedAt: now });
            }
            w.ioUnknownEvaluations += ioKnown ? 0 : 1;
            w.evaluationMsTotal += state.latest.evaluationMs;
            w.evaluationMsMax = Math.max(w.evaluationMsMax, state.latest.evaluationMs);
            w.dataAgeSecondsMax = Math.max(w.dataAgeSecondsMax, state.latest.dataAgeSeconds);
            for (const [field, value] of [['queuedIOMax', queue], ['readOverloadPercentMax', read],
                ['writeOverloadPercentMax', write]]) {
                if (nonnegative(value)) w[field] = w[field] === null ? value : Math.max(w[field], value);
            }
            w.uploadedBytes += sampleUpload;
            w.paidDownloadedBytes += samplePaidDownload;
            for (const candidate of decision) {
                w.candidateReasons[candidate.reason] = (w.candidateReasons[candidate.reason] ?? 0) + 1;
                if (w.candidateExamples.length < config.logging.maxCandidates &&
                    !w.candidateExamples.some(x => x.hash === candidate.hash && x.reason === candidate.reason)) {
                    w.candidateExamples.push({ ...candidate, observedAt: now });
                }
            }
            writeLog(state.latest);
        }

        let allowed = empty();
        if (MODE === 'delete' && state.issuedGeneration !== state.generation && state.decision.length &&
            now - state.lastIssuedAt >= config.disk.cooldownSeconds) {
            allowed = new Set(state.decision.map(x => x.hash));
            if (!config.executionGuard.enabled) {
                state.issuedGeneration = state.generation;
                state.lastIssuedAt = now;
            }
        }
        return remember(allowed);
    } catch (error) {
        callPath = 'rejected';
        invalidateInventory('evaluation-error');
        state.spaceTrend = null;
        state.precriticalHoldState = null;
        recordGroupCancellation('evaluation-error');
        state.pendingSpace.clear();
        state.window.errorBatches++;
        state.snapshot = maindata.torrents;
        state.reclaimEpisode = false;
        state.batches.clear();
        state.validUntil = 0;
        state.decision = [];
        state.latest = { build: BUILD, clientId: maindata.clientId, clientAlias: maindata.clientAlias,
            time: now, runtimeId: state.runtimeId, mode: MODE, reason: 'error', severity: 'error',
            message: error.message, candidates: [] };
        if (now - state.lastErrorAt >= 60) {
            state.lastErrorAt = now;
            // 异常也携带尚未输出的周期统计，避免丢失周期中的候选。
            emitLog(state.latest);
        }
        return remember(empty());
    }
    } finally {
        // 固定 15 桶、O(1) 计数；快路径不构造配置、不扫描任务、不逐次输出日志。
        // 计时含本调用的复核、true 事件和摘要序列化，但不含此统计自身的微小开销。
        if (state && state.callTiming) {
            const elapsedMs = Math.max(0, (highClock ? Number(highClock()) / 1e6 :
                perfClock ? perfClock.now() : Date.now()) - callStarted);
            const timing = state.callTiming;
            timing.calls++;
            timing.totalMs += elapsedMs;
            timing.maxMs = Math.max(timing.maxMs, elapsedMs);
            timing[callPath === 'cache' ? 'cacheCalls' : callPath === 'evaluation' ? 'evaluationCalls' :
                callPath === 'reused' ? 'reusedCalls' : 'rejectedCalls']++;
            timing.trueReturns += returnedTrue ? 1 : 0;
            let bucket = 0;
            while (bucket < timing.boundsMs.length && elapsedMs > timing.boundsMs[bucket]) bucket++;
            timing.histogram[bucket]++;
        }
    }
};
