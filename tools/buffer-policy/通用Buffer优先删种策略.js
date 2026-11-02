// Vertex Buffer 优先策略 v4，监测格式 v10 兼容扩展：v14 新鲜趋势支持的低效直接回收共享组比较；返回事件 v1。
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
    function recordExecutionReturn(allowed) {
        if (!state.loggingEnabled || typeof logger === 'undefined') return;
        const output = typeof logger.info === 'function' ? logger.info : logger.sc;
        if (typeof output !== 'function') return;
        if (!allowed.reported) allowed.reported = new Set();
        if (allowed.reported.has(torrent.hash)) return;
        allowed.reported.add(torrent.hash);
        try {
            const eventTime = Date.now() / 1000;
            output.call(logger, 'BUFFER_POLICY_EVENT ' + JSON.stringify({
                eventVersion: 1, kind: 'delete-returned',
                eventId: [BUILD, maindata.clientId, maindata.ruleId, batch, torrent.hash, eventTime].join(':'),
                build: BUILD, mode: MODE, clientId: maindata.clientId, ruleId: maindata.ruleId,
                executionId: batch, time: eventTime, sampleTime: state.latest.sampleTime,
                runtimeId: state.runtimeId, generation: state.generation, freeGiB: state.latest.freeGiB,
                triggerGiB: state.latest.triggerGiB, recoverGiB: state.latest.recoverGiB,
                targetGiB: state.latest.targetGiB, emergencyReclaim: state.latest.emergencyReclaim,
                precriticalReclaim: state.latest.precriticalReclaim, precriticalHold: state.latest.precriticalHold,
                reclaimPlanning: state.latest.reclaimPlanning, criticalLargeReclaim: state.latest.criticalLargeReclaim,
                recoveryLargeReclaim: state.latest.recoveryLargeReclaim,
                recoveryGroupFallback: state.latest.recoveryGroupFallback,
                executionGuard: state.lastReturnGuard,
                candidate: state.decision.find(x => x.hash === torrent.hash)
            }));
        } catch (_) { /* 观测日志故障不改变已通过保护检查的返回结果。 */ }
    }

    // 仅对计划返回 true 的任务做 O(maxDelete) 复核；不查询 qB、不扫描全任务、不写逐种拒绝日志。
    function returnAllowed(allowed, valid = true) {
        if (MODE !== 'delete' || !valid || !allowed.has(torrent.hash)) return false;
        const guard = state.guardConfig;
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
            else if (age === null || age < 0 || runtime.lastMaindataSuccessTime <= 0) blocked = 'invalid-snapshot-time';
            else if (age > guard.maxSnapshotAgeSeconds) {
                // 陈旧 critical 只允许仍满足普通资格的完成目标，绝不延长紧急软保护绕过。
                degraded = critical && age <= guard.criticalMaxSnapshotAgeSeconds && candidate.complete === true &&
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
            if (!blocked && candidate.reason === 'stalled-zero-progress') {
                if (!['stalledDL', 'downloading', 'forcedDL'].includes(torrent.state) || torrent.progress !== 0 ||
                    torrent.completed !== 0 || torrent.uploaded !== 0 || torrent.downloaded !== 0 ||
                    torrent.uploadSpeed !== 0 || torrent.downloadSpeed !== 0) blocked = 'stalled-progress-recovered';
                else if (!Number.isFinite(maindata.freeSpaceOnDisk) ||
                    maindata.freeSpaceOnDisk < state.latest.triggerGiB * 1073741824 ||
                    state.latest.spacePressure || state.latest.ioPressure || state.latest.bandwidthPressure)
                    blocked = 'stalled-resource-priority';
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
                    if (!t || t.addedTime !== id.addedTime || t.name !== id.name || t.size !== id.size ||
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
            if (!allowed.reported || !allowed.reported.has(torrent.hash)) {
                state.window.guardPassedReturns++;
                state.window.guardDegradedCriticalReturns += degraded ? 1 : 0;
                if (space) state.pendingSpace.set(torrent.hash, { at, batch });
                if (groupGuard) {
                    state.activeGroup = groupGuard.plan;
                    state.window.groupPlanReturns++;
                }
                // 仅实际通过复核才消耗冷却；构建候选或拒绝不等于发出删除。
                state.issuedGeneration = state.generation;
                state.lastIssuedAt = at;
            }
        }
        returnedTrue = true;
        recordExecutionReturn(allowed);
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
        recoveryLargeReclaim: { enabled: false, minTargetGiB: 4, minPressureSeconds: 120 },
        recoveryGroupFallback: { enabled: false, allowInsufficientDirect: false }, // v14 单独开启：直接回收不足一个删除节奏的净消耗时比较安全冷组。
        // 新鲜区间计数取代低回报判断的 EMA；仅已确认低回报任务改用绝对上传保护，其他路径不变。
        lowReturnEvidence: { enabled: false, maxEvidenceGapSeconds: 60, materialUploadMiB: 8 },
        smallDeficitPlanning: { enabled: false }, // 小缺口仍比较直接回收成本，不开启新组计划。
        stalledCleanup: { enabled: false, minAgeSeconds: 86400, minObservedSeconds: 21600,
            maxEvidenceGapSeconds: 90, maxResumeGapSeconds: 900 },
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
            runtimeId: [BUILD, maindata.clientId, maindata.ruleId, now, batch].join(':'),
            guardConfig: { ...config.executionGuard, activeUploadBytes: config.benefit.activeUploadMiB * MiB,
                activeCapacityBytes: config.uploadMbps * 1000000 / 8 * config.benefit.activeCapacityFraction,
                activeUploadShare: config.benefit.activeUploadShare }, pendingSpace: new Map(),
            spaceTrend: null, precriticalHoldState: null, activeGroup: null,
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
        stalledQualifiedOccurrences: 0, stalledEligibleOccurrences: 0, smallDeficitPlanningEvaluations: 0,
        recoveryLargeEvaluations: 0, recoveryLargeChangedEvaluations: 0,
        recoveryGroupFallbackEvaluations: 0, recoveryGroupFallbackSelections: 0,
        recoveryInsufficientDirectEvaluations: 0, recoveryInsufficientDirectSelections: 0,
        lowReturnRecentQualifiedOccurrences: 0, lowReturnLegacyProtectionBypassed: 0, lowReturnMaterialUploadProtected: 0,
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
            ...Object.entries(config.lowReturnEvidence).filter(([k]) => k !== 'enabled').map(([, v]) => v),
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
                config.criticalLargeReclaim.enabled, config.smallDeficitPlanning.enabled, config.stalledCleanup.enabled,
                config.recoveryLargeReclaim.enabled, config.recoveryGroupFallback.enabled,
                config.recoveryGroupFallback.allowInsufficientDirect,
                config.lowReturnEvidence.enabled].every(x => typeof x === 'boolean') ||
            (config.recoveryGroupFallback.enabled && (!config.recoveryLargeReclaim.enabled ||
                !config.reclaimPlanning.enabled || !config.sharedGroupReclaim.enabled || !config.executionGuard.enabled)) ||
            (config.recoveryGroupFallback.enabled && config.recoveryGroupFallback.allowInsufficientDirect &&
                !config.precriticalReclaim.enabled) ||
            (config.recoveryLargeReclaim.enabled && (!config.emergencyReclaim.enabled || !config.executionGuard.enabled)) ||
            config.recoveryLargeReclaim.minTargetGiB < 1 || config.recoveryLargeReclaim.minPressureSeconds < 60 ||
            (config.lowReturnEvidence.enabled && !config.executionGuard.enabled) ||
            config.lowReturnEvidence.maxEvidenceGapSeconds <= 0 || config.lowReturnEvidence.maxEvidenceGapSeconds > 60 ||
            config.lowReturnEvidence.materialUploadMiB < config.benefit.activeUploadMiB ||
            config.lowReturnEvidence.materialUploadMiB > 100 ||
            (config.criticalLargeReclaim.enabled && (!config.emergencyReclaim.enabled || !config.executionGuard.enabled)) ||
            (config.smallDeficitPlanning.enabled && !config.reclaimPlanning.enabled) ||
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
            // 与 Client.deleteTorrent 的严格 name/size/savePath 比较一致；仅在内存保留路径。
            // 受保护/无效状态的其他任务也会阻止 Vertex 删文件，必须一起参与分组；重复 hash 不增计。
            const storageGroups = new Map();
            const storageKeys = new Map();
            if (config.sharedDataReclaim.enabled) for (const t of maindata.torrents) {
                if (!t || typeof t.hash !== 'string' || !t.hash || typeof t.name !== 'string' ||
                    !finite(t.size) || t.size <= 0 || typeof t.savePath !== 'string' || !t.savePath) continue;
                const groupKey = JSON.stringify([t.name, t.size, t.savePath]);
                if (!storageGroups.has(groupKey)) storageGroups.set(groupKey, new Set());
                storageGroups.get(groupKey).add(t.hash);
                storageKeys.set(t.hash, groupKey);
            }
            const planner = config.reclaimPlanning, groupConfig = config.sharedGroupReclaim;
            const smallPlanning = config.smallDeficitPlanning.enabled && targetBytes > 0 && targetBytes < planner.minTargetGiB * GiB;
            const planningActive = planner.enabled && state.spacePressure && !critical &&
                (targetBytes >= planner.minTargetGiB * GiB || smallPlanning);
            const criticalLargeActive = critical && config.criticalLargeReclaim.enabled;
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
            const planGroups = new Map();
            let bestPlannedDirect = null, maxSafeCompletedDirectBytes = 0;
            let storageKnown = 0;
            let sharedDataTasks = 0;
            const shortlist = [];
            const watchDownloading = [];
            const watchCompleted = [];
            const blackCarWatch = [];
            const bandwidthWatch = [];
            const stalledWatch = [];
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
            let eligibleCount = 0;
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
            const compareEmergency = (a, b) => !criticalLargeActive && !recoveryLargeActive ? compareEmergencyLegacy(a, b) :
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
                const isFree = category.toUpperCase().split(/[|,;\s]+/).some(token => freeTokens.has(token));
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

                let host = typeof t.tracker === 'string' ? t.tracker.toLowerCase() : '';
                if (host.includes('://')) {
                    try { host = new URL(host).hostname; } catch (_) { host = ''; }
                }
                const unsafeState = /checking|allocating|metaDL|error|missingFiles/i.test(t.state);
                const blockers = [];
                if (unsafeState) blockers.push('unsafe-state');
                if (!host) blockers.push('missing-tracker');
                if (excludes.some(x => category.toLowerCase().includes(x))) blockers.push('excluded-category');
                if (excludedTrackers.some(x => trackerMatches(host, x))) blockers.push('excluded-tracker');
                if (!complete && config.protection.skipCarLimits.some(x =>
                    trackerMatches(host, x.tracker.toLowerCase()) && t.progress >= x.limit)) blockers.push('skip-car-protection');
                if (complete && config.protection.respectCategoryRequirements) {
                    const required = category.match(/(?:^|\|)(\d+)\s*H(?:\|R(\d+(?:\.\d+)?))?(?=\||$)/i);
                    if (required) {
                        const timeMet = finite(t.completedTime) && t.completedTime > 0 &&
                            sampleTime - t.completedTime >= Number(required[1]) * 3600;
                        const ratioMet = required[2] !== undefined && t.uploaded / t.size >= Number(required[2]);
                        if (!timeMet && !ratioMet) blockers.push('category-requirement');
                    }
                }
                const hardProtected = blockers.length > 0;
                if (hardProtected) protectedCount++;
                let stallSeconds = 0;
                const zeroProgress = stallConfig.enabled && downloading && !hardProtected &&
                    !(config.protection.respectCategoryRequirements && /(?:^|\|)\d+\s*H(?=\||$)/i.test(category)) &&
                    t.progress === 0 && t.completed === 0 && t.uploaded === 0 && t.downloaded === 0 &&
                    t.uploadSpeed === 0 && t.downloadSpeed === 0;
                if (stallStore) {
                    if (!zeroProgress) stallStore.tasks.delete(t.hash);
                    else {
                        const fresh = stamp !== null && now >= sampleTime &&
                            now - sampleTime <= config.executionGuard.maxSnapshotAgeSeconds && runtime.status !== false;
                        let record = stallStore.tasks.get(t.hash);
                        const gap = record ? sampleTime - record.at : 0;
                        if (!record || record.added !== t.addedTime || record.size !== t.size || record.category !== category ||
                            record.tracker !== host || gap < 0 || gap > stallConfig.maxResumeGapSeconds) {
                            record = { added: t.addedTime, size: t.size, category, tracker: host, seconds: 0, at: sampleTime, fresh: false };
                            stallStore.tasks.set(t.hash, record);
                        } else if (fresh && record.fresh && gap > 0 && gap <= stallConfig.maxEvidenceGapSeconds)
                            record.seconds = Math.min(stallConfig.minObservedSeconds, record.seconds + gap);
                        record.at = sampleTime; record.fresh = fresh;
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
                if (blackReady) reason = 'competitive-black-car';
                else if (critical) reason = 'space-critical';
                else if (bandwidthReady) reason = 'bandwidth-low-return';
                else if (state.spacePressure) reason = critical ? 'space-critical' : 'space-low';
                else if (stalledReady) reason = 'stalled-zero-progress';
                else if (downloading && s.lowSeconds >= config.observation.lowBenefitSeconds) {
                    if (ioPressure && (weakUpload || poorIOReturn) && busyDownload) reason = 'io-low-benefit';
                    else if (paidLoss) reason = 'paid-negative-benefit';
                }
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
                    ioPressureSource, priority: reason === 'competitive-black-car' ? 0 : reason === 'bandwidth-low-return' ? 1 : reason === 'stalled-zero-progress' ? 3 : 2,
                    bandwidthReliefBps: reason === 'competitive-black-car' ? effectiveDown : reason === 'bandwidth-low-return' ? bandwidthDown : 0,
                    blackCar: blackInfo, bandwidthCompetition: bandwidthInfo, stalledCleanup: stalledInfo, lowReturnEvidence: returnEvidence };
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
                    if (criticalLargeActive && rank <= 1) Object.defineProperty(candidate, 'criticalLargeGuard', { value: true });
                    if (recoveryLargeActive && rank <= 1) Object.defineProperty(candidate, 'recoveryLargeGuard', { value: true });
                    if ((criticalLargeActive || recoveryLargeActive) && (!legacyEmergencyBest || compareEmergencyLegacy(candidate, legacyEmergencyBest) < 0))
                        legacyEmergencyBest = candidate;
                }
                // 仅对已通过全部普通资格的空间候选建成本选项，critical 仍走原应急链。
                if (planner.enabled && !critical && state.spacePressure && candidate.priority === 2) {
                    const rankingUpload = Math.max(uploadSpeed, conservativeUp);
                    const risk = complete ? (rankingUpload < config.benefit.lowUploadKiB * 1024 ? 0 : 1) : 2;
                    const useful = Math.min(storage.directReclaimBytes, targetBytes);
                    const cost = useful > 0 ? (Math.max(0, futureBenefit) + planner.actionCostMiB * MiB +
                        Math.max(0, storage.directReclaimBytes - targetBytes) / GiB * planner.overshootCostMiBPerGiB * MiB) / useful : Infinity;
                    const option = { candidate, risk, cost, rankingUpload };
                    // 只比较同一已合并的冷/安静完成安全档；不拿更高风险的未完成或软保护
                    // 大目标冒充当前安全直接回收能力，也不为选组放宽其资格。
                    if (candidate.complete && candidate.emergency && candidate.emergency.rank <= 1)
                        maxSafeCompletedDirectBytes = Math.max(maxSafeCompletedDirectBytes, storage.directReclaimBytes);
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
            const cadence = Math.ceil(config.disk.cooldownSeconds / pc.actionIntervalSeconds) * pc.actionIntervalSeconds;
            const effectiveTrendReady = Boolean(pressureFresh && state.spaceTrend && state.spaceTrend.intervals >= pc.minIntervals &&
                continuous && interval <= pc.maxEvidenceGapSeconds);
            const consumptionPerSlotBytes = effectiveTrendReady ? Math.min(targetBytes,
                state.spaceTrend.rate * Math.max(pc.actionIntervalSeconds, cadence)) : 0;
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
                activePlanId: state.activeGroup ? state.activeGroup.id : null, cancellation: null };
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
                planningSummary.eligibleGroups++;
                const eventual = Math.min(...options.map(o => o.candidate.reclaimBytes));
                const benefit = options.reduce((sum, o) => sum + Math.max(0, o.candidate.futureBenefitBytes), 0);
                const cost = (benefit + members.size * planner.actionCostMiB * MiB +
                    Math.max(0, eventual - targetBytes) / GiB * planner.overshootCostMiBPerGiB * MiB) / Math.max(1, Math.min(eventual, targetBytes));
                // 成员顺序确定，禁止把全组体积计入此次直接回收或一次发放多个成员。
                const selected = options.reduce((a, b) => compare(a.candidate, b.candidate) <= 0 ? a : b).candidate;
                groupOptions.push({ candidate: selected, risk: 0, cost, continuing, key: groupKey, options, eventual, benefit, delay, freeAtRelease });
            }
            // 默认保持 capped-useful；v14 只允许通过原资格/预测/改善门槛的冷组替代低效直接目标。
            if (baseline && baseline.priority === 2 && !critical && !effectiveRecoveryDirectPriority && (planningActive || state.activeGroup)) {
                let choice = baseline.planOption;
                if (choice && bestPlannedDirect && bestPlannedDirect.risk <= choice.risk &&
                    bestPlannedDirect.cost < choice.cost * (1 - planner.minImprovementFraction)) choice = bestPlannedDirect;
                // 先确定全局最佳组再应用一次改善门槛，避免 Map 遍历顺序影响选择。
                let bestGroup = null;
                for (const option of groupOptions) {
                    if (!bestGroup || (option.continuing && !bestGroup.continuing) ||
                        (option.continuing === bestGroup.continuing && (option.cost < bestGroup.cost ||
                            (option.cost === bestGroup.cost && compare(option.candidate, bestGroup.candidate) < 0)))) bestGroup = option;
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
                executionGuard: { ...config.executionGuard, pendingSpaceTasks: state.pendingSpace.size },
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
            w.recoveryLargeEvaluations += recoveryLargeActive ? 1 : 0;
            w.recoveryLargeChangedEvaluations += state.latest.recoveryLargeReclaim.changed ? 1 : 0;
            w.recoveryGroupFallbackEvaluations += recoveryGroupFallbackActive ? 1 : 0;
            w.recoveryGroupFallbackSelections += state.latest.recoveryGroupFallback.selected ? 1 : 0;
            w.recoveryInsufficientDirectEvaluations += insufficientRecoveryDirect ? 1 : 0;
            w.recoveryInsufficientDirectSelections += insufficientRecoveryDirect && state.latest.recoveryGroupFallback.selected ? 1 : 0;
            w.stalledQualifiedOccurrences += stalledQualifiedCount;
            w.stalledEligibleOccurrences += stalledEligibleCount;
            w.groupPlanEvaluations += decision.some(c => c.groupReclaim) ? 1 : 0;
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
