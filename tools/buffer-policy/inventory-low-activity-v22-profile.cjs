// 显式 opt-in：v21 数量驱动老种策略的低贡献窗口版；合并到客户端现有完整配置。
// 不启用 P1/P2，不是独立规则；保留数量/种龄/HR/空间优先与同一发放账本。
module.exports = {
    ...require('./inventory-old-seed-v21-profile.cjs'),
    inventoryRetirement: {
        ...require('./inventory-old-seed-v21-profile.cjs').inventoryRetirement,
        lowActivity: {
            enabled: true,
            maxUploadMiBPerDay: 10240,
            maxDownloadMiBPerDay: 160,
            recentSeconds: 3600,
            maxRecentUploadMiB: 640,
            maxRecentDownloadMiB: 10,
            maxUploadKiB: 128,
            maxDownloadKiB: 4
        }
    }
};
