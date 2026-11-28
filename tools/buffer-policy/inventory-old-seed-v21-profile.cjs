// 显式 opt-in：现有库存分支升级为数量驱动的低价值老种淘汰。
// 与客户端现有完整配置合并；不启用 P1 recoveryTail / P2 groupStart，不是独立删种规则。
module.exports = {
    inventoryRetirement: {
        enabled: true,
        maxCompleted: 300,
        resumeCompleted: 280,
        oldSeedMode: true,
        oldSeedSeconds: 48 * 3600,
        sharedOnly: false,
        intervalSeconds: 300,
        maxPerDay: 100
    }
};
