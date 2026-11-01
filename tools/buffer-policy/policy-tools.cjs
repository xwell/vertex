// 本地验证/部署工具；不粘贴到 Vertex，不是运行时依赖。
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');
const sourcePath = path.join(__dirname, '通用Buffer优先删种策略.js');
const source = fs.readFileSync(sourcePath, 'utf8');
const configPattern = /const config = (\{[\s\S]*?\n    \});/;
const defaults = JSON.parse(JSON.stringify(vm.runInNewContext('(' + source.match(configPattern)[1] + ')')));

function merge(base, override) {
    const result = { ...base };
    for (const [key, value] of Object.entries(override)) {
        result[key] = value && typeof value === 'object' && !Array.isArray(value)
            ? merge(base[key] || {}, value) : value;
    }
    return result;
}

function render(overrides = {}, mode = 'observe') {
    if (!['observe', 'delete'].includes(mode)) throw new Error('unsupported mode');
    const config = merge(defaults, overrides);
    let code = source.replace(configPattern, () => 'const config = ' + JSON.stringify(config, null, 4) + ';')
        .replace("const MODE = 'observe';", `const MODE = '${mode}';`);
    const build = 'buffer-v4-' + crypto.createHash('sha256').update(code).digest('hex').slice(0, 12);
    code = code.replace("const BUILD = 'buffer-v4.0.0';", `const BUILD = '${build}';`);
    return { code, config, build };
}

function harness(overrides = {}, mode = 'observe') {
    let time = 1800000000;
    let batch = 0;
    const logs = [];
    class Clock extends Date { static now() { return time * 1000; } }
    const context = vm.createContext({
        global: {}, Date: Clock, URL, performance,
        logger: { info: text => logs.push(text), warn: text => logs.push(text) }
    });
    const { code } = render(overrides, mode);
    const policy = new vm.Script(code).runInContext(context);
    function step(torrents, options = {}) {
        time += options.advance ?? 20;
        if (!options.sameBatch) batch++;
        const maindata = {
            clientId: options.clientId || 'test-client', ruleId: 'test-rule', deleteRuleExecutionId: batch,
            clientAlias: 'synthetic', torrents, freeSpaceOnDisk: 1000 * 2 ** 30,
            uploadSpeed: 100 * 2 ** 20, downloadSpeed: 0, queuedIO: 0,
            readCacheOverload: 0, writeCacheOverload: 0, ...options.data
        };
        if (options.timestamp !== undefined) {
            context.global.runningClient = { [maindata.clientId]: {
                maindata, lastMaindataSuccessTime: options.timestamp === 'now' ? time : options.timestamp
            } };
        }
        const results = torrents.map(t => policy(maindata, t));
        const state = context.global._vertexBufferV4?.contexts.get(maindata.clientId + ':' + maindata.ruleId);
        return { results, state, latest: state?.latest, maindata };
    }
    return { step, logs, context, policy, get time() { return time; } };
}

function fixture(hash = 'seed', changes = {}) {
    return {
        hash, name: 'synthetic.mkv', category: '', tracker: 'example.invalid',
        state: 'uploading', size: 20 * 2 ** 30, completed: 20 * 2 ** 30,
        progress: 1, uploaded: 10 * 2 ** 30, downloaded: 20 * 2 ** 30,
        addedTime: 1800000000 - 86400, completedTime: 1800000000 - 3600,
        uploadSpeed: 0, downloadSpeed: 0, ...changes
    };
}

module.exports = { source, defaults, merge, render, harness, fixture };
