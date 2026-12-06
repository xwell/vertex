const qb = require('../libs/client/qb');
const util = require('../libs/util');
const de = require('../libs/client/de');
const tr = require('../libs/client/tr');
const redis = require('../libs/redis');
const moment = require('moment');
const logger = require('../libs/logger');
const cron = require('node-cron');
const Push = require('./Push');
const ClientTaskQueue = require('../libs/queues/ClientTaskQueue');
const trackerSync = require('../libs/tracker-sync');
const bufferDelete = require('../libs/buffer-delete-action');
const maindataGuard = require('../libs/maindata-request-guard');
const bandwidth = require('../libs/bandwidth');
const rssAllocator = require('../libs/rss-allocator');

const clients = {
  qBittorrent: qb,
  deluge: de,
  Transmission: tr
};

class Client {
  constructor(client) {
    this._client = client;
    this.id = client.id;
    this.status = false;
    this.client = clients[client.type];
    this.alias = client.alias;
    this.firstLastPiecePrio = client.firstLastPiecePrio || false;
    this.password = client.password;
    this.username = client.username;
    this.clientUrl = client.clientUrl;
    this.pushMessage = client.pushMessage;
    this.maxUploadSpeed = util.calSize(client.maxUploadSpeed, client.maxUploadSpeedUnit);
    this.maxDownloadSpeed = util.calSize(client.maxDownloadSpeed, client.maxDownloadSpeedUnit);
    this.uploadBandwidth = bandwidth.parse(client.uploadBandwidth, client.uploadBandwidthUnit);
    this.downloadBandwidth = bandwidth.parse(client.downloadBandwidth, client.downloadBandwidthUnit);
    this.minFreeSpace = util.calSize(client.minFreeSpace, client.minFreeSpaceUnit);
    this.alarmSpace = util.calSize(client.alarmSpace, client.alarmSpaceUnit);
    this.maxLeechNum = client.maxLeechNum;
    this.sameServerClients = client.sameServerClients;
    this.maindata = null;

    // 初始化任务队列（全局单例）
    if (!global.clientTaskQueue) {
      global.clientTaskQueue = new ClientTaskQueue();
    }
    this.taskQueue = global.clientTaskQueue;

    // 修改定时任务，改为入队操作
    this.maindataJob = cron.schedule(client.cron, () => this.scheduleGetMaindata());
    this.spaceAlarm = client.spaceAlarm;
    this.spaceAlarmJob = cron.schedule('*/15 * * * *', () => this.pushSpaceAlarm());
    this.notify = util.listPush().filter(item => item.id === client.notify)[0] || {};
    this.notify.push = client.pushNotify;
    this.monitor = util.listPush().filter(item => item.id === client.monitor)[0] || {};
    this.monitor.push = client.pushMonitor;
    this.ntf = new Push(this.notify);
    this.mnt = new Push(this.monitor);
    if (client.type === 'qBittorrent' && client.autoReannounce) {
      this.reannounceJob = cron.schedule('3 * * * * *', () => this.scheduleAutoReannounce());
    }
    this.reannouncedHash = [];
    this._deleteRules = client.deleteRules;
    this.deleteRules = util.listDeleteRule().filter(item => this._deleteRules.indexOf(item.id) !== -1).sort((a, b) => b.priority - a.priority);
    this._rejectDeleteRules = client.rejectDeleteRules || [];
    this.rejectDeleteRules = util.listDeleteRule().filter(item => this._rejectDeleteRules.indexOf(item.id) !== -1).sort((a, b) => b.priority - a.priority);
    if (client.autoDelete) {
      this.autoDeleteJob = cron.schedule(client.autoDeleteCron, () => this.scheduleAutoDelete());
      this.fitTime = {};
      this.probabilisticStats = {}; // 概率统计数据
      for (const rule of this.deleteRules) {
        if (rule.fitTime) {
          this.fitTime[rule.id] = {};
          if (rule.probabilisticFitTime) {
            this.probabilisticStats[rule.id] = {};
          }
          rule.fitTimeJob = cron.schedule('*/5 * * * * *', () => this.scheduleFlashFitTime(rule));
        }
      }
    }
    this.recordJob = cron.schedule('20 */5 * * * *', () => this.scheduleRecord());
    if (client.type === 'qBittorrent') {
      this.trackerSyncJob = cron.schedule('*/5 * * * *', () => this.scheduleTrackerSync());
    }
    this.messageId = 0;
    this.errorCount = 0;
    this.trackerStatus = {};
    this.lastTrackerSyncTime = 0;
    this.lastMaindataSuccessTime = 0;
    this.lastMaindataRequestStartedAt = 0;
    this.trackerSyncCursor = 0;
    this.trackerSyncBatchSize = client.trackerSyncBatchSize || 50;
    this.trackerSyncBatch = null;
    this.pausedTorrentHashes = [];
    this.getMaindata();
    this.avgUploadSpeed = 0;
    this.avgDownloadSpeed = 0;
    this.lastCookie = 0;
    this.deleteRuleExecutionId = 0;
    logger.info('下载器', this.alias, '初始化完毕');
  };

  _sum(arr) {
    let sum = 0;
    for (const item of arr) {
      sum += item;
    }
    return sum;
  };

  /**
   * 更新概率统计数据
   * @param {string} ruleId 规则ID
   * @param {string} torrentHash 种子hash
   * @param {boolean} isFit 是否满足条件
   * @param {number} currentTime 当前时间戳
   * @param {Object} rule 删除规则对象
   */
  _updateProbabilisticStats(ruleId, torrentHash, isFit, currentTime, rule) {
    if (!this.probabilisticStats[ruleId]) {
      this.probabilisticStats[ruleId] = {};
    }

    if (!this.probabilisticStats[ruleId][torrentHash]) {
      this.probabilisticStats[ruleId][torrentHash] = {
        firstCheckTime: currentTime,
        checks: [],
        totalChecks: 0,
        positiveChecks: 0
      };
    }

    const stats = this.probabilisticStats[ruleId][torrentHash];

    // 记录检查结果
    stats.checks.push({
      timestamp: currentTime,
      result: isFit
    });

    stats.totalChecks++;
    if (isFit) {
      stats.positiveChecks++;
    }

    // 保持滑动窗口（从规则配置读取窗口大小）
    const windowSize = +(rule.probabilisticWindowSize) || 60; // 默认1分钟
    const windowStart = currentTime - windowSize;
    stats.checks = stats.checks.filter(check => check.timestamp >= windowStart);
  };

  /**
   * 检查概率统计是否满足删除条件
   * @param {string} ruleId 规则ID
   * @param {string} torrentHash 种子hash
   * @param {Object} rule 删除规则
   * @returns {boolean} 是否满足条件
   */
  _checkProbabilisticFitTime(ruleId, torrentHash, rule) {
    const stats = this.probabilisticStats[ruleId] && this.probabilisticStats[ruleId][torrentHash];
    if (!stats || stats.checks.length === 0) return false;

    const currentTime = moment().unix();
    const totalDuration = currentTime - stats.firstCheckTime;

    // 确保参数类型转换
    const fitTime = +(rule.fitTime) || 60;
    const windowSize = +(rule.probabilisticWindowSize) || 60;
    const thresholdRate = +(rule.probabilisticThreshold) || 0.6;
    const minChecks = +(rule.probabilisticMinChecks) || 6;

    // 必须观察足够长的时间
    if (totalDuration < fitTime) return false;

    // 计算最近检查的满足率
    const recentChecks = stats.checks.filter(check => check.timestamp >= currentTime - windowSize);
    if (recentChecks.length === 0) return false;

    const recentPositiveRate = recentChecks.filter(check => check.result).length / recentChecks.length;

    // 调试日志
    logger.debug(`概率统计检查 - 规则:${rule.alias}, 种子:${torrentHash.substr(0, 8)}, 
      持续时间:${totalDuration}/${fitTime}s, 检查次数:${recentChecks.length}/${minChecks}, 
      满足率:${(recentPositiveRate * 100).toFixed(1)}%/${(thresholdRate * 100).toFixed(1)}%`);

    // 多重条件判断
    return recentChecks.length >= minChecks &&
      recentPositiveRate >= thresholdRate &&
      totalDuration >= fitTime;
  };

  _hasRuleSnapshot () {
    const data = this.maindata;
    return this.status !== false && !!data && Array.isArray(data.torrents) &&
      Number.isFinite(data.freeSpaceOnDisk) && data.freeSpaceOnDisk >= 0;
  }

  _skipRuleSnapshot (rule) {
    // Missing observations cannot count towards continuous/probabilistic confirmation.
    for (const item of rule ? [rule] : (this.deleteRules || [])) {
      if (this.fitTime?.[item.id]) this.fitTime[item.id] = {};
      if (this.probabilisticStats?.[item.id]) this.probabilisticStats[item.id] = {};
    }
    this.ruleSnapshotSkipped = (this.ruleSnapshotSkipped || 0) + 1;
    const now = Date.now();
    if (!this.lastRuleSnapshotSkipLogAt || now - this.lastRuleSnapshotSkipLogAt >= 60000) {
      this.lastRuleSnapshotSkipLogAt = now;
      logger.warn('RULE_SNAPSHOT_SKIPPED ' + JSON.stringify({ clientId: this.id,
        time: now / 1000, reason: 'snapshot-unavailable', skipped: this.ruleSnapshotSkipped }));
    }
    return false;
  }

  _fitConditions(_torrent, conditions) {
    if (!this._hasRuleSnapshot()) return false;
    const maindata = this.maindata;
    let fit = true;
    const torrent = { ..._torrent };
    torrent.ratio = torrent.uploaded / torrent.size;
    torrent.trueRatio = torrent.uploaded / ((torrent.downloaded === 0 && torrent.uploaded !== 0) ? torrent.size : torrent.downloaded);
    torrent.ratio3 = torrent.uploaded / torrent.totalSize;
    torrent.addedTime = moment().unix() - torrent.addedTime;
    torrent.completedTime = moment().unix() - (torrent.completedTime <= 0 ? moment().unix() : torrent.completedTime);
    torrent.freeSpace = maindata.freeSpaceOnDisk;
    torrent.secondFromZero = moment().unix() - moment().startOf('day').unix();
    torrent.leechingCount = maindata.leechingCount;
    torrent.seedingCount = maindata.seedingCount;
    torrent.globalUploadSpeed = this.avgUploadSpeed;
    torrent.globalDownloadSpeed = this.avgDownloadSpeed;
    for (const condition of conditions) {
      let value;
      switch (condition.compareType) {
        case 'equals':
          fit = fit && (torrent[condition.key] === condition.value || torrent[condition.key] === +condition.value);
          break;
        case 'bigger':
          value = 1;
          condition.value.split('*').forEach(item => {
            value *= +item;
          });
          fit = fit && torrent[condition.key] > value;
          break;
        case 'smaller':
          value = 1;
          condition.value.split('*').forEach(item => {
            value *= +item;
          });
          fit = fit && torrent[condition.key] < value;
          break;
        case 'contain':
          fit = fit && condition.value.split(',').filter(item => torrent[condition.key].indexOf(item) !== -1).length !== 0;
          break;
        case 'includeIn':
          fit = fit && condition.value.split(',').indexOf(torrent[condition.key]) !== -1;
          break;
        case 'notContain':
          fit = fit && condition.value.split(',').filter(item => torrent[condition.key].indexOf(item) !== -1).length === 0;
          break;
        case 'notIncludeIn':
          fit = fit && condition.value.split(',').indexOf(torrent[condition.key]) === -1;
          break;
        case 'regExp':
          fit = fit && (torrent[condition.key] + '').match(new RegExp(condition.value));
          break;
        case 'notRegExp':
          fit = fit && !(torrent[condition.key] + '').match(new RegExp(condition.value));
          break;
      }
    }
    return fit;
  }

  _fitDeleteRule(_rule, torrent, fitTimeJob, registerDeletePermit) {
    if (!this._hasRuleSnapshot()) return this._skipRuleSnapshot(_rule);
    const rule = { ..._rule };
    const maindata = { ...this.maindata };
    if (registerDeletePermit) maindata.registerDeletePermit = registerDeletePermit;
    maindata.ruleId = rule.id;
    maindata.deleteRuleExecutionId = this.deleteRuleExecutionId;
    let fit;
    if (rule.type === 'javascript') {
      try {
        // eslint-disable-next-line no-eval
        fit = (eval(rule.code))(maindata, torrent);
      } catch (e) {
        logger.error('下载器, ', this.alias, '删种规则', rule.alias, '存在语法错误\n', e);
        return false;
      }
    } else {
      try {
        fit = rule.conditions.length !== 0 && this._fitConditions(torrent, rule.conditions);
      } catch (e) {
        logger.error('下载器, ', this.alias, '删种规则', rule.alias, '遇到错误\n', e);
        return false;
      }
    }
    if (!fitTimeJob && rule.fitTime) {
      if (rule.probabilisticFitTime) {
        // 概率统计模式
        const probabilisticFit = this._checkProbabilisticFitTime(rule.id, torrent.hash, rule);
        if (probabilisticFit) {
          const stats = this.probabilisticStats[rule.id] && this.probabilisticStats[rule.id][torrent.hash];
          if (stats) {
            const windowSize = +(rule.probabilisticWindowSize) || 60;
            const recentChecks = stats.checks.filter(check => check.timestamp >= moment().unix() - windowSize);
            const positiveRate = recentChecks.length > 0 ?
              (recentChecks.filter(check => check.result).length / recentChecks.length * 100).toFixed(1) : 0;
            logger.debug('概率统计模式 - 开始时间:', moment(stats.firstCheckTime * 1000).format('YYYY-MM-DD HH:mm:ss'),
              '设置持续时间:', rule.fitTime, '统计窗口:', windowSize + 's', '最近满足率:', positiveRate + '%',
              '删种规则:', rule.alias, '种子:', torrent.name);
          }
        }
        fit = fit && probabilisticFit;
      } else {
        // 传统连续时间模式
        if (this.fitTime[rule.id][torrent.hash]) {
          logger.debug('连续时间模式 - 开始时间:', moment(this.fitTime[rule.id][torrent.hash] * 1000 || 0).format('YYYY-MM-DD HH:mm:ss'),
            '设置持续时间:', rule.fitTime, '删种规则:', rule.alias, '种子:', torrent.name);
        }
        fit = fit && (moment().unix() - this.fitTime[rule.id][torrent.hash] > rule.fitTime);
      }
    }
    return fit;
  };

  destroy() {
    maindataGuard.cancel(this, 'client-destroyed');
    rssAllocator.destroyClient(this);
    logger.info('销毁下载器实例', this.alias);
    this.maindataJob.stop();
    delete this.maindataJob;
    if (this.trackerSyncJob) {
      this.trackerSyncJob.stop();
      delete this.trackerSyncJob;
    }
    if (this.reannounceJob) {
      this.reannounceJob.stop();
      delete this.reannounceJob;
    }
    if (this.autoDeleteJob) {
      this.autoDeleteJob.stop();
      delete this.autoDeleteJob;
    }
    if (this.spaceAlarmJob) {
      this.spaceAlarmJob.stop();
      delete this.spaceAlarmJob;
    }
    for (const rule of this.deleteRules) {
      if (rule.fitTimeJob) {
        rule.fitTimeJob.stop();
        delete rule.fitTimeJob;
      }
    }
    this.recordJob.stop();
    delete this.recordJob;

    // 清理任务队列中的阻塞状态和积压任务
    if (this.taskQueue) {
      try {
        this.taskQueue.cleanupClientOnDestroy(this.id);
        logger.info(`已清理客户端 ${this.alias} 的阻塞状态和积压任务`);
      } catch (error) {
        logger.error(`清理客户端 ${this.alias} 任务队列失败:`, error);
      }
    }

    delete global.runningClient[this.id];
  };

  reloadDeleteRule() {
    logger.info('重新加载删种规则', this.alias);
    for (const rule of this.deleteRules) {
      if (rule.fitTimeJob) {
        rule.fitTimeJob.stop();
        delete rule.fitTimeJob;
      }
    }
    this.deleteRules = util.listDeleteRule().filter(item => this._deleteRules.indexOf(item.id) !== -1).sort((a, b) => +b.priority - +a.priority);
    this.rejectDeleteRules = util.listDeleteRule().filter(item => this._rejectDeleteRules.indexOf(item.id) !== -1).sort((a, b) => b.priority - a.priority);
    for (const rule of this.deleteRules) {
      if (rule.fitTime) {
        this.fitTime[rule.id] = {};
        if (rule.probabilisticFitTime) {
          this.probabilisticStats[rule.id] = {};
        }
        // As at startup, wait for an in-flight delete before advancing its execution ID.
        rule.fitTimeJob = cron.schedule('*/5 * * * * *', () => this.scheduleFlashFitTime(rule));
      }
    }
  };

  reloadPush() {
    logger.info('下载器', this.alias, '重新载入推送方式');
    this.notify = util.listPush().filter(item => item.id === this._client.notify)[0] || {};
    this.notify.push = this._client.pushNotify;
    this.monitor = util.listPush().filter(item => item.id === this._client.monitor)[0] || {};
    this.monitor.push = this._client.pushMonitor;
    this.ntf = new Push(this.notify);
    this.mnt = new Push(this.monitor);
    this.login();
  };

  async login(notify = true) {
    if (maindataGuard.enabled(this)) {
      try {
        const result = await maindataGuard.execute(this, { forceLogin: true });
        if (result?.maindataGuardIgnored) return;
      } catch (_) { return; } // Guard owns current-generation failure state and safe diagnostics.
    } else {
      try {
        this.cookie = await this.client.login(this.username, this.clientUrl, this.password);
        this.status = true;
        this.errorCount = 0;
        this.lastCookie = moment().unix();
        logger.info('下载器', this.alias, '登录成功');
      } catch (error) {
        logger.error('下载器', this.alias, '登录失败\n', error);
        await this.ntf.clientLoginError(this._client, error.message);
        this.status = false;
        this.maindata = null;
        return;
      }
    }
    try {
      if (!this.messageId && notify) {
        await this.ntf.connectClient(this._client);
        if (this.monitor.push) {
          this.messageId = await this.mnt.connectClient(this._client);
        }
      }
    } catch (e) {
      logger.error(e);
    }
  };

  async getMaindata() {
    if (maindataGuard.enabled(this)) {
      const needsConnectionNotice = !this.cookie;
      // Construction assigns global.runningClient[id] immediately AFTER new Client returns.
      // Defer the first guarded request until that synchronous identity registration is complete.
      await Promise.resolve();
      let result;
      try { result = await maindataGuard.execute(this); } catch (_) { return; }
      if (result?.maindataGuardIgnored) return;
      try {
        if (needsConnectionNotice && !this.messageId) {
          await this.ntf.connectClient(this._client);
          if (this.monitor.push) this.messageId = await this.mnt.connectClient(this._client);
        } else if (this.monitor.push) await this.mnt.edit(this.messageId, this.maindata);
      } catch (error) { logger.error('推送监控报错', '\n', error); }
      return;
    }
    if (!this.cookie) {
      this.login();
      return;
    }
    if (this.lastCookie < moment().unix() - 3000) {
      this.login(false);
      return;
    }
    const statusLeeching = ['downloading', 'stalledDL', 'Downloading'];
    const statusSeeding = ['uploading', 'stalledUP', 'Seeding'];
    const requestStartedAt = Date.now();
    try {
      const maindata = await this.client.getMaindata(this.clientUrl, this.cookie);
      if (typeof maindata === 'string') {
        this.cookie.sessionId = maindata;
        return;
      }
      this.maindata = maindata;
      // Add client ID and alias
      this.maindata.clientId = this.id;
      this.maindata.clientAlias = this.alias;
      this.maindata.leechingCount = 0;
      this.maindata.seedingCount = 0;
      this.maindata.usedSpace = 0;
      this.maindata.torrents.forEach((item) => {
        item.trackerStatus = this.trackerStatus[item.hash] || '';
        this.maindata.usedSpace += item.completed;
        if (statusLeeching.indexOf(item.state) !== -1) {
          this.maindata.leechingCount += 1;
        } else if (statusSeeding.indexOf(item.state) !== -1) {
          this.maindata.seedingCount += 1;
        }
      });
      this.avgDownloadSpeed = maindata.downloadSpeed * 0.1 + this.avgDownloadSpeed * 0.9;
      this.avgUploadSpeed = maindata.uploadSpeed * 0.1 + this.avgUploadSpeed * 0.9;
      /*
      let serverSpeed;
      if (this.sameServerClients) {
        serverSpeed = {
          uploadSpeed: this._sum(this.sameServerClients.map(id => global.runningClient[id].maindata.uploadSpeed)),
          downloadSpeed: this._sum(this.sameServerClients.map(id => global.runningClient[id].maindata.downloadSpeed))
        };
      } else {
        serverSpeed = {
          uploadSpeed: this.maindata.uploadSpeed,
          downloadSpeed: this.maindata.downloadSpeed
        };
      }
      */
      logger.debug('下载器', this.alias, '获取种子信息成功');
      this.lastMaindataRequestStartedAt = requestStartedAt;
      this.lastMaindataSuccessTime = moment().unix();
      this.status = true;
      this.errorCount = 0;
    } catch (error) {
      logger.error('下载器', this.alias, '获取种子信息失败\n', error);
      this.status = false;
      this.maindata = null;
      this.errorCount += 1;
      if (this.errorCount > 5) {
        await this.ntf.getMaindataError(this._client);
        await this.login();
      }
    }
    try {
      if (this.monitor.push) await this.mnt.edit(this.messageId, this.maindata);
    } catch (e) {
      logger.error('推送监控报错', '\n', e);
    }
  };

  async addTorrent(torrentUrl, hash, isSkipChecking = false, uploadLimit = 0, downloadLimit = 0, savePath, category, autoTMM, paused, admission) {
    if (!this.status) {
      throw new Error('客户端' + this.alias + '当前状态为不可用');
    }
    const { statusCode } = await this.client.addTorrent(this.clientUrl, this.cookie, torrentUrl, isSkipChecking, uploadLimit, downloadLimit, savePath, category, autoTMM, this.firstLastPiecePrio, paused);
    if (statusCode !== 200 && statusCode !== 202 && statusCode !== 204) {
      this.login();
      throw new Error('状态码: ' + statusCode);
    }
    if (admission?.reserved) {
      admission.onAccepted();
    } else if (this.maindata) {
      this.maindata.leechingCount += 1;
    }
    await util.runRecord('insert into torrent_flow (hash, upload, download, time) values (?, ?, ?, ?)',
      [hash, 0, 0, moment().unix() - moment().unix() % 300]);
  };

  async addTorrentTag(hash, tag) {
    if (this._client.type === 'qBittorrent') {
      await this.client.addTorrentTag(this.clientUrl, this.cookie, hash, tag);
    }
  }

  async addTorrentByTorrentFile(filepath, hash, isSkipChecking = false, uploadLimit = 0, downloadLimit = 0, savePath, category, autoTMM, paused, admission) {
    if (!this.status) throw new Error('客户端' + this.alias + '当前状态为不可用');
    const { statusCode } = await this.client.addTorrentByTorrentFile(this.clientUrl, this.cookie, filepath, isSkipChecking, uploadLimit, downloadLimit, savePath, category, autoTMM, this.firstLastPiecePrio, paused);
    if (statusCode !== 200 && statusCode !== 202 && statusCode !== 204) {
      this.login();
      throw new Error('状态码: ' + statusCode);
    }
    if (admission?.reserved) {
      admission.onAccepted();
    } else if (this.maindata) {
      this.maindata.leechingCount += 1;
    }
    await util.runRecord('insert into torrent_flow (hash, upload, download, time) values (?, ?, ?, ?)',
      [hash, 0, 0, moment().unix() - moment().unix() % 300]);
  };

  async reannounceTorrent(torrent) {
    try {
      await this.client.reannounceTorrent(this.clientUrl, this.cookie, torrent.hash);
      logger.info('下载器', this.alias, '重新汇报种子成功:', torrent.name);
      this.ntf.reannounceTorrent(this._client, torrent);
    } catch (error) {
      logger.error('下载器', this.alias, '重新汇报种子失败:', torrent.name, '\n', error.message);
      this.ntf.reannounceTorrentError(this._client, torrent);
    }
  };

  async deleteTorrent(torrent, rule) {
    let isDeleteFiles = true;
    try {
      for (const _torrent of this.maindata.torrents) {
        if (_torrent.name === torrent.name && _torrent.size === torrent.size && _torrent.hash !== torrent.hash && _torrent.savePath === torrent.savePath) {
          isDeleteFiles = false;
        }
      }
      if (rule.onlyDeleteTorrent) {
        isDeleteFiles = false;
      }
      if (rule.limitSpeed) {
        await this.setSpeedLimit(torrent.hash, 'download', rule.limitSpeed);
        this.pausedTorrentHashes.push(torrent.hash);
      } else if (rule.pause) {
        await this.pauseTorrent(torrent.hash);
        this.pausedTorrentHashes.push(torrent.hash);
      } else {
        await this.client.deleteTorrent(this.clientUrl, this.cookie, torrent.hash, isDeleteFiles);
      }
      logger.info('下载器', this.alias, '删除种子成功:', torrent.name, rule.alias);
      await this.ntf.deleteTorrent(this._client, torrent, rule, isDeleteFiles);
    } catch (error) {
      logger.error('下载器', this.alias, '删除种子失败:', torrent.name, '\n', error);
      await this.ntf.deleteTorrentError(this._client, torrent, rule);
    }
    return isDeleteFiles;
  };

  async autoReannounce() {
    if (!this.maindata) return;
    logger.debug(this.alias, moment().format(), '启动重新汇报任务');
    for (const torrent of this.maindata.torrents) {
      if (!torrent.tracker || torrent.tracker.indexOf('btschool') !== -1) {
        continue;
      }
      if (this.reannouncedHash.includes(torrent.hash)) {
        continue;
      }
      const now = moment().unix();
      if (now - torrent.addedTime <= 360 && now - torrent.addTime >= 300) {
        await this.reannounceTorrent(torrent);
        this.reannouncedHash.push(torrent.hash);
      }
    }
  }

  async _dispatchBufferDelete(rule, torrent, permit, signal) {
    let action;
    const audit = (outcome, code) => logger.info('BUFFER_DELETE_ACTION ' + JSON.stringify({ clientId: this.id, ruleId: rule.id,
      eventId: permit?.eventId, hash: torrent.hash, time: Date.now() / 1000, phase: action?.phase || 'selection', outcome, code }));
    try {
      action = bufferDelete.create(this, rule, torrent, permit, signal);
      await this.client.reannounceTorrent(this.clientUrl, this.cookie, torrent.hash, action);
      logger.info('下载器', this.alias, '重新汇报种子成功:', torrent.name);
      Promise.resolve().then(() => this.ntf.reannounceTorrent(this._client, torrent)).catch(() => audit('notify-failed'));
      action.check();
      await util.sleep(2000);
      action.check();
      await this.client.deleteTorrent(this.clientUrl, this.cookie, torrent.hash, action.deleteFiles, action);
    } catch (error) {
      if (action?.mutation) action.hold();
      audit(action?.mutation ? 'uncertain' : 'skipped', error.code || 'request-failed');
      return;
    }
    action.hold(); // no other rule may act on a pre-ack snapshot of the same target
    audit('accepted');
    logger.info('下载器', this.alias, '删除种子成功:', torrent.name, rule.alias);
    try {
      await util.runRecord('update torrents set size = ?, tracker = ?, upload = ?, download = ?, delete_time = ?, record_note = ? where hash = ?',
        [torrent.size, torrent.tracker, torrent.uploaded, torrent.downloaded, moment().unix(), `删种规则: ${rule.alias}`, torrent.hash]);
      await util.runRecord('insert into torrent_flow (hash, upload, download, time) values (?, ?, ?, ?)',
        [torrent.hash, torrent.uploaded, torrent.downloaded, moment().unix()]);
    } catch (_) { audit('record-failed'); }
    try { await this.ntf.deleteTorrent(this._client, torrent, rule, action.deleteFiles); } catch (_) { audit('notify-failed'); }
    return action.deleteFiles;
  };

  async autoDelete(signal) {
    if (bufferDelete.enabled(this)) {
      signal = signal || trackerSync.createControl();
      bufferDelete.reconcile(this);
    }
    if (!this._hasRuleSnapshot()) return this._skipRuleSnapshot();
    if (this.maindata.torrents.length === 0) return;
    this.deleteRuleExecutionId++;
    const needTrackerStatus = this._client.type === 'qBittorrent' &&
      this.deleteRules.some(rule => rule.type === 'javascript' && typeof rule.code === 'string' && rule.code.includes('trackerStatus'));
    if (needTrackerStatus) {
      const now = moment().unix();
      const minInterval = 5 * 60;
      const maindataFreshMaxAge = 5 * 60;
      const maindataAge = this.lastMaindataSuccessTime ? now - this.lastMaindataSuccessTime : null;
      if (!this.status || maindataAge === null || maindataAge > maindataFreshMaxAge) {
        const ageText = maindataAge === null ? 'unknown' : `${maindataAge}s`;
        logger.warn(`下载器 ${this.alias} maindata 过期(${ageText})，跳过 tracker 状态刷新`);
      } else if (!this.lastTrackerSyncTime || now - this.lastTrackerSyncTime >= minInterval) {
        logger.debug(`下载器 ${this.alias} 后台刷新 tracker 状态，删种不等待Tracker批请求`);
        await this.scheduleTrackerSync();
      }
      if (!this.maindata || !this.maindata.torrents || this.maindata.torrents.length === 0) {
        logger.debug(`下载器 ${this.alias} maindata 缺失，跳过 tracker 状态回填`);
        return;
      }
      for (const torrent of this.maindata.torrents) {
        torrent.trackerStatus = this.trackerStatus[torrent.hash] || torrent.trackerStatus || '';
      }
    }
    const torrents = this.maindata.torrents.sort((a, b) =>
      (a.completedTime <= 0 ? moment().unix() : a.completedTime) - (b.completedTime <= 0 ? moment().unix() : b.completedTime) ||
      a.addedTime - b.addedTime);
    const deletedTorrentHash = [];
    const rejectDeleteHash = {};
    for (const torrent of torrents) {
      if (this.rejectDeleteRules.some(item => this._fitDeleteRule({ ...item }, torrent))) {
        rejectDeleteHash[torrent.hash] = 1;
      }
    }
    for (const _rule of this.deleteRules) {
      const rule = { ..._rule };
      rule.deleteNum = rule.deleteNum || 1;
      let deletedNum = 0;
      for (const torrent of torrents) {
        if (signal?.aborted) return;
        if (!this._hasRuleSnapshot()) return this._skipRuleSnapshot();
        if (this.bufferDeletePending?.has(torrent.hash)) continue;
        if (rejectDeleteHash[torrent.hash]) {
          continue;
        }
        if (rule.deleteNum <= deletedNum) {
          logger.debug('规则', rule.alias, ', 单次删除种子数量已达上限', rule.deleteNum, '退出删种任务');
          break;
        }
        if (deletedTorrentHash.indexOf(torrent.hash) !== -1) {
          logger.debug('规则', rule.alias, ', 种子', torrent.name, '已删除', '跳过');
          continue;
        }
        if ((rule.limitSpeed || rule.pause) && this.pausedTorrentHashes.includes(torrent.hash)) {
          logger.debug('规则', rule.alias, ', 种子', torrent.name, '已暂停或限速', '跳过');
          continue;
        }
        const guarded = rule.guardedBufferDelete === true;
        if (guarded && (!signal || this._client.type !== 'qBittorrent')) continue;
        let permit;
        if (this._fitDeleteRule(rule, torrent, false, guarded ? value => { permit = value; } : undefined)) {
          deletedNum += 1;
          if (guarded) {
            if (await this._dispatchBufferDelete(_rule, torrent, permit, signal) !== true) return;
            deletedTorrentHash.push(torrent.hash);
            continue;
          }
          await this.reannounceTorrent(torrent);
          logger.info(torrent.name, '重新汇报完毕, 等待 2s');
          await util.sleep(2000);
          if (signal?.aborted) return;
          if (!this._hasRuleSnapshot()) return this._skipRuleSnapshot();
          logger.info(torrent.name, '等待 2s 完毕, 执行删种');
          await util.runRecord('update torrents set size = ?, tracker = ?, upload = ?, download = ?, delete_time = ?, record_note = ? where hash = ?',
            [torrent.size, torrent.tracker, torrent.uploaded, torrent.downloaded, moment().unix(), `删种规则: ${rule.alias}`, torrent.hash]);
          await util.runRecord('insert into torrent_flow (hash, upload, download, time) values (?, ?, ?, ?)',
            [torrent.hash, torrent.uploaded, torrent.downloaded, moment().unix()]);
          const deleteFiles = await this.deleteTorrent(torrent, rule);
          deletedTorrentHash.push(torrent.hash);
          if (!deleteFiles) {
            return;
          }
        }
      }
    }
  };

  async record() {
    if (!this.maindata) return;
    const torrentSet = {};
    const now = moment().startOf('minute').unix();
    const allTorrentLastMinute = await util.getRecords('select * from torrent_flow where time = ?', [moment().startOf('minute').subtract(5, 'minute').unix()]);
    allTorrentLastMinute.forEach(i => {
      torrentSet[i.hash] = i;
    });
    const trackerSet = {};
    for (const torrent of this.maindata.torrents) {
      const cache = await redis.get('vertex:torrent:' + torrent.hash);
      // 0 无记录  1 种子存在  2 种子不存在
      if (!cache) {
        const sqlRes = await util.getRecord('SELECT * FROM torrents WHERE hash = ? and record_type = 1', [torrent.hash]);
        await redis.set('vertex:torrent:' + torrent.hash, sqlRes ? 1 : 2);
        if (!sqlRes) continue;
      }
      if (+cache === 2) continue;
      await util.runRecord('update torrents set size = ?, tracker = ?, upload = ?, download = ? where hash = ?',
        [torrent.size, torrent.tracker, torrent.uploaded, torrent.downloaded, torrent.hash]);
      await util.runRecord('insert into torrent_flow (hash, upload, download, time) values (?, ?, ?, ?)',
        [torrent.hash, torrent.uploaded, torrent.downloaded, now]);
      if (!trackerSet[torrent.tracker]) trackerSet[torrent.tracker] = { upload: 0, download: 0, time: now };
      torrentSet[torrent.hash] = torrentSet[torrent.hash] || { upload: torrent.uploaded, download: torrent.downloaded };
      trackerSet[torrent.tracker].upload += torrent.uploaded - torrentSet[torrent.hash].upload;
      trackerSet[torrent.tracker].download += torrent.downloaded - torrentSet[torrent.hash].download;
    }
    for (const key of Object.keys(trackerSet)) {
      const tracker = trackerSet[key];
      const record = await util.getRecord('select * from tracker_flow where tracker = ? and time = ?', [key, now]);
      if (!record) {
        await util.runRecord('insert into tracker_flow (tracker, upload, download, time) values (?, ?, ?, ?)', [key, tracker.upload, tracker.download, now]);
      } else {
        await util.runRecord('update tracker_flow set upload = upload + ?, download = download + ? where tracker = ? and time = ?', [tracker.upload, tracker.download, key, now]);
      }
    }
  };

  flashFitTime(rule) {
    if (!this._hasRuleSnapshot()) return this._skipRuleSnapshot(rule);
    if (this.maindata.torrents.length === 0) return;
    this.deleteRuleExecutionId++;
    try {
      const torrents = this.maindata.torrents;
      const currentTime = moment().unix();

      for (const torrent of torrents) {
        const isFit = this._fitDeleteRule(rule, torrent, true);

        if (rule.probabilisticFitTime) {
          // 概率统计模式：记录每次检查结果
          this._updateProbabilisticStats(rule.id, torrent.hash, isFit, currentTime, rule);
        } else {
          // 传统连续时间模式
          if (isFit) {
            this.fitTime[rule.id][torrent.hash] = this.fitTime[rule.id][torrent.hash] || currentTime;
          } else {
            delete this.fitTime[rule.id][torrent.hash];
          }
        }
      }
    } catch (e) {
      logger.error('下载器', this.alias, '\n', e);
    }
  }

  async trackerSync ({ signal, shouldYield = () => false } = {}) {
    const limits = trackerSync.limits;
    const reason = () => signal?.aborted ? (signal.reason || 'cancelled') : trackerSync.blockReason(this) || (shouldYield() ? 'foreground-pending' : null);
    if (reason() || !this.maindata?.torrents?.length) return { remaining: 0, reason: reason() || 'empty' };
    const started = Date.now();
    if (this.trackerSyncBatch && started - this.trackerSyncBatch.started >= limits.batchMaxMs) {
      this.trackerSyncBatch = null;
      logger.info(`下载器 ${this.alias} tracker同步分片让出: batch-expired`);
      return { remaining: 0, reason: 'batch-expired' };
    }
    const torrents = this.maindata.torrents;
    const total = torrents.length;
    if (!this.trackerSyncBatch) {
      const size = Math.min(total, 50, Math.max(1, Math.floor(Number(this.trackerSyncBatchSize) || 50)));
      const cursor = this.trackerSyncCursor || 0;
      this.trackerSyncBatch = { started, index: 0, items: Array.from({ length: size }, (_, i) => torrents[(cursor + i) % total].hash) };
    }
    const batch = this.trackerSyncBatch;
    const current = new Map(torrents.map(t => [t.hash, t]));
    const until = Math.min(started + limits.sliceMs, batch.started + limits.batchMaxMs);
    let visited = 0;
    let syncCount = 0;
    let stop = null;
    const consume = () => {
      batch.index++;
      visited++;
      this.trackerSyncCursor = ((this.trackerSyncCursor || 0) + 1) % total;
    };
    while (batch.index < batch.items.length && visited < limits.sliceTorrents) {
      stop = reason();
      if (stop || Date.now() >= until) break;
      const hash = batch.items[batch.index];
      if (!current.has(hash)) { consume(); continue; }
      try {
        const cached = await redis.get(`vertex:torrent_tracker:${hash}`);
        if ((stop = reason()) || Date.now() >= until) break;
        if (cached) { consume(); continue; }
        const sqlRes = await util.getRecord('SELECT * FROM torrents WHERE hash = ?', [hash]);
        if ((stop = reason()) || Date.now() >= until) break;
        if (sqlRes && !!sqlRes.delete_time) {
          await redis.set(`vertex:torrent_tracker:${hash}`, 1);
          if ((stop = reason())) break;
          consume();
          continue;
        }
        const timeoutMs = Math.max(1, Math.min(limits.requestTimeoutMs, until - Date.now()));
        const { statusCode, body } = await this.client.getTrackerList(this.clientUrl, this.cookie, hash, { timeoutMs, signal });
        if ((stop = reason()) || Date.now() >= until) break;
        if (statusCode === 200) {
          const list = JSON.parse(body);
          if (!Array.isArray(list)) throw new Error('invalid tracker response');
          this.trackerStatus[hash] = list.filter(i => typeof i.url === 'string' && !i.url.includes('**')).map(i => i.msg || '').join('');
          syncCount++;
        } else if (statusCode !== 404) {
          const error = new Error('tracker HTTP error');
          error.code = 'HTTP_' + statusCode;
          throw error;
        }
        consume();
      } catch (error) {
        if ((stop = reason()) || error.code === 'EABORTED') { stop = stop || 'cancelled'; break; }
        // Do not log request objects, credentials, tracker URLs or response bodies.
        logger.warn(`下载器 ${this.alias} tracker同步请求失败: hash=${hash}, code=${error.code || 'INVALID_RESPONSE'}`);
        consume();
        stop = 'request-error';
        break;
      }
    }
    const remaining = batch.items.length - batch.index;
    if (!remaining && this.trackerSyncBatch === batch) this.trackerSyncBatch = null;
    if (syncCount > 0 && !signal?.aborted) this.lastTrackerSyncTime = moment().unix();
    const result = {
      remaining,
      visited,
      synced: syncCount,
      elapsedMs: Date.now() - started,
      reason: stop || (Date.now() >= until ? 'slice-budget' : remaining ? 'slice-limit' : 'complete')
    };
    logger.info(`下载器 ${this.alias} tracker同步分片: ${syncCount}/${visited}, 剩余=${remaining}, 耗时=${result.elapsedMs}ms, 让出=${result.reason}`);
    return result;
  };

  async pushSpaceAlarm() {
    if (!this.spaceAlarm || this.alarmSpace < this.maindata.freeSpaceOnDisk) return;
    try {
      await this.ntf.spaceAlarm(this);
    } catch (e) {
      logger.error('下载器', this.alias, '\n', e);
    }
  }

  async getFiles(hash) {
    if (this._client.type === 'qBittorrent') {
      return await this.client.getFiles(this.clientUrl, this.cookie, hash);
    }
    if (this._client.type === 'Transmission') {
      for (const t of this.maindata.torrents) {
        if (t.hash === hash) {
          return await this.client.getFiles(this.clientUrl, this.cookie, t.id);
        }
      }
    }
  }

  async setSpeedLimit(hash, type, speed) {
    if (this._client.type === 'qBittorrent') {
      await this.client.setSpeedLimit(this.clientUrl, this.cookie, hash, type, speed);
    }
  }

  async setGlobalSpeedLimit(type, speed) {
    if (this._client.type === 'qBittorrent') {
      await this.client.setGlobalSpeedLimit(this.clientUrl, this.cookie, type, speed);
    }
  }

  async getGlobalSpeedLimit(type) {
    if (this._client.type === 'qBittorrent') {
      return await this.client.getGlobalSpeedLimit(this.clientUrl, this.cookie, type);
    }
    return 0;
  }

  async setFilePriority(hash, id, priority) {
    if (this._client.type === 'qBittorrent') {
      await this.client.setFilePriority(this.clientUrl, this.cookie, hash, id, priority);
    }
  }

  async setTorrentCategory(hash, category) {
    if (this._client.type === 'qBittorrent') {
      await this.client.setTorrentCategory(this.clientUrl, this.cookie, hash, category);
    }
  }

  async resumeTorrent(hash) {
    if (this._client.type === 'qBittorrent') {
      await this.client.resumeTorrent(this.clientUrl, this.cookie, hash);
    }
  }

  async pauseTorrent(hash) {
    if (this._client.type === 'qBittorrent') {
      await this.client.pauseTorrent(this.clientUrl, this.cookie, hash);
    }
  }

  async getLogs(hash) {
    if (this._client.type === 'qBittorrent') {
      return await this.client.getLogs(this.clientUrl, this.cookie, hash);
    }
    return [];
  }

  // 调度获取主数据任务
  async scheduleGetMaindata() {
    try {
      await this.taskQueue.enqueue({
        clientId: this.id,
        action: 'getMaindata'
      });
    } catch (error) {
      logger.error(`调度客户端主数据任务失败: ${this.alias}`, error);
    }
  }

  // 调度自动删种任务
  async scheduleAutoDelete() {
    try {
      await this.taskQueue.enqueue({
        clientId: this.id,
        action: 'autoDelete'
      }, 'high'); // 删种任务使用高优先级
    } catch (error) {
      logger.error(`调度删种任务失败: ${this.alias}`, error);
    }
  }

  // 调度Tracker同步任务
  async scheduleTrackerSync() {
    try {
      await this.taskQueue.enqueue({
        clientId: this.id,
        action: 'trackerSync'
      });
    } catch (error) {
      logger.error(`调度Tracker同步任务失败: ${this.alias}`, error);
    }
  }

  // 调度自动重新汇报任务
  async scheduleAutoReannounce() {
    try {
      await this.taskQueue.enqueue({
        clientId: this.id,
        action: 'autoReannounce'
      });
    } catch (error) {
      logger.error(`调度自动重新汇报任务失败: ${this.alias}`, error);
    }
  }

  // 调度记录任务
  async scheduleRecord() {
    try {
      await this.taskQueue.enqueue({
        clientId: this.id,
        action: 'record'
      });
    } catch (error) {
      logger.error(`调度记录任务失败: ${this.alias}`, error);
    }
  }

  // 调度适配时间刷新任务
  async scheduleFlashFitTime(rule) {
    try {
      const ruleSnapshot = { ...rule };
      if (ruleSnapshot.fitTimeJob) {
        delete ruleSnapshot.fitTimeJob;
      }
      await this.taskQueue.enqueue({
        clientId: this.id,
        action: 'flashFitTime',
        params: { rule: ruleSnapshot }
      });
    } catch (error) {
      logger.error(`调度适配时间刷新任务失败: ${this.alias}`, error);
    }
  }
}
module.exports = Client;
