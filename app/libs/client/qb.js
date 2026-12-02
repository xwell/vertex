const util = require('../util');
const logger = require('../logger');
const url = require('url');
const fs = require('fs');
const maindataDiagnostics = require('../maindata-request-diagnostics');

exports.login = async function (username, clientUrl, password, deadline) {
  deadline = maindataDiagnostics.requestOptions(clientUrl, deadline, 'login');
  const message = {
    url: clientUrl + '/api/v2/auth/login',
    method: 'POST',
    form: {
      username,
      password
    }
  };
  const res = deadline ? await util.requestPromise(message, false, deadline) : await util.requestPromise(message);
  // qBittorrent 5.2.0+ returns 204 No Content with empty body on successful login;
  // older versions return 200 with body "Ok." / "Fails.".
  const loginOk = res.statusCode === 204 || (res.body && res.body.indexOf('Ok') !== -1);
  if (loginOk && res.headers['set-cookie'] && res.headers['set-cookie'][0]) {
    Object.keys(apiVersionCache).forEach(key => {
      if (key.startsWith(clientUrl)) {
        delete apiVersionCache[key];
      }
    });
    return res.headers['set-cookie'][0].substring(0, res.headers['set-cookie'][0].indexOf(';'));
  }
  if (res.body && res.body.indexOf('Fails') !== -1) {
    throw new Error('password is wrong!');
  }
  if (res.statusCode !== 200) {
    throw new Error('StatusCode is ' + res.statusCode);
  }
};

// Guarded actions have one absolute budget across every wire request, including a cold version lookup.
async function actionRequest (message, action, phase) {
  if (!action) return await util.requestPromise(message);
  const deadline = action.request(phase);
  const res = await util.requestPromise({ ...message, timeout: deadline.timeoutMs, followRedirect: false, followAllRedirects: false }, false, deadline);
  const body = String(res?.body ?? '').trim();
  if (![200, 204].includes(res?.statusCode) || (phase === 'version' ? !/^\d+\.\d+(?:\.\d+)*$/.test(body) : !['', 'Ok.'].includes(body))) {
    const err = new Error('unconfirmed qB response'); err.code = 'EQBRESPONSE'; throw err;
  }
  return res;
}

exports.getApiVersion = async function (clientUrl, cookie, action) {
  const message = {
    url: clientUrl + '/api/v2/app/webapiVersion',
    method: 'GET',
    headers: {
      cookie
    }
  };
  const res = await actionRequest(message, action, 'version');
  logger.debug(clientUrl, 'WebAPI version:', res.body);
  return res.body;
};

const apiVersionCache = {};

exports.getCachedApiVersion = async function (clientUrl, cookie, action) {
  const cacheKey = `${clientUrl}:${cookie}`;
  if (apiVersionCache[cacheKey]) {
    return apiVersionCache[cacheKey];
  }
  try {
    const version = await exports.getApiVersion(clientUrl, cookie, action);
    apiVersionCache[cacheKey] = version;
    return version;
  } catch (error) {
    if (action) throw error;
    logger.error('获取API版本失败:', error.message);
    return null;
  }
};

exports.isVersionGreaterThan = function (version, compareVersion) {
  const v1 = version.split('.').map(Number);
  const v2 = compareVersion.split('.').map(Number);
  for (let i = 0; i < Math.max(v1.length, v2.length); i++) {
    const num1 = i < v1.length ? v1[i] : 0;
    const num2 = i < v2.length ? v2[i] : 0;
    if (num1 > num2) return true;
    if (num1 < num2) return false;
  }
  return false;
};

exports.addTorrent = async function (clientUrl, cookie, torrentUrl, isSkipChecking, uploadLimit, downloadLimit, savePath, category, autoTMM, firstLastPiecePrio, paused) {
  const apiVersion = await exports.getCachedApiVersion(clientUrl, cookie);
  const pausedParam = apiVersion && exports.isVersionGreaterThan(apiVersion, '2.9.3') ? 'stopped' : 'paused';

  const message = {
    url: clientUrl + '/api/v2/torrents/add',
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      urls: torrentUrl,
      skip_checking: isSkipChecking + '',
      upLimit: uploadLimit,
      dlLimit: downloadLimit,
      firstLastPiecePrio: firstLastPiecePrio + '',
      [pausedParam]: paused ? 'true' : 'false'
    }
  };
  if (savePath) {
    message.formData.savepath = savePath;
  }
  if (category) {
    message.formData.category = category;
  }
  if (autoTMM) {
    message.formData.autoTMM = '' + autoTMM;
  }
  const res = await util.requestPromise(message);
  logger.debug(clientUrl, '添加种子', torrentUrl, '\n返回信息', { body: res.body, statusCode: res.statusCode });
  return res;
};

exports.addTorrentByTorrentFile = async function (clientUrl, cookie, filepath, isSkipChecking, uploadLimit, downloadLimit, savePath, category, autoTMM, firstLastPiecePrio, paused) {
  const apiVersion = await exports.getCachedApiVersion(clientUrl, cookie);
  const pausedParam = apiVersion && exports.isVersionGreaterThan(apiVersion, '2.9.3') ? 'stopped' : 'paused';

  const message = {
    url: clientUrl + '/api/v2/torrents/add',
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      torrents: fs.createReadStream(filepath),
      skip_checking: isSkipChecking + '',
      upLimit: uploadLimit,
      dlLimit: downloadLimit,
      firstLastPiecePrio: firstLastPiecePrio + '',
      [pausedParam]: paused ? 'true' : 'false'
    }
  };
  if (savePath) {
    message.formData.savepath = savePath;
  }
  if (category) {
    message.formData.category = category;
  }
  if (autoTMM) {
    message.formData.autoTMM = '' + autoTMM;
  }
  const res = await util.requestPromise(message);
  logger.debug(clientUrl, '添加种子', filepath, '\n返回信息', { body: res.body, statusCode: res.statusCode });
  return res;
};

exports.addTorrentTag = async function (clientUrl, cookie, hash, tag) {
  const message = {
    url: clientUrl + '/api/v2/torrents/addTags',
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      hashes: hash,
      tags: tag
    }
  };
  const res = await util.requestPromise(message);
  return res;
};

exports.deleteTorrent = async function (clientUrl, cookie, hash, isDeleteFiles, action) {
  await exports.pauseTorrent(clientUrl, cookie, hash, action);
  const message = {
    url: clientUrl + '/api/v2/torrents/delete',
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      hashes: hash,
      deleteFiles: isDeleteFiles + ''
    }
  };
  const res = await actionRequest(message, action, 'delete');
  logger.debug(clientUrl, '删除种子', hash, '删除种子文件: ', isDeleteFiles, '\n返回信息', { body: res.body, statusCode: res.statusCode });
  return res;
};

exports.reannounceTorrent = async (clientUrl, cookie, hash, action) => {
  const message = {
    url: clientUrl + '/api/v2/torrents/reannounce',
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      hashes: hash
    }
  };
  return await actionRequest(message, action, 'reannounce');
};

exports.resumeTorrent = async (clientUrl, cookie, hash) => {
  let endpoint = '/api/v2/torrents/resume';
  const apiVersion = await exports.getCachedApiVersion(clientUrl, cookie);
  if (apiVersion && exports.isVersionGreaterThan(apiVersion, '2.9.3')) {
    endpoint = '/api/v2/torrents/start';
  }
  const message = {
    url: clientUrl + endpoint,
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      hashes: hash
    }
  };
  const res = await util.requestPromise(message);
  return res;
};

exports.pauseTorrent = async (clientUrl, cookie, hash, action) => {
  let endpoint = '/api/v2/torrents/pause';
  const apiVersion = await exports.getCachedApiVersion(clientUrl, cookie, action);
  if (apiVersion && exports.isVersionGreaterThan(apiVersion, '2.9.3')) {
    endpoint = '/api/v2/torrents/stop';
  }
  const message = {
    url: clientUrl + endpoint,
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      hashes: hash
    }
  };
  return await actionRequest(message, action, 'pause');
};

exports.getTrackerList = async (clientUrl, cookie, hash, deadline = null) => {
  const message = {
    url: clientUrl + `/api/v2/torrents/trackers?hash=${hash}`,
    headers: {
      cookie
    }
  };
  if (deadline) message.timeout = deadline.timeoutMs;
  // Downloader JSON APIs must not fall back to a browser outside the request budget.
  return await util.requestPromise(message, false, deadline);
};

exports.getFiles = async (clientUrl, cookie, hash) => {
  const message = {
    url: clientUrl + `/api/v2/torrents/files?hash=${hash}`,
    headers: {
      cookie
    }
  };
  const res = await util.requestPromise(message);
  return JSON.parse(res.body);
};

exports.getLogs = async (clientUrl, cookie) => {
  const message = {
    url: clientUrl + '/api/v2/log/main',
    headers: {
      cookie
    }
  };
  const res = await util.requestPromise(message);
  return JSON.parse(res.body);
};

exports.setSpeedLimit = async (clientUrl, cookie, hash, type, speed) => {
  const message = {
    url: clientUrl + `/api/v2/torrents/set${type === 'upload' ? 'Upload' : 'Download'}Limit`,
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      hashes: hash,
      limit: speed + ''
    }
  };
  const res = await util.requestPromise(message);
  return res;
};

exports.setGlobalSpeedLimit = async (clientUrl, cookie, type, speed) => {
  const message = {
    url: clientUrl + `/api/v2/transfer/set${type === 'upload' ? 'Upload' : 'Download'}Limit`,
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      limit: speed + ''
    }
  };
  const res = await util.requestPromise(message);
  return res;
};

exports.getGlobalSpeedLimit = async (clientUrl, cookie, type) => {
  const message = {
    url: clientUrl + `/api/v2/transfer/${type}Limit`,
    method: 'GET',
    headers: {
      cookie
    }
  };
  const res = await util.requestPromise(message);
  return res.body;
};

exports.setFilePriority = async (clientUrl, cookie, hash, id, priority) => {
  const message = {
    url: clientUrl + '/api/v2/torrents/filePrio',
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      hash: hash,
      id: id,
      priority: priority
    }
  };
  const res = await util.requestPromise(message);
  return res;
};

exports.setTorrentCategory = async function (clientUrl, cookie, hash, category) {
  const message = {
    url: clientUrl + '/api/v2/torrents/setCategory',
    method: 'POST',
    headers: {
      cookie
    },
    formData: {
      hashes: hash,
      category: category
    }
  };
  const res = await util.requestPromise(message);
  return res;
};

exports.getMaindata = async function (clientUrl, cookie, deadline) {
  deadline = maindataDiagnostics.requestOptions(clientUrl, deadline, 'main-get');
  const option = {
    url: clientUrl + '/api/v2/sync/maindata',
    headers: {
      cookie
    }
  };
  let res = deadline ? await util.requestPromise(option, false, deadline) : await util.requestPromise(option);
  
  // 检查响应是否需要重新登录
  if (res.statusCode === 403 || (res.body && res.body.startsWith('Forbidden'))) {
    return 'Unauthorized';
  }
  
  // 检查响应是否为有效JSON
  if (!res.body) {
    throw new Error('Empty response from qBittorrent API');
  }
  
  let parsedResponse;
  try {
    parsedResponse = JSON.parse(res.body);
  } catch (error) {
    throw new Error(`Invalid JSON response from qBittorrent: ${res.body.substring(0, 100)}...`);
  }
  
  const serverFilter = {
    allTimeUpload: 'alltime_ul',
    allTimeDownload: 'alltime_dl',
    uploadSpeed: 'up_info_speed',
    downloadSpeed: 'dl_info_speed',
    freeSpaceOnDisk: 'free_space_on_disk',
    queuedIO: 'queued_io_jobs',
    readCacheOverload: 'read_cache_overload',
    writeCacheOverload: 'write_cache_overload'
  };
  const torrentFilter = {
    availability: 'availability',
    name: 'name',
    uploadSpeed: 'upspeed',
    downloadSpeed: 'dlspeed',
    size: 'size',
    totalSize: 'total_size',
    progress: 'progress',
    tracker: 'tracker',
    completed: 'completed',
    uploaded: 'uploaded',
    downloaded: 'downloaded',
    ratio: 'ratio',
    category: 'category',
    state: 'state',
    addedTime: 'added_on',
    completedTime: 'completion_on',
    savePath: 'save_path',
    seeder: 'num_seeds',
    leecher: 'num_leechs',
    totalSeeder: 'num_complete',
    totalLeecher: 'num_incomplete',
    tags: 'tags'
  };
  const maindata = {
    torrents: []
  };
  res = parsedResponse;
  for (const k in serverFilter) {
    maindata[k] = res.server_state[serverFilter[k]];
  }
  maindata.readCacheOverload = +maindata.readCacheOverload;
  maindata.writeCacheOverload = +maindata.writeCacheOverload;
  maindata.serverState = { ...res.server_state };
  for (const k in res.torrents) {
    const torrent = {};
    torrent.hash = k;
    for (const kk in torrentFilter) {
      torrent[kk] = res.torrents[k][torrentFilter[kk]];
    }
    torrent.originProp = { ...res.torrents[k] };
    torrent.tracker = torrent.tracker ? new url.URL(torrent.tracker).hostname : '';
    maindata.torrents.push(torrent);
  }
  return maindata;
};
