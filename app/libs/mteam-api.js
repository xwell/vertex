const { performance } = require('perf_hooks');
const logger = require('./logger');

const requestIntervalMs = 4000;
const totalBudgetMs = 60000;
const maxAttempts = 5;
let nextRequestAt = 0;

function apiError (message, code) {
  const error = new Error(`M-Team API ${message}`);
  error.code = code;
  return error;
}

function retryAfterMs (headers) {
  const value = headers?.['retry-after'];
  if (typeof value !== 'string') return 0;
  if (/^\d+$/.test(value)) {
    const ms = Number(value) * 1000;
    return Number.isSafeInteger(ms) ? ms : 0;
  }
  return Math.max(0, Date.parse(value) - Date.now()) || 0;
}

async function waitForSlot (deadline, notBefore, sleep) {
  for (;;) {
    const now = performance.now();
    const earliest = Math.max(now, nextRequestAt, notBefore);
    if (earliest >= deadline) throw apiError('等待超过请求预算', 'MTEAM_DEADLINE');
    if (earliest === now) {
      // Reserve synchronously; another site refresh or RSS scrape must wait too.
      nextRequestAt = now + requestIntervalMs;
      return;
    }
    await sleep(Math.ceil(earliest - now));
  }
}

module.exports = async function requestMTeam (apiKey, path, data, { form = false, retryInvalidJson = true } = {}) {
  // util loads scrape on startup. Resolve it only after both modules have initialized.
  const util = require('./util');
  const deadline = performance.now() + totalBudgetMs;
  let notBefore = 0;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    await waitForSlot(deadline, notBefore, util.sleep);
    const timeoutMs = Math.floor(deadline - performance.now());
    if (timeoutMs <= 0) throw apiError('等待超过请求预算', 'MTEAM_DEADLINE');
    let response;
    try {
      response = await util.requestPromise({
        url: `https://api.m-team.cc${path}`,
        method: 'POST',
        headers: { 'x-api-key': apiKey },
        ...(form ? { formData: data } : { body: data }),
        json: true
      }, false, { timeoutMs });
    } catch (error) {
      throw apiError('请求失败', /^[A-Z0-9_]+$/.test(error?.code || '') ? error.code : 'MTEAM_REQUEST');
    }
    const status = response.statusCode;
    if (Number.isInteger(status) && (status < 200 || status >= 300) && status !== 429) {
      throw apiError(`请求失败: HTTP ${status}`, 'MTEAM_HTTP');
    }
    let body = response.body;
    if (typeof body === 'string') {
      try { body = JSON.parse(body); } catch { body = null; }
    }
    const now = performance.now();
    if (status === 429 || String(body?.code) === '4') {
      const delay = Math.max(attempt * 10000, retryAfterMs(response.headers));
      nextRequestAt = Math.max(nextRequestAt, now + delay);
      if (attempt === maxAttempts || nextRequestAt >= deadline) throw apiError('限流，无法在预算内重试', 'MTEAM_RATE_LIMIT');
      logger.info(`M-Team API 限流，等待后重试 (${attempt}/${maxAttempts})`);
    } else if (!body || typeof body !== 'object' || Array.isArray(body)) {
      notBefore = now + 5000;
      if (!retryInvalidJson || attempt === maxAttempts || notBefore >= deadline) throw apiError('JSON 响应不完整', 'MTEAM_INVALID_JSON');
      logger.info(`M-Team API JSON 响应不完整，等待后重试 (${attempt}/${maxAttempts})`);
    } else {
      if (body.data == null) throw apiError('响应缺少数据，请检查 API Key 和权限', 'MTEAM_NO_DATA');
      return body.data;
    }
  }
};
