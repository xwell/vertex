const { performance } = require('perf_hooks');

const transientCodes = new Set(['EAI_AGAIN', 'ECONNRESET', 'ECONNREFUSED', 'EPIPE', 'ETIMEDOUT',
  'ESOCKETTIMEDOUT', 'ERR_STREAM_PREMATURE_CLOSE', 'RSS_TRUNCATED_RESPONSE']);
const transientStatuses = new Set([408, 500, 502, 503, 504, 522]);

function markRetryable (error) {
  error.code = 'RSS_TRUNCATED_RESPONSE';
  return error;
}

function checkStatus (response, label) {
  if (response.statusCode < 200 || response.statusCode >= 300) {
    const error = new Error(`${label}: HTTP ${response.statusCode}`);
    // Do not retry authorization failures, rate limits or a server-specified delay.
    error.retryable = transientStatuses.has(response.statusCode) && !response.headers?.['retry-after'];
    throw error;
  }
}

async function retryRead (read, sleep, delays = [5000, 10000]) {
  // All direct HTTP attempts share the existing two-minute request budget.
  const deadline = performance.now() + 120000;
  for (let i = 0; ; i++) {
    try {
      return await read({ timeoutMs: Math.max(1, Math.floor(deadline - performance.now())) });
    } catch (error) {
      const delay = delays[i];
      if (!(error.retryable || transientCodes.has(error.code)) || delay === undefined ||
          performance.now() + delay >= deadline) throw error;
      await sleep(delay);
      if (performance.now() >= deadline) throw error;
    }
  }
}

module.exports = { checkStatus, markRetryable, retryRead };
