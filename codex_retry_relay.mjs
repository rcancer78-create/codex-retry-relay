// Local retrying relay for the Codex backend.
//
// Why: when the upstream pool for this account is saturated it answers
// "server_is_overloaded" and asks to wait ~6 minutes (retry-after ~350 s).
// The stock client honours that literally, so one turn becomes many minutes
// of "Думаю" with zero bytes in the UI. This relay retries quickly instead.
//
// Transport: plain HTTP + SSE only (POST /responses). The client must run with
// supports_websockets = false; WebSocket upgrades are refused with 501.
//
// How a request is handled:
//   * the response head is held back until the first event that carries model output
//     (response.output_*, reasoning, ...). Known service events (created, in_progress,
//     queued, metadata) and unknown ones are buffered; an overload error among them
//     triggers a new attempt that the client never sees;
//   * overload is decided by the error *code* (server_is_overloaded, service_unavailable_error);
//     message text is only a fallback when the error carries no code at all;
//   * HTTP 429 route_rate_limit_exceeded with a positive Retry-After pauses POST /responses.
//     Other rate limits go to the client with their Retry-After.
//   * non-SSE responses (GET /models JSON) are streamed straight through;
//   * when the budget is exhausted the client gets the buffered service events plus the
//     genuine upstream error frame, so it fails fast instead of waiting 6 minutes.
//
// usage: node codex_retry_relay.mjs [--port 8787] [--max 15] [--hold 180] [--idle 300] [--rotate] [--rotate-every 3]
//                                   [--prelude-events 32] [--prelude-bytes 131072] [--parallel 1] [--hedge-delay 0]
//                                   [--hedge-rpm 0] [--hedge-after 1] [--hedge-before 0] [--prelude-idle 0]
//                                   [--up URL] [--proxy URL]
// --parallel N: up to N attempts of a model call in flight at once; the first with model output is streamed,
//   the rest are aborted. --max then counts rounds (N×max attempts). --hedge-delay: extra attempts start this much later.
// --hedge-rpm N (with --parallel 1): after --hedge-after refusals of a call, send one extra copy next to the
//   running attempt, but only while fewer than N model calls left in the last minute and nothing is queued (0 = off).
//   Extra copies are not counted against --max. Every copy is real upstream traffic and may count towards usage.
// --hedge-before N: with --hedge-rpm and --parallel 1, send one spare copy on the first attempt after N ms
//   without model output, before any refusal (0 = off). This is deliberately opt-in because the copy is real
//   upstream traffic and may count towards usage.
// --proxy URL: route all upstream requests through an HTTP/HTTPS proxy (e.g. http://user:pass@host:port).
// Invalid arguments: message in relay.log, exit code 2.
// Budget: gives up as soon as EITHER --max attempts OR --hold seconds is exceeded;
// --hold also bounds a single attempt that hangs before the first content event.
// --idle: once output has started, abort if no bytes arrive for this many seconds (0 = off).
// Model rotation is OFF by default (it silently swaps the model you picked); --rotate enables it.
import { once } from 'node:events';
import { AsyncLocalStorage } from 'node:async_hooks';
import { subscribe } from 'node:diagnostics_channel';
import { ModelQueue, ModelsCache, modelsKey } from './relay_policy.mjs';
import { RelayTelemetry } from './relay_ui.mjs';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import tls from 'node:tls';
import zlib from 'node:zlib';
import { Readable } from 'node:stream';
import { promisify } from 'node:util';
import { randomUUID, randomBytes, createHmac } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const argv = process.argv.slice(2);
const arg = (name, def) => {
  const i = argv.indexOf('--' + name);
  return i === -1 ? def : argv[i + 1];
};
const has = (name) => argv.includes('--' + name);
if (has('help')) {
  console.log(`usage: node codex_retry_relay.mjs [options]
  --port N              loopback port (default 8787)
  --up URL              upstream base URL
  --proxy URL           HTTP or HTTPS proxy URL
  --max N               sequential attempt budget (default 15)
  --hold SEC            total pre-output budget in seconds (default 240)
  --idle SEC            post-output idle timeout in seconds, 0 = off (default 300)
  --parallel N          concurrent attempts, 1..4 (default 1)
  --hedge-delay MS      delay before additional parallel attempts (default 0)
  --hedge-rpm N         spare-copy RPM limit, 0 = off (default 0)
  --hedge-after N       refusals before a spare copy (default 1)
  --hedge-before MS     spare copy after pre-output silence on the first attempt, 0 = off (default 0)
  --prelude-events N    maximum buffered pre-output SSE events (default 32)
  --prelude-bytes N     maximum buffered pre-output bytes (default 131072)
  --prelude-idle SEC    pre-output SSE silence before retry in seconds, 0 = off (default 0)
  --max-rpm N           sliding model-call RPM limit, 0 = off (default 19)
  --headers-timeout SEC upstream header timeout, 0 = off (default 15)
  --attempt-timeout SEC first-output timeout, 0 = off (default 30)
  --body-limit N        inbound request body limit in bytes (default 67108864)
  --frame-limit N       diagnostic SSE frame limit in bytes (default 8388608)
  --retry-burst N       shared retry token capacity (default 30)
  --respect-retry-after honor retry hints for retryable overload responses
  --models-ttl SEC      /models cache TTL in seconds, 0 = off (default 180)
  --gzip-post           gzip-compress large POST /responses bodies
  --suppress-models-etag remove x-models-etag from POST responses
  --rotate              opt in to built-in model rotation
  --no-rotate           disable model rotation
  --rotate-every N      attempts between model rotations (default 3)
  --help                show this help and exit`);
  process.exit(0);
}

// Bad arguments exit with code 2 (not 0): the supervisor treats 0 as "port already taken, stop",
// so a typo would otherwise leave the relay silently down. Non-zero makes it retry every 3 s, visibly.
const badArgs = [];
const intArg = (name, def, min, max = Number.MAX_SAFE_INTEGER) => {
  const raw = arg(name, String(def));
  const n = Number(raw);
  if (raw === undefined || !/^\d+$/.test(String(raw).trim()) || n < min || n > max) {
    badArgs.push(`--${name} ${raw ?? '(missing value)'}: expected an integer ${min}..${max}`);
    return def;
  }
  return n;
};
const INT_RULES = {
  maxRpm: [0, 10000],
  headersTimeout: [0, 86400],
  attemptTimeout: [0, 86400],
  modelsTtl: [0, 3600],
  max: [1, 1000],
  hold: [1, 3600],
  idle: [0, 86400],
  preludeIdle: [0, 86400],
  parallel: [1, 4],
  hedgeDelay: [0, 60000],
  hedgeRpm: [0, 10000],
  hedgeAfter: [0, 100],
  hedgeBefore: [0, 60000],
  rotateEvery: [1, 100],
  retryBurst: [1, 10000],
};
const PORT = intArg('port', 8787, 1, 65535);
let MAX_RPM = intArg('max-rpm', 19, ...INT_RULES.maxRpm);
let HEADER_TIMEOUT = intArg('headers-timeout', 15, ...INT_RULES.headersTimeout);
let ATTEMPT_TIMEOUT = intArg('attempt-timeout', 30, ...INT_RULES.attemptTimeout);
let SUPPRESS_MODELS_ETAG = has('suppress-models-etag');
let GZIP_POST = has('gzip-post');
const gzip = promisify(zlib.gzip);
let MODELS_TTL = intArg('models-ttl', 180, ...INT_RULES.modelsTtl);
const queue = new ModelQueue(MAX_RPM);
const modelsCache = new ModelsCache(MODELS_TTL);
let MAX = intArg('max', 15, ...INT_RULES.max);
let HOLD = intArg('hold', 240, ...INT_RULES.hold);
let ROTATE_EVERY = intArg('rotate-every', 3, ...INT_RULES.rotateEvery);
// after the first output event: abort if the upstream sends nothing for this many seconds (0 = off)
let IDLE = intArg('idle', 300, ...INT_RULES.idle);
let ROTATE = has('rotate') && !has('no-rotate');
// model calls: how many attempts may be in flight at once (1 = one after another); the first with output wins
let PARALLEL = intArg('parallel', 1, ...INT_RULES.parallel);
// extra parallel attempts start this many ms after the first (0 = all at once)
let HEDGE_DELAY = intArg('hedge-delay', 0, ...INT_RULES.hedgeDelay);
// adaptive second copy: allowed only below this many sends per minute (0 = off) and after this many refusals
let HEDGE_RPM = intArg('hedge-rpm', 0, ...INT_RULES.hedgeRpm);
let HEDGE_AFTER = intArg('hedge-after', 1, ...INT_RULES.hedgeAfter);
// speculative spare copy after this many ms without model output (0 = off)
let HEDGE_BEFORE = intArg('hedge-before', 0, ...INT_RULES.hedgeBefore);
const BODY_LIMIT = intArg('body-limit', 64 * 1024 * 1024, 1024, 512 * 1024 * 1024);
const FRAME_LIMIT = intArg('frame-limit', 8 * 1024 * 1024, 1024, 64 * 1024 * 1024);
let RESPECT_AFTER = has('respect-retry-after');
let RETRY_BURST = intArg('retry-burst', 30, ...INT_RULES.retryBurst);
// Shared across chats. Initial requests never spend tokens.
let tokens = RETRY_BURST, refillAt = performance.now();
function takeRetryToken() {
  const now = performance.now();
  tokens = Math.min(RETRY_BURST, tokens + (now - refillAt) / 1000);
  refillAt = now;
  if (tokens < 1) return false;
  tokens--;
  return true;
}

// Assign sequence numbers at dispatch, before requests can finish out of order.
const runId = randomUUID().slice(0, 12);
let activeSince = null;
let sequence = 0, previousStart = null, lastDecision = null;
const pendingDecisions = new Set();
const REGIME_WINDOW_MS = 5 * 60_000;
const REGIME_MAX_SAMPLES = 20;
const REGIME_MIN_SAMPLES = 10;
const CALM_OVERLOAD_THRESHOLD = 0.2;
const recentOutcomes = [];
function recordOutcome(at, overload) {
  recentOutcomes.push({ at, overload });
  const cutoff = at - REGIME_WINDOW_MS;
  while (recentOutcomes.length > REGIME_MAX_SAMPLES || (recentOutcomes.length && recentOutcomes[0].at < cutoff)) {
    recentOutcomes.shift();
  }
}
function regimeStats(now = Date.now()) {
  const cutoff = now - REGIME_WINDOW_MS;
  while (recentOutcomes.length && recentOutcomes[0].at < cutoff) recentOutcomes.shift();
  const n = recentOutcomes.length;
  if (!n) return { n: 0, overloadPct: null, calm: false };
  const ov = recentOutcomes.reduce((sum, x) => sum + (x.overload ? 1 : 0), 0);
  const ratio = ov / n;
  return { n, overloadPct: Math.round(ratio * 1000) / 10, calm: n >= REGIME_MIN_SAMPLES && ratio < CALM_OVERLOAD_THRESHOLD };
}
function effectiveHeadersTimeoutSec(baseSec, rawBytes, attemptTimeoutSec) {
  if (!baseSec) return 0;
  if (rawBytes <= 256 * 1024) return baseSec;
  const extraSteps = Math.ceil((rawBytes - 256 * 1024) / (512 * 1024));
  const scaled = baseSec + extraSteps * 5;
  const cap = attemptTimeoutSec ? Math.min(baseSec * 2, attemptTimeoutSec) : baseSec * 2;
  return Math.max(baseSec, Math.min(scaled, cap));
}
function startObservation(requestId, n, model, bytes, started) {
  const seq = ++sequence;
  if (previousStart === null || started - previousStart >= 300000 || started < previousStart) activeSince = started;
  const record = {
    run: runId, seq, request_id: requestId, attempt: n, model, bytes, started,
    active_ms: started - activeSince,
    pending: pendingDecisions.size, gap_ms: previousStart === null ? null : started - previousStart,
    previous_seq: lastDecision?.seq ?? null,
    decision_gap_ms: lastDecision ? started - lastDecision.at : null,
  };
  previousStart = started;
  pendingDecisions.add(seq);
  return record;
}

let proxyFailure = null;
function permanentFailure(e) {
  const code = e.cause?.code || e.code || '';
  if ([402, 403, 407].includes(e.proxyStatus)) {
    const key = 'proxy_connect_' + e.proxyStatus;
    const now = Date.now();
    if (proxyFailure?.key !== key || now - proxyFailure.start >= 30000)
      proxyFailure = { key, start: now, count: 0, until: 0 };
    if (++proxyFailure.count >= 3) proxyFailure.until = now + 30000;
    return key;
  }
  if (/CERT|SELF_SIGNED|UNABLE_TO_VERIFY|UNABLE_TO_GET_ISSUER|ERR_TLS|ERR_SSL/.test(code)) return code;
  return null;
}
const ROTATION = ['gpt-6.2-sol', 'gpt-6.1-terra', 'gpt-6-luna', 'gpt-6.1-sol', 'gpt-6-astra', 'gpt-5.6-luna'];
// safety valve: if this many service/unknown events (or bytes) pile up before any model output,
// stop holding them back and start streaming (a new content event type must not wait for --hold)
const PRELUDE_MAX_EVENTS = intArg('prelude-events', 32, 1);
const PRELUDE_MAX_BYTES = intArg('prelude-bytes', 128 * 1024, 1024, 1024 * 1024);   // counts ALL held bytes, incl. an unfinished frame
// abort a model attempt if no non-heartbeat SSE event arrives for this many seconds before output (0 = off)
let PRELUDE_IDLE = intArg('prelude-idle', 0, ...INT_RULES.preludeIdle);
// an overload that took this long already cost its wait: retry at once instead of sleeping on top of it
const SLOW_FAIL_MS = 2000;

let UP;
try {
  UP = new URL(arg('up', 'https://chatgpt.com/backend-api/codex'));
  if (UP.protocol !== 'https:' && UP.protocol !== 'http:') throw new Error('not http(s)');
} catch (e) {
  badArgs.push(`--up ${arg('up')}: ${e.message}`);
}
function parseProxySpec(rawProxy) {
  if (rawProxy === null || rawProxy === undefined || String(rawProxy).trim() === '') {
    return { proxy: null, safe: null, auth: null, raw: null };
  }
  const s = String(rawProxy).trim();
  if (s.startsWith('--')) throw new Error('missing value');
  const normalized = /^[a-z][a-z0-9+.-]*:\/\//i.test(s) ? s : `http://${s}`;
  const u = new URL(normalized);
  if (u.protocol !== 'http:' && u.protocol !== 'https:') throw new Error('not http(s)');
  if (!u.hostname) throw new Error('missing host');
  const safe = `${u.protocol}//${u.username || u.password ? '***@' : ''}${u.host}`;
  const auth = (u.username || u.password)
    ? 'Basic ' + Buffer.from(`${decodeURIComponent(u.username)}:${decodeURIComponent(u.password)}`).toString('base64')
    : null;
  return { proxy: u, safe, auth, raw: u.href };
}
let PROXY = null;
let PROXY_SAFE = null;
let PROXY_AUTH = null;
let PROXY_RAW = null;
if (has('proxy')) {
  const rawProxy = arg('proxy', undefined);
  try {
    if (!rawProxy || rawProxy.startsWith('--')) throw new Error('missing value');
    const p = parseProxySpec(rawProxy);
    PROXY = p.proxy; PROXY_SAFE = p.safe; PROXY_AUTH = p.auth; PROXY_RAW = p.raw;
  } catch (e) {
    badArgs.push(`--proxy ${rawProxy ?? '(missing value)'}: ${e.message}`);
    PROXY = null;
  }
}
const KNOWN = new Set(['gzip-post', 'suppress-models-etag', 'max-rpm', 'headers-timeout', 'attempt-timeout', 'models-ttl', 'body-limit', 'frame-limit', 'retry-burst', 'respect-retry-after', 'port', 'max', 'hold', 'rotate-every', 'idle', 'prelude-events', 'prelude-bytes', 'prelude-idle', 'up', 'proxy', 'rotate', 'no-rotate', 'parallel', 'hedge-delay', 'hedge-rpm', 'hedge-after', 'hedge-before']);
for (const a of argv) if (a.startsWith('--') && !KNOWN.has(a.slice(2))) badArgs.push(`unknown option ${a}`);
const UP_PREFIX = UP?.pathname.replace(/\/$/, '');

const HERE = path.dirname(fileURLToPath(import.meta.url)) + path.sep;
const LOG = HERE + 'relay.log';
const LOG_LIMIT = 2 * 1024 * 1024;
const RETENTION_MS = 72 * 3600000;
const LOG_ARCHIVE_RE = /^relay\.log\.(?:1|\d{13})$/;
function rotateLogsSync() {
  const now = Date.now();
  fs.renameSync(LOG, LOG + '.' + now);
  for (const name of fs.readdirSync(HERE)) {
    if (!LOG_ARCHIVE_RE.test(name)) continue;
    const file = path.join(HERE, name);
    try {
      const info = fs.lstatSync(file);
      if (info.isFile() && now - info.mtimeMs > RETENTION_MS) fs.unlinkSync(file);
    } catch {}
  }
}
async function rotateLogs() {
  const now = Date.now();
  await fs.promises.rename(LOG, LOG + '.' + now);
  for (const name of await fs.promises.readdir(HERE)) {
    if (!LOG_ARCHIVE_RE.test(name)) continue;
    const file = path.join(HERE, name);
    try {
      const info = await fs.promises.lstat(file);
      if (info.isFile() && now - info.mtimeMs > RETENTION_MS) await fs.promises.unlink(file);
    } catch {}
  }
}

// local time with the UTC offset, e.g. "2026-12-11 16:20:05+10:00"
const stamp = () => {
  const d = new Date();
  const p = (n) => String(n).padStart(2, '0');
  const off = -d.getTimezoneOffset();
  const sign = off >= 0 ? '+' : '-';
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}` +
    `${sign}${p(Math.floor(Math.abs(off) / 60))}:${p(Math.abs(off) % 60)}`;
};
let telemetry = null;
// Buffer file writes off the hot path: append batches asynchronously, retain a
// synchronous flush for startup errors and process exit.
let logBuffer = '';
let logInflight = '';
let logFlushQueued = false;
let logFlushing = false;
function scheduleLogFlush() {
  if (logFlushQueued) return;
  logFlushQueued = true;
  setImmediate(flushLogs);
}
async function flushLogs() {
  logFlushQueued = false;
  if (logFlushing || !logBuffer) return;
  logFlushing = true;
  const batch = logBuffer;
  logBuffer = '';
  logInflight = batch;
  try {
    let rotate = false;
    try { rotate = (await fs.promises.stat(LOG)).size > LOG_LIMIT; } catch {}
    if (rotate) { try { await rotateLogs(); } catch {} }
    await fs.promises.appendFile(LOG, batch, 'utf8');
  } catch {}
  logInflight = '';
  logFlushing = false;
  if (logBuffer) scheduleLogFlush();
}
function flushLogsSync() {
  const batch = logInflight + logBuffer;
  if (!batch) return;
  logInflight = '';
  logBuffer = '';
  try { if (fs.statSync(LOG).size > LOG_LIMIT) rotateLogsSync(); } catch {}
  try { fs.appendFileSync(LOG, batch, 'utf8'); } catch {}
}
const log = (s) => {
  const line = stamp() + ' ' + s;
  telemetry?.onLog(line);
  console.log(line);
  logBuffer += line + '\n';
  scheduleLogFlush();
};
// Keep this helper above startup/configuration error paths. A malformed saved
// config must be reported and ignored, rather than triggering a TDZ error
// while the module is still being initialized.
const errText = (e) => `${e?.name || 'Error'}: ${e?.message || e}` + (e?.cause ? ` (cause: ${e.cause.code || e.cause.message || e.cause})` : '');
if (badArgs.length) {
  log('invalid arguments, exiting with code 2: ' + badArgs.join('; '));
  flushLogsSync();
  process.exit(2);
}
const STARTED_AT = Date.now();
const CONFIG_PATH = HERE + 'relay.config.json';
const CLI_DEFAULTS = {
  maxRpm: MAX_RPM, headersTimeout: HEADER_TIMEOUT, attemptTimeout: ATTEMPT_TIMEOUT,
  modelsTtl: MODELS_TTL, suppressModelsEtag: SUPPRESS_MODELS_ETAG, gzipPost: GZIP_POST,
  max: MAX, hold: HOLD, idle: IDLE, preludeIdle: PRELUDE_IDLE, parallel: PARALLEL, hedgeDelay: HEDGE_DELAY,
    hedgeRpm: HEDGE_RPM, hedgeAfter: HEDGE_AFTER, hedgeBefore: HEDGE_BEFORE,
  rotate: ROTATE, rotateEvery: ROTATE_EVERY, respectRetryAfter: RESPECT_AFTER,
  retryBurst: RETRY_BURST, proxy: PROXY_RAW,
};

function currentConfigSnapshot() {
  return {
    port: PORT, up: UP.href, proxy: PROXY_SAFE, hasProxyAuth: Boolean(PROXY_AUTH),
    maxRpm: MAX_RPM, headersTimeout: HEADER_TIMEOUT, attemptTimeout: ATTEMPT_TIMEOUT,
    modelsTtl: MODELS_TTL, suppressModelsEtag: SUPPRESS_MODELS_ETAG, gzipPost: GZIP_POST,
    max: MAX, hold: HOLD, idle: IDLE, preludeIdle: PRELUDE_IDLE, parallel: PARALLEL, hedgeDelay: HEDGE_DELAY,
    hedgeRpm: HEDGE_RPM, hedgeAfter: HEDGE_AFTER, hedgeBefore: HEDGE_BEFORE,
    rotate: ROTATE, rotateEvery: ROTATE_EVERY, respectRetryAfter: RESPECT_AFTER,
    retryBurst: RETRY_BURST, pid: process.pid, startedAt: STARTED_AT,
    hasSavedConfig: fs.existsSync(CONFIG_PATH),
  };
}

const BOOL_KEYS = new Set(['suppressModelsEtag', 'gzipPost', 'rotate', 'respectRetryAfter']);
const hedgeBeforeIgnored = () => HEDGE_BEFORE > 0 && (!HEDGE_RPM || PARALLEL > 1);
const hedgeBeforeWarning = () => `warning: hedgeBefore=${HEDGE_BEFORE}ms is ignored (requires hedgeRpm > 0 and parallel = 1)`;

function applyConfig(patch, { persist = true, silent = false } = {}) {
  if (!patch || typeof patch !== 'object' || Array.isArray(patch)) {
    return { ok: false, errors: ['Expected a JSON object'] };
  }
  const errors = [];
  const next = {
    maxRpm: MAX_RPM, headersTimeout: HEADER_TIMEOUT, attemptTimeout: ATTEMPT_TIMEOUT,
    modelsTtl: MODELS_TTL, suppressModelsEtag: SUPPRESS_MODELS_ETAG, gzipPost: GZIP_POST,
    max: MAX, hold: HOLD, idle: IDLE, preludeIdle: PRELUDE_IDLE, parallel: PARALLEL, hedgeDelay: HEDGE_DELAY,
    hedgeRpm: HEDGE_RPM, hedgeAfter: HEDGE_AFTER, hedgeBefore: HEDGE_BEFORE,
    rotate: ROTATE, rotateEvery: ROTATE_EVERY, respectRetryAfter: RESPECT_AFTER,
    retryBurst: RETRY_BURST,
  };
  for (const [k, [min, max]] of Object.entries(INT_RULES)) {
    if (!(k in patch)) continue;
    const n = patch[k];
    if (typeof n !== 'number' || !Number.isInteger(n) || n < min || n > max) {
      errors.push(`${k}: expected integer ${min}..${max}`);
    } else {
      next[k] = n;
    }
  }
  for (const k of BOOL_KEYS) {
    if (!(k in patch)) continue;
    if (typeof patch[k] !== 'boolean') errors.push(`${k}: expected boolean`);
    else next[k] = patch[k];
  }
  let nextProxy = { proxy: PROXY, safe: PROXY_SAFE, auth: PROXY_AUTH, raw: PROXY_RAW };
  if ('proxy' in patch && patch.proxy !== '__KEEP__') {
    try {
      nextProxy = parseProxySpec(patch.proxy);
    } catch (e) {
      errors.push(`proxy: ${e.message}`);
    }
  }
  if (errors.length) return { ok: false, errors };

  const proxyChanged = nextProxy.raw !== PROXY_RAW;
  MAX_RPM = next.maxRpm;
  HEADER_TIMEOUT = next.headersTimeout;
  ATTEMPT_TIMEOUT = next.attemptTimeout;
  MODELS_TTL = next.modelsTtl;
  SUPPRESS_MODELS_ETAG = next.suppressModelsEtag;
  GZIP_POST = next.gzipPost;
  MAX = next.max;
  HOLD = next.hold;
  IDLE = next.idle;
  PRELUDE_IDLE = next.preludeIdle;
  PARALLEL = next.parallel;
  HEDGE_DELAY = next.hedgeDelay;
  HEDGE_RPM = next.hedgeRpm;
  HEDGE_AFTER = next.hedgeAfter;
  HEDGE_BEFORE = next.hedgeBefore;
  ROTATE = next.rotate;
  ROTATE_EVERY = next.rotateEvery;
  RESPECT_AFTER = next.respectRetryAfter;
  RETRY_BURST = next.retryBurst;
  PROXY = nextProxy.proxy;
  PROXY_SAFE = nextProxy.safe;
  PROXY_AUTH = nextProxy.auth;
  PROXY_RAW = nextProxy.raw;

  queue.rpm = MAX_RPM;
  queue.pump();
  modelsCache.ttl = MODELS_TTL * 1000;
  if (!MODELS_TTL) modelsCache.entries.clear();
  tokens = Math.min(RETRY_BURST, tokens);
  if (proxyChanged) proxyFailure = null;

  if (persist) {
    const toSave = { ...next, proxy: PROXY_RAW };
    const tmp = CONFIG_PATH + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(toSave, null, 2) + '\n', 'utf8');
    fs.renameSync(tmp, CONFIG_PATH);
  }
  if (telemetry) {
    telemetry.config = currentConfigSnapshot();
    telemetry.notifyConfigChange();
  }
  if (!silent) {
    log(`config updated (${persist ? 'saved' : 'loaded'}): proxy=${PROXY_SAFE || 'direct'} parallel=${PARALLEL} hedgeRpm=${HEDGE_RPM} hedgeAfter=${HEDGE_AFTER} hedgeBefore=${HEDGE_BEFORE}ms maxRpm=${MAX_RPM} headersTimeout=${HEADER_TIMEOUT}s attemptTimeout=${ATTEMPT_TIMEOUT}s preludeIdle=${PRELUDE_IDLE}s hold=${HOLD}s max=${MAX} idle=${IDLE}s modelsTtl=${MODELS_TTL}s suppressModelsEtag=${SUPPRESS_MODELS_ETAG} gzipPost=${GZIP_POST} rotate=${ROTATE ? ROTATE_EVERY : 'off'} respectRetryAfter=${RESPECT_AFTER} retryBurst=${RETRY_BURST}`);
    if (hedgeBeforeIgnored()) log(hedgeBeforeWarning());
  }
  return { ok: true, config: currentConfigSnapshot() };
}

function resetConfig() {
  try { fs.unlinkSync(CONFIG_PATH); } catch {}
  const res = applyConfig(CLI_DEFAULTS, { persist: false, silent: true });
  log('config reset to CLI defaults');
  return res;
}

if (fs.existsSync(CONFIG_PATH)) {
  try {
    const saved = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8'));
    const r = applyConfig(saved, { persist: false, silent: true });
    if (!r.ok) log('ignored invalid relay.config.json: ' + r.errors.join('; '));
  } catch (e) {
    log('ignored unreadable relay.config.json: ' + errText(e));
  }
}
if (hedgeBeforeIgnored()) log(hedgeBeforeWarning());

let restarting = false;
function requestRestart() {
  if (restarting) return { ok: true, restarting: true, pid: process.pid, activeRequests: telemetry?.active.size ?? 0 };
  restarting = true;
  const activeCount = telemetry?.active.size ?? 0;
  log(`restart requested via web UI (pid=${process.pid}, active=${activeCount})`);
  setTimeout(() => {
    try { telemetry?.close(); } catch {}
    try { server.close(); } catch {}
    // Non-zero exit code tells relay-hidden.vbs supervisor to respawn node in 3s
    process.exit(1);
  }, 150).unref();
  return { ok: true, restarting: true, pid: process.pid, activeRequests: activeCount };
}

telemetry = new RelayTelemetry({
  logDir: HERE,
  logPath: LOG,
  config: currentConfigSnapshot(),
  controls: {
    getConfig: currentConfigSnapshot,
    applyConfig: (patch) => applyConfig(patch, { persist: true }),
    resetConfig,
    restart: requestRestart,
  },
  getRuntimeState: () => {
    const now = Date.now();
    const rpmUsed = queue.starts.filter((t) => t > now - queue.windowMs).length;
    const retryTokens = Math.min(RETRY_BURST, tokens + (performance.now() - refillAt) / 1000);
    const regime = regimeStats(now);
    return {
      rpmUsed,
      rpmMax: MAX_RPM,
      queuePending: queue.pending.length,
      routeUntil: queue.until,
      routeCooldownMs: Math.max(0, queue.until - now),
      retryTokens,
      retryBurst: RETRY_BURST,
      proxyCooldownMs: proxyFailure?.until > now ? proxyFailure.until - now : 0,
      proxyFailureKey: proxyFailure?.until > now ? proxyFailure.key : null,
      modelsCacheEntries: modelsCache.entries.size,
      recentOverloadPct: regime.overloadPct,
      calmRegime: regime.calm,
      restarting,
    };
  },
});
// sleep that ends early when the client goes away
const sleep = (ms, signal) => new Promise((resolve) => {
  if (signal?.aborted) return resolve();
  const finish = () => { clearTimeout(t); signal?.removeEventListener('abort', finish); resolve(); };
  const t = setTimeout(finish, ms);
  signal?.addEventListener('abort', finish, { once: true });
});
// exponential backoff with jitter: ~0.5, 1, 2, 4, 4 ... s
const backoff = (attempt) => Math.min(500 * 2 ** (attempt - 1), 4000) * (0.75 + Math.random() * 0.5);
const fastPause = streak => [2000, 4000, 6000, 8000][Math.min(streak, 4) - 1] * (0.9 + Math.random() * 0.2);
let recentFast = null;
const groupHistory = new Map();
// Consume only a short terminal tail. Never delay the next scheduled attempt.
async function drainTail(reader, ac, limitMs) {
  const timer = setTimeout(() => ac.abort(), limitMs);
  try {
    let bytes = 0;
    while (bytes <= 65536 && !ac.signal.aborted) {
      const { done, value } = await reader.read();
      if (done) return;
      bytes += value.byteLength;
    }
    ac.abort();
  } catch { ac.abort(); }
  finally { clearTimeout(timer); }
}

const DROP = new Set(['transfer-encoding', 'host', 'content-length', 'connection', 'accept-encoding', 'upgrade', 'proxy-connection', 'proxy-authorization']);

function makeAbortError() {
  const e = new Error('The operation was aborted');
  e.name = 'AbortError';
  return e;
}

function toWebHeaders(rawHeaders) {
  const h = new Headers();
  for (const [k, v] of Object.entries(rawHeaders)) {
    if (v === undefined) continue;
    if (Array.isArray(v)) for (const item of v) h.append(k, item);
    else h.set(k, v);
  }
  return h;
}

function decodeBodyStream(inRes) {
  const enc = (inRes.headers['content-encoding'] || '').toLowerCase().trim();
  if (enc === 'gzip' || enc === 'x-gzip') return inRes.pipe(zlib.createGunzip());
  if (enc === 'deflate') return inRes.pipe(zlib.createInflate());
  if (enc === 'br') return inRes.pipe(zlib.createBrotliDecompress());
  return inRes;
}

// Fetch-compatible upstream request routed through PROXY (HTTP absolute-URI for http://, CONNECT tunnel for https://).
// Never follows redirects (matches redirect: 'manual'), honours AbortSignal before and during streaming.
function proxyFetch(urlStr, { method, headers, body, signal, timing }) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(makeAbortError());
    const target = new URL(urlStr);
    const isHttpsTarget = target.protocol === 'https:';
    const isHttpsProxy = PROXY.protocol === 'https:';
    const proxyPort = Number(PROXY.port) || (isHttpsProxy ? 443 : 80);
    const proxyMod = isHttpsProxy ? https : http;

    let settled = false;
    let connectReq = null;
    let upReq = null;
    let tunnelSock = null;
    let tlsSock = null;
    let resStream = null;
    let inResRef = null;

    const cleanupSignal = () => {
      if (signal) signal.removeEventListener('abort', onAbort);
    };
    const destroyAll = (err) => {
      try { connectReq?.destroy(); } catch {}
      try { upReq?.destroy(); } catch {}
      try { resStream?.destroy(err); } catch {}
      if (inResRef && inResRef !== resStream) try { inResRef.destroy(err); } catch {}
      try { tlsSock?.destroy(); } catch {}
      try { tunnelSock?.destroy(); } catch {}
    };
    const failBeforeResponse = (err) => {
      if (settled) return;
      settled = true;
      cleanupSignal();
      destroyAll();
      reject(err);
    };
    const onError = (err) => {
      if (!settled) return failBeforeResponse(err);
      if (resStream && !resStream.destroyed) resStream.destroy(err);
    };
    const onAbort = () => {
      const err = makeAbortError();
      if (!settled) return failBeforeResponse(err);
      destroyAll(err);
    };
    if (signal) signal.addEventListener('abort', onAbort, { once: true });

    const reqHeaders = { ...headers, host: target.host };
    if (body !== undefined && body !== null) reqHeaders['content-length'] = String(Buffer.byteLength(body));

    const attachResponse = (reqObj) => {
      upReq = reqObj;
      reqObj.on('error', onError);
      reqObj.on('response', (inRes) => {
        if (settled) { inRes.resume(); return; }
        if (signal?.aborted) return failBeforeResponse(makeAbortError());
        settled = true;
        inResRef = inRes;
        const stream = decodeBodyStream(inRes);
        resStream = stream;
        if (stream !== inRes) {
          inRes.on('error', (err) => stream.destroy(err));
        }
        const failTruncated = () => {
          if (!inRes.complete && !stream.destroyed) {
            const err = new Error('upstream connection closed prematurely');
            err.code = 'ECONNRESET';
            stream.destroy(err);
          }
        };
        inRes.on('aborted', failTruncated);
        inRes.on('close', failTruncated);
        stream.once('end', cleanupSignal);
        stream.once('close', cleanupSignal);
        stream.once('error', cleanupSignal);

        const webHeaders = toWebHeaders(inRes.headers);
        let webBody = null;
        const getBody = () => (webBody ??= Readable.toWeb(stream));
        resolve({
          status: inRes.statusCode ?? 0,
          headers: webHeaders,
          get body() { return getBody(); },
          async text() {
            const chunks = [];
            for await (const c of stream) chunks.push(typeof c === 'string' ? Buffer.from(c) : c);
            return Buffer.concat(chunks).toString('utf8');
          },
        });
      });
      if (body !== undefined && body !== null) reqObj.end(body);
      else reqObj.end();
    };

    if (!isHttpsTarget) {
      if (PROXY_AUTH) reqHeaders['proxy-authorization'] = PROXY_AUTH;
      const reqObj = proxyMod.request({
        host: PROXY.hostname,
        port: proxyPort,
        method,
        path: target.href,
        headers: reqHeaders,
        agent: false,
      });
      attachResponse(reqObj);
      return;
    }

    // HTTPS target via HTTP CONNECT tunnel
    const targetPort = Number(target.port) || 443;
    const authority = `${target.hostname}:${targetPort}`;
    const connectHeaders = { host: authority, 'proxy-connection': 'keep-alive' };
    if (PROXY_AUTH) connectHeaders['proxy-authorization'] = PROXY_AUTH;
    connectReq = proxyMod.request({
      host: PROXY.hostname,
      port: proxyPort,
      method: 'CONNECT',
      path: authority,
      headers: connectHeaders,
      agent: false,
    });
    connectReq.on('error', failBeforeResponse);
    connectReq.on('connect', (connectRes, socket, head) => {
      tunnelSock = socket;
      socket.on('error', onError);
      if (signal?.aborted) return failBeforeResponse(makeAbortError());
      if (connectRes.statusCode !== 200) {
        const error = new Error(`proxy CONNECT ${connectRes.statusCode}`);
        error.proxyStatus = connectRes.statusCode;
        return failBeforeResponse(error);
      }
      timing.proxy_connect_ms = Date.now() - timing.started;
      proxyFailure = null;
      if (head && head.length) socket.unshift(head);
      const tlsOpts = { socket };
      if (!net.isIP(target.hostname)) tlsOpts.servername = target.hostname;
      tlsSock = tls.connect(tlsOpts);
      tlsSock.on('error', onError);
      const reqObj = https.request({
        host: target.hostname,
        port: targetPort,
        method,
        path: target.pathname + target.search,
        headers: reqHeaders,
        createConnection: () => tlsSock,
      });
      attachResponse(reqObj);
    });
    connectReq.end();
  });
}

// Bind observations to the actual undici request, even when a pooled socket
// dispatches it from another async context. Never retain request headers.
// Keep the standalone built-in fetch path available for portable installs.
const keepAliveMs = 15000;
let directAgent;
let agentModule;
try { agentModule = import.meta.resolve('undici'); }
catch (error) { if (error.code !== 'ERR_MODULE_NOT_FOUND') throw error; }
if (agentModule) {
  const { Agent } = await import(agentModule);
  directAgent = new Agent({ keepAliveTimeout: keepAliveMs, keepAliveMaxTimeout: keepAliveMs, allowH2: false });
}
const dispatchContext = new AsyncLocalStorage();
const dispatchTimes = new WeakMap(), usedSockets = new WeakMap(), tlsTimes = new WeakMap();
subscribe('net.client.socket', ({ socket }) => {
  if (!socket?.encrypted || !dispatchContext.getStore()) return;
  socket.once('connect', () => {
    const start = performance.now();
    // Undici can send headers synchronously inside its secureConnect listener.
    socket.prependOnceListener('secureConnect', () => tlsTimes.set(socket, Math.round(performance.now() - start)));
  });
});
subscribe('undici:request:create', ({ request }) => {
  const timing = dispatchContext.getStore();
  if (timing && request) dispatchTimes.set(request, timing);
});
subscribe('undici:client:sendHeaders', ({ request, socket }) => {
  const timing = dispatchTimes.get(request);
  if (!timing || !socket) return;
  timing.socket_reused = usedSockets.has(socket);
  timing.dispatch_ms = Date.now() - timing.started;
  if (!timing.socket_reused) timing.tls_ms = tlsTimes.get(socket) ?? null;
  if (timing.socket_reused) timing.socket_age_ms = Date.now() - usedSockets.get(socket);
  else usedSockets.set(socket, Date.now());
});
const upstreamFetch = (urlStr, opts, timing) => PROXY ? proxyFetch(urlStr, opts)
  : dispatchContext.run(timing, () => fetch(urlStr, directAgent ? { ...opts, dispatcher: directAgent } : opts));

function upstreamHeaders(req) {
  const out = {};
  for (const [k, v] of Object.entries(req.headers)) {
    if (DROP.has(k.toLowerCase())) continue;
    out[k] = v;
  }
  // only the model call is an event stream; other endpoints keep the client's own Accept
  if (isModelCall(req)) out['accept'] = 'text/event-stream';
  return out;
}

function parseJson(text) {
  try { return JSON.parse(text); } catch { return null; }
}

function withModel(parsed, model, raw) {
  if (!parsed || !model || !parsed.model || parsed.model === model) return raw;
  return Buffer.from(JSON.stringify({ ...parsed, model }), 'utf8');
}

function rotation(primary) {
  return primary ? [primary, ...ROTATION.filter((m) => m !== primary)] : ROTATION;
}

// ---------------------------------------------------------------- error classification
// Overload is decided by the error code. Text is a fallback only for errors without any code.
// Only POST /responses on the configured upstream shares this cooldown.
// Store no upstream response data or account credentials between calls.
const RETRY_HTTP = new Set([502, 503, 504]);
const RETRY_CODES = new Set(['server_is_overloaded', 'service_unavailable_error', 'model_at_capacity', 'queue_full', 'flex_unavailable']);
const SOFT_SSE_RETRY_CODES = new Set(['server_error']);
const MAX_SOFT_SSE_RETRIES = 2;
const OVERLOAD_TEXT = /server_is_overloaded|service_unavailable_error|Our servers are currently overloaded|is at capacity/i;
function isSoftSseRetryable(j) {
  const code = [j?.error?.code, j?.response?.error?.code, j?.code].find((c) => typeof c === 'string' && c);
  return Boolean(code && SOFT_SSE_RETRY_CODES.has(code));
}

function errorObjects(j) {
  return [j, j?.error, j?.response?.error].filter((o) => o && typeof o === 'object');
}
function errorCodes(j) {
  const out = [];
  for (const o of errorObjects(j)) {
    if (typeof o.code === 'string' && o.code) out.push(o.code);
    // "type" of an error object (not of the event itself) is code-like: service_unavailable_error, rate_limit_error
    if (o !== j && typeof o.type === 'string' && o.type) out.push(o.type);
  }
  return out;
}
// true = retry this attempt; false = pass the error to the client
function isOverload(j, rawText, eventType = '') {
  const codes = errorCodes(j);
  if (codes.some((c) => RETRY_CODES.has(c))) return true;
  if (codes.length) return false;                        // coded error that is not an overload (rate limit, usage limit, ...)
  const msgs = errorObjects(j).map((o) => o.message).filter((m) => typeof m === 'string').join(' ');
  if (msgs) return OVERLOAD_TEXT.test(msgs);
  if (!j) return OVERLOAD_TEXT.test(rawText);            // unparsable body / event data
  // no code, no message: unknown wrapper. response.* objects echo instructions, never search them.
  return !eventType.startsWith('response.') && OVERLOAD_TEXT.test(JSON.stringify(j));
}
function retryAfterOf(j, headers) {
  const cands = [];
  for (const o of errorObjects(j)) {
    const h = o?.headers;
    if (h && typeof h === 'object') cands.push(['s', h['retry-after']], ['ms', h['retry-after-ms']]);
  }
  if (headers) cands.push(['s', headers.get('retry-after')], ['ms', headers.get('retry-after-ms')]);
  for (const [unit, v] of cands) {
    if (unit === 's' && typeof v === 'string' && /GMT$/i.test(v) && Number.isFinite(Date.parse(v)))
      return Math.max(0, (Date.parse(v) - Date.now()) / 1000);
    const n = Number(v);
    if (v !== undefined && v !== null && v !== '' && Number.isFinite(n) && n >= 0) return unit === 'ms' ? n / 1000 : n;
  }
  return null;
}
// Group related requests within one process without storing the client's key.
const groupSecret = randomBytes(32);
function requestParts(parsed, raw) {
  const size = (v) => (v === undefined ? 0 : Buffer.byteLength(typeof v === 'string' ? v : JSON.stringify(v), 'utf8'));
  if (!parsed) return { req_bytes: raw.length };
  const embedded = Array.isArray(parsed.input) ? parsed.input.filter(x => x?.type === 'additional_tools') : [];
  // Count images without keeping them: they are resent with every turn.
  let images = 0, imageBytes = 0;
  const scan = (v) => {
    if (Array.isArray(v)) v.forEach(scan);
    else if (v && typeof v === 'object') {
      if (v.type === 'input_image') { images++; imageBytes += size(v.image_url); }
      else { scan(v.content); scan(v.output); }
    }
  };
  scan(parsed.input);
  const embeddedBytes = embedded.reduce((sum, item) => sum + size(item), 0);
  return {
    req_bytes: raw.length, input_bytes: size(parsed.input), tools_bytes: size(parsed.tools) + embeddedBytes,
    embedded_tools_bytes: embeddedBytes, input_images: images, image_bytes: imageBytes,
    cache_group: typeof parsed.prompt_cache_key === 'string' && parsed.prompt_cache_key
      ? createHmac('sha256', groupSecret).update(parsed.prompt_cache_key).digest('hex').slice(0, 16) : null,
    instructions_bytes: size(parsed.instructions), input_items: Array.isArray(parsed.input) ? parsed.input.length : null,
  };
}
function errorCode(j, fallback) {
  return [j?.error?.code, j?.response?.error?.code, j?.code, j?.response?.incomplete_details?.reason,
    j?.error?.type, j?.response?.error?.type].find((code) => typeof code === 'string' && code) ?? fallback;
}
function errorSummary(j, raw) {
  const o = errorObjects(j).find((x) => x !== j) || j;
  const s = o ? [o.code, o.type, o.message].filter((x) => typeof x === 'string').join(' ') : String(raw || '');
  return s.replace(/\s+/g, ' ').slice(0, 200);
}

// ---------------------------------------------------------------- SSE parsing
const EVENT_END = /\r?\n\r?\n/;
function takeEvents(state) {
  const out = [];
  let m;
  while ((m = EVENT_END.exec(state.buf)) !== null) {
    const raw = state.buf.slice(0, m.index + m[0].length);
    state.buf = state.buf.slice(m.index + m[0].length);
    out.push(raw);
  }
  return out;
}
function parseEvent(raw) {
  let name = null; const data = [];
  for (const line of raw.split(/\r?\n/)) {
    if (line.startsWith('event:')) name = line.slice(6).trim();
    else if (line.startsWith('data:')) data.push(line.slice(5).trimStart());
  }
  if (!name && !data.length) return null;                    // comments / keep-alives
  const j = parseJson(data.join('\n'));
  const type = (j && typeof j.type === 'string' && j.type) || name || '';
  return { type, j, data };
}

// events that carry model output: never inspected for overload words (the answer may contain them)
const TEXT_EVENT = /^response\.(output_|content_part|reasoning|function_call|custom_tool|text\.|refusal|completed$)/;
// known service events that precede the output
const PRE_EVENT = /^response\.(created|in_progress|queued|metadata)$/;
const ERROR_EVENT = /error|fail|incomplete/i;

// returns { kind: 'noise'|'pre'|'content'|'overload'|'error', type, j }
function classify(raw) {
  const ev = parseEvent(raw);
  if (!ev) return { kind: 'noise', type: '' };
  const { type, j, data } = ev;
  if (PRE_EVENT.test(type)) return { kind: 'pre', type, j };
  // An initial reasoning item can carry opaque state before any visible output.
  // Keep its original bytes with the prelude until this attempt commits.
  const item = j?.item;
  if (type === 'response.output_item.added' && item?.type === 'reasoning' &&
      typeof item.encrypted_content === 'string' && item.encrypted_content.length > 0 &&
      (item.summary === undefined || (Array.isArray(item.summary) && item.summary.length === 0)) &&
      (item.content === undefined || (Array.isArray(item.content) && item.content.length === 0))) {
    return { kind: 'pre', type, j };
  }
  if (TEXT_EVENT.test(type)) return { kind: 'content', type, j };
  const errorish = ERROR_EVENT.test(type) || errorObjects(j).some((o) => o !== j);
  if (errorish && isOverload(j, data.join(' '), type)) return { kind: 'overload', type, j, sig: errorSummary(j, data.join(' ')) };
  if (ERROR_EVENT.test(type)) return { kind: 'error', type, j, sig: errorSummary(j, data.join(' ')) };
  // unknown service event: hold it back, an overload may still follow
  return { kind: 'pre', type, j };
}

// ---------------------------------------------------------------- plain HTTP / SSE
// Response headers that must not be copied verbatim (node recomputes framing).
const HOP = new Set(['content-length', 'content-encoding', 'transfer-encoding', 'connection', 'keep-alive']);
function copyHeaders(r, res, modelSummary) {
  if (res.headersSent) return;
  for (const [k, v] of r.headers) if (!HOP.has(k) && k !== 'set-cookie') res.setHeader(k, v);
  if (modelSummary && r.status === 200 && r.headers.has('x-models-etag')) {
    modelSummary.models_etag = SUPPRESS_MODELS_ETAG ? 'suppressed' : 'forwarded';
    if (SUPPRESS_MODELS_ETAG) res.removeHeader('x-models-etag');
  }
  const cookies = r.headers.getSetCookie();
  if (cookies.length) res.setHeader('set-cookie', cookies);
}
function sendJsonError(res, status, message, onBody) {
  if (res.headersSent) { res.destroy(new Error(message)); return; }
  res.statusCode = status;
  res.setHeader('content-type', 'application/json');
  const body = JSON.stringify({ error: { type: 'server_error', code: 'relay_error', message } });
  onBody?.(body);
  res.end(body);
}
// the model call (POST .../responses) is always treated as SSE, whatever content-type the upstream sends;
// everything else is SSE only if it says so
const isModelCall = (req) => req.method === 'POST' && req.url.split('?')[0] === '/responses';
const isSse = (r, req) => isModelCall(req) || (r.headers.get('content-type') || '').toLowerCase().startsWith('text/event-stream');

async function handleHttp(req, res) {
  if (req.method === 'GET' && req.url === '/_relay/health') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    return res.end(JSON.stringify({ service: 'codex-retry-relay', pid: process.pid, ok: true }));
  }
  // The dashboard tab asks for an icon; that is not upstream traffic.
  if (req.method === 'GET' && req.url === '/favicon.ico') { res.writeHead(204, { 'cache-control': 'max-age=86400' }); return res.end(); }
  if (await telemetry.handleHttp(req, res)) return;
  const requestId = randomUUID();
  res.relayId = requestId;
  const trace = (msg) => log(`[${requestId.slice(0, 8)}] ${msg}`);
  const elapsed = () => Math.round(performance.now() - receivedAt);
  const receivedAt = performance.now();
  const summary = {
    request_id: requestId, received_ms: Date.now(), total_ms: null, first_sse_ms: null, first_text_ms: null, method: req.method, path: req.url.split('?')[0],
    upstream_request_id: null, response_id: null, attempts: 0, first_event_ms: null,
    response_completed: false, outcome: null, error_code: null,
    commit_reason: null, overload_ms: 0, pause_ms: 0, retry_after_s: null,
    // refused = attempts the server turned down (overload, gateway error, network); with --parallel the
    // attempts count also includes parallel attempts that were simply cancelled, so use refused for statistics
    queue_ms: 0, first_activity_ms: null, first_activity: null, timeouts: 0,
    route_wait_ms: 0, route_limits: 0, parallel: 1, retries: 0, refused: 0, won_attempt: null,
    response_bytes: 0,
  };
  let attempt = 0, cancelledParallel = 0;
  let active = null;
  let completedCloseTimer;
  const countResponseBytes = (chunk) => {
    const n = typeof chunk === 'string' ? Buffer.byteLength(chunk) : Number(chunk?.byteLength) || 0;
    if (n > 0) summary.response_bytes += n;
  };
  const endResponse = (chunk) => {
    countResponseBytes(chunk);
    return res.end(chunk);
  };
  const write = async (chunk) => {
    if (clientGone || res.destroyed) return false;
    countResponseBytes(chunk);
    if (!res.write(chunk)) {
      try { await once(res, 'drain', { signal: gone.signal }); }
      catch (e) { if (!clientGone) throw e; }
    }
    return !clientGone;
  };
  // stop retrying / streaming as soon as the client goes away (Stop button, timeout)
  let clientGone = false;
  const live = new Set();                           // attempts in flight
  const gone = new AbortController();
  const scheduled = new AbortController();
  res.once('close', () => {
    if (!res.writableFinished) {
      clientGone = true;
      if (summary.response_completed && active) {
        summary.client_closed_after_completed = true;
        completedCloseTimer = setTimeout(() => active.abort(), 350);
      } else active?.abort();
      gone.abort();
      scheduled.abort();
      for (const a of live) a.ac.abort();
    }
    summary.closed_ms = Date.now();
    summary.total_ms = elapsed();
    if (summary.models_cache === 'miss' && !summary.cache_stored && !summary.cache_reasons)
      summary.cache_reasons = [clientGone ? 'client_gone' : res.statusCode !== 200 ? 'http_status' : 'incomplete'];
    summary.attempts = attempt;
    summary.cancelled_parallel = cancelledParallel;
    summary.outcome ??= clientGone ? 'client_gone_before_completed' : 'upstream_broke';
    if (summary.cache_group && summary.response_completed) {
      const state = groupHistory.get(summary.cache_group);
      if (state) state.success = Date.now();
    }
    if (summary.input_tokens > 0 && summary.uncached_tokens != null)
      summary.cached_pct = Math.round(1000 * summary.cached_tokens / summary.input_tokens) / 10;
    log(`request_summary ${JSON.stringify(summary)}`);
    telemetry.onRequestEnd(summary);
  });

  // Search only new bytes plus a possible split separator. Large events are
  // forwarded intact, but excluded from diagnostics until their terminator.
  let tail = '', parts = [], frameBytes = 0;
  const observeSse = (chunk) => {
    if (summary.outcome) return;
    const data = tail + Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength).toString('latin1');
    const end = /\r?\n\r?\n/g;
    let offset = 0, match;
    while ((match = end.exec(data))) {
      frameBytes += end.lastIndex - offset;
      if (frameBytes <= FRAME_LIMIT) parts.push(data.slice(offset, end.lastIndex));
      offset = end.lastIndex;
      const oversized = frameBytes > FRAME_LIMIT;
      const raw = oversized ? null : Buffer.from(parts.join(''), 'latin1').toString('utf8');
      parts = [];
      frameBytes = 0;
      if (oversized) {
        summary.skipped_frames = (summary.skipped_frames || 0) + 1;
        continue;
      }
      const event = parseEvent(raw);
      if (!event || !event.type) continue;
      const { type, j } = event;
      if (summary.first_activity_ms === null) {
        const kind = type === 'response.output_item.added' ? j?.item?.type : type;
        if (kind && (/reasoning|function_call|custom_tool|tool_call|web_search|computer_call/.test(kind) ||
            (type === 'response.output_text.delta' && j?.delta))) {
          summary.first_activity_ms = elapsed();
          summary.first_activity = kind;
          telemetry.onRequestStage(requestId, { activity: kind });
        }
      }
      if (type === 'response.output_text.delta' && j?.delta) summary.first_text_ms ??= elapsed();
      if (type === 'response.created' || type === 'response.completed' || type === 'response.failed' || type === 'response.incomplete') {
        if (typeof j?.response?.id === 'string') summary.response_id ??= j.response.id;
      }
      if (type === 'response.completed' && j) {
        const usage = j.response?.usage;
        const count = x => Number.isSafeInteger(x) && x >= 0 ? x : null;
        summary.input_tokens = count(usage?.input_tokens);
        summary.cached_tokens = count(usage?.input_tokens_details?.cached_tokens);
        summary.reasoning_tokens = count(usage?.output_tokens_details?.reasoning_tokens);
        summary.output_tokens = count(usage?.output_tokens);
        if (summary.cached_tokens != null && summary.input_tokens >= summary.cached_tokens && summary.input_tokens != null)
          summary.uncached_tokens = summary.input_tokens - summary.cached_tokens;
        summary.response_completed = true;
        summary.outcome = 'completed';
      } else if (type === 'error' || type === 'response.failed' || type === 'response.incomplete') {
        summary.outcome = 'failed';
        summary.error_code = errorCode(j, type);
      }
      if (summary.outcome) return;
    }
    const cut = Math.max(offset, data.length - 3);
    tail = data.slice(cut);
    frameBytes += cut - offset;
    if (frameBytes > FRAME_LIMIT) parts = [];
    else if (cut > offset) parts.push(data.slice(offset, cut));
  };

  const chunks = [];
  let size = 0;
  const rejectLarge = () => {
    summary.outcome = 'failed';
    summary.error_code = 'body_too_large';
    res.setHeader('connection', 'close');
    sendJsonError(res, 413, 'relay: request body too large', countResponseBytes);
    req.resume();
  };
  if (Number(req.headers['content-length']) > BODY_LIMIT) return rejectLarge();
  try {
    for await (const c of req.iterator({ destroyOnReturn: false })) {
      size += c.length;
      if (size > BODY_LIMIT) return rejectLarge();
      chunks.push(c);
    }
  } catch (e) {
    if (req.aborted || clientGone) return;
    throw e;
  }
  const rawBody = chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, size);
  chunks.length = 0;
  const hasBody = !(req.method === 'GET' || req.method === 'HEAD');
  const url = UP.origin + UP_PREFIX + req.url;
  const headers = upstreamHeaders(req);
  const parsedBody = isModelCall(req) && rawBody.length ? parseJson(rawBody.toString('utf8')) : null;   // parsed once
  const primary = (typeof parsedBody?.model === 'string' && parsedBody.model) || null;
  const rot = rotation(primary);
  if (isModelCall(req)) Object.assign(summary, requestParts(parsedBody, rawBody));
  if (summary.cache_group) {
    const key = summary.cache_group, prev = groupHistory.get(key);
    summary.bytes_delta = prev ? rawBody.length - prev.bytes : null;
    summary.since_success_ms = prev?.success ? Date.now() - prev.success : null;
    groupHistory.delete(key);
    groupHistory.set(key, { bytes: rawBody.length, success: prev?.success });
    if (groupHistory.size > 1024) groupHistory.delete(groupHistory.keys().next().value);
  }

  trace(`--> ${req.method} ${req.url} ${rawBody.length}B model=${primary || '-'} rotate=${ROTATE ? ROTATE_EVERY : 'off'}${isModelCall(req) && PARALLEL > 1 ? ' parallel=' + PARALLEL : ''}`);
  telemetry.onRequestStart({
    id: requestId, method: req.method, path: summary.path,
    model: primary || '-', req_bytes: rawBody.length,
    stage: isModelCall(req) ? 'starting' : 'connecting',
  });

  if (!MODELS_TTL && req.method === 'GET' && summary.path === '/models') {
    summary.models_cache = 'bypass';
    summary.cache_reasons = ['disabled'];
  }
  const cacheKey = MODELS_TTL && modelsKey(req, headers, summary);
  let publish;
  if (cacheKey) {
    let hit = modelsCache.get(cacheKey, summary);
    const pending = modelsCache.inflight.get(cacheKey);
    if (!hit && pending) {
      let timer, cancel;
      const fallback = new Promise(resolve => {
        cancel = () => resolve(null);
        timer = setTimeout(cancel, Math.min(10000, HOLD * 1000));
        gone.signal.addEventListener('abort', cancel, { once: true });
      });
      hit = await Promise.race([pending, fallback]);
      clearTimeout(timer);
      gone.signal.removeEventListener('abort', cancel);
      if (clientGone) return;
    }
    if (hit && hit.until > Date.now()) {
      summary.models_cache = pending ? 'joined' : 'hit';
      summary.outcome = 'completed';
      copyHeaders(hit, res);
      res.setHeader('age', Math.max(0, Math.floor((Date.now() - hit.at) / 1000)));
      return endResponse(hit.body);
    }
    summary.models_cache = 'miss';
    if (!pending) publish = modelsCache.begin(cacheKey, res);
    else summary.cache_reasons = ['shared_load_unavailable'];
  }
  if (proxyFailure?.until > Date.now()) {
    summary.outcome = 'failed';
    summary.error_code = proxyFailure.key;
    res.setHeader('retry-after', Math.ceil((proxyFailure.until - Date.now()) / 1000));
    return sendJsonError(res, 503, 'relay: proxy temporarily unavailable (' + proxyFailure.key + ')', countResponseBytes);
  }
  const started = Date.now();
  const deadline = started + HOLD * 1000;           // --hold bounds the whole wait for the first content
  let lastOverload = null;                           // prelude + overload frame of the last overloaded attempt
  const WIDTH = isModelCall(req) ? PARALLEL : 1;     // attempts in flight at once (model calls only)
  const canRetry = isModelCall(req) || ['GET', 'HEAD'].includes(req.method);
  const MAX_ATTEMPTS = canRetry ? MAX * WIDTH : 1;                  // --max counts rounds: with --parallel N up to N×max attempts
  const hedgeRpm = isModelCall(req) && WIDTH === 1 ? HEDGE_RPM : 0;
  const hedgeAfter = HEDGE_AFTER, hedgeDelay = HEDGE_DELAY, hedgeBefore = HEDGE_BEFORE, preludeIdle = PRELUDE_IDLE;
  let hedges = 0;                                    // extra copies do not use up --max
  const spent = () => attempt - hedges >= MAX_ATTEMPTS;
  let winner = null;
  let fastFailures = 0;
  let softSseRetries = 0;
  let retryAt = 0;
  let stopReason = null;
  let lastHttp = null;
  summary.parallel = WIDTH;
  const pause = async (ms) => {
    const t = Date.now();
    await sleep(Math.min(ms, Math.max(0, deadline - Date.now())), scheduled.signal);
    summary.pause_ms += Date.now() - t;
  };
  const noteRetryAfter = (s) => { if (s !== null) summary.retry_after_s = Math.max(summary.retry_after_s ?? 0, s); };
  const abortOthers = (keep) => {
    for (const a of live) if (a !== keep) { a.cancelled = true; try { a.ac.abort(); } catch {} }
  };

  const giveUp = (why) => {
    trace(`giving up (${why}) after ${attempt} attempts / ${Math.round((Date.now() - started) / 1000)}s`);
    summary.stop_reason = why;
    if (why === 'route retry-after exceeds hold' && !lastHttp && !lastOverload && queue.until > Date.now()) {
      summary.outcome = 'failed';
      summary.error_code = 'route_rate_limit_exceeded';
      res.statusCode = 429;
      res.setHeader('content-type', 'application/json');
      res.setHeader('retry-after', Math.ceil((queue.until - Date.now()) / 1000));
      return endResponse(JSON.stringify({ error: { code: summary.error_code, message: 'Route cooldown exceeds relay hold' } }));
    }
    if (lastHttp && !res.headersSent) {
      summary.upstream_request_id = lastHttp.requestId;
      summary.outcome = 'failed';
      summary.error_code = errorCode(lastHttp.errJ, 'http_' + lastHttp.r.status);
      res.statusCode = lastHttp.r.status;
      copyHeaders(lastHttp.r, res);
      if (lastHttp.route) {
        const remaining = Math.max(0, queue.until - Date.now());
        res.setHeader('retry-after', Math.ceil(remaining / 1000));
        if (res.hasHeader('retry-after-ms')) res.setHeader('retry-after-ms', remaining);
      }
      return endResponse(lastHttp.txt);
    }
    if (lastOverload && !res.headersSent) {
      res.statusCode = 200;                         // the upstream itself reports overload as a 200 SSE error event
      res.setHeader('content-type', 'text/event-stream');
      res.setHeader('cache-control', 'no-cache');
      if (RESPECT_AFTER && summary.retry_after_s != null)
        res.setHeader('retry-after', Math.ceil(summary.retry_after_s));
      summary.upstream_request_id = lastOverload.requestId;
      summary.first_event_ms = Math.round(performance.now() - receivedAt);
      observeSse(lastOverload.frame);
      summary.outcome ??= 'failed';
      summary.error_code ??= 'upstream_overload';
      endResponse(lastOverload.frame);
    } else {
      summary.outcome = 'failed';
      summary.error_code = 'relay_error';
      sendJsonError(res, why === 'hold' ? 504 : 503, `relay: ${why}, attempts=${attempt}`, countResponseBytes);
    }
  };

  // One upstream attempt, up to the moment it either produced model output (it then becomes the winner and is
  // streamed by the caller) or failed. It never writes to the client, so several can run side by side.
  // Compress once before queue admission. Never re-encode a signed, compressed
  // or rotating request, and never fall back by resending a submitted POST.
  let modelBody = rawBody;
  if (GZIP_POST && isModelCall(req) && !ROTATE && parsedBody && rawBody.length >= 65536 &&
      !['content-encoding','digest','content-digest','content-md5','signature'].some(k => k in headers)) {
    const t = performance.now();
    try {
      const compressed = await gzip(rawBody, { level: 3 });
      if (compressed.length < rawBody.length) {
        modelBody = compressed;
        headers['content-encoding'] = 'gzip';
        summary.gzip_bytes = compressed.length;
        telemetry.onRequestStage(requestId, { gzip_bytes: compressed.length });
      }
    } catch { trace('gzip unavailable, sending original body'); }
    summary.compress_ms = Math.round(performance.now() - t);
    if (clientGone) return;
  }
  const runAttempt = async (n, previous, hedge = false) => {
    const model = ROTATE && isModelCall(req) ? rot[Math.min(Math.floor((n - 1) / ROTATE_EVERY), rot.length - 1)] : primary;
    const body = !hasBody ? undefined : (ROTATE && isModelCall(req) ? withModel(parsedBody, model, rawBody) : modelBody);
    const att = { n, model, ac: new AbortController(), t0: Date.now(), timedOut: false, cancelled: false, requestId: null };
    const timing = { started: att.t0, proxy_connect_ms: null, headers_ms: null, sse_ms: null,
      prelude_events: 0, heartbeats: 0, last_event_ms: null, last_event: null, last_heartbeat_ms: null };
    att.hedge = hedge;
    const observation = isModelCall(req) ? startObservation(requestId, n, model, summary.gzip_bytes ? rawBody.length : body.length, att.t0) : null;
    if (observation && previous) Object.assign(observation, {
      previous_failure: previous.kind, previous_attempt: previous.attempt,
      retry_gap_ms: att.t0 - previous.at, fast_streak: previous.streak,
    });
    if (observation && hedge) observation.hedge = true;
    live.add(att);
    if (!hedge) {
      const hedgeMs = [];
      if (summary.refused >= hedgeAfter) hedgeMs.push(hedgeDelay);
      if (hedgeBefore > 0 && summary.refused === 0 && attempt === 1) {
        if (regimeStats(att.t0).calm) summary.hedge_before_skipped = 'calm_regime';
        else hedgeMs.push(hedgeBefore);
      }
      if (hedgeMs.length) armHedge(Math.min(...hedgeMs));
    }
    const modelCall = isModelCall(req);
    const attemptEnd = modelCall && ATTEMPT_TIMEOUT ? Math.min(deadline, att.t0 + ATTEMPT_TIMEOUT * 1000) : deadline;
    const hdrSec = effectiveHeadersTimeoutSec(HEADER_TIMEOUT, rawBody.length, ATTEMPT_TIMEOUT);
    const headersEnd = modelCall && hdrSec ? Math.min(attemptEnd, att.t0 + hdrSec * 1000) : attemptEnd;
    const arm = end => {
      clearTimeout(att.timer);
      att.timer = setTimeout(() => {
        att.timedOut = true;
        att.ac.abort();
      }, Math.max(0, end - Date.now()));
    };
    let preludeIdleTimer = null;
    const armPreludeIdle = () => {
      clearTimeout(preludeIdleTimer);
      if (!modelCall || !preludeIdle || att.committed || att.cancelled) return;
      preludeIdleTimer = setTimeout(() => {
        if (att.committed || att.cancelled || clientGone) return;
        att.preludeIdle = true;
        att.ac.abort();
      }, preludeIdle * 1000);
    };
    arm(headersEnd);
    const done = (o) => {
      clearTimeout(att.timer);
      clearTimeout(preludeIdleTimer);
      clearTimeout(hedgeTimer);
      hedgeTimer = null;
      live.delete(att);
      const reason = o.reason || o.why || o.type;
      if (observation) {
        const at = Date.now();
        pendingDecisions.delete(observation.seq);
        const result = o.reason === 'overload' || o.overload ? 'overload' :
          o.kind === 'content' && o.ev && TEXT_EVENT.test(o.ev.type) ? 'output' : 'other';
        if (result === 'output' || result === 'overload') {
          lastDecision = { seq: observation.seq, at };
          recordOutcome(at, result === 'overload');
        }
        const attemptRow = {
          ...observation, result, reason, status: r?.status ?? null, elapsed_ms: at - att.t0,
          proxy_connect_ms: timing.proxy_connect_ms, headers_ms: timing.headers_ms, sse_ms: timing.sse_ms,
          socket_age_ms: timing.socket_age_ms ?? null, socket_reused: timing.socket_reused ?? null, dispatch_ms: timing.dispatch_ms ?? null, tls_ms: timing.tls_ms ?? null,
          post_sse_ms: timing.sse_ms == null ? null : at - att.t0 - timing.sse_ms,
          fast_overload: o.reason === 'overload' ? !o.slow : null,
          // where a silent attempt stopped: time of the last service event and of the last queue heartbeat
          prelude_events: timing.prelude_events, last_event: timing.last_event, last_event_ms: timing.last_event_ms,
          heartbeats: timing.heartbeats, last_heartbeat_ms: timing.last_heartbeat_ms,
          cache_group: summary.cache_group ?? null,
          ...timing.server,
          retry_after_s: o.ra ?? null, upstream_request_id: att.requestId,
        };
        trace('attempt_summary ' + JSON.stringify(attemptRow));
        telemetry.onAttempt(attemptRow);
      }
      return Object.assign(att, o);
    };
    const timeout = phase => {
      summary.timeouts++;
      const phaseEnd = phase === 'headers' ? headersEnd : phase === 'content' ? attemptEnd : 0;
      const exhausted = !canRetry || Date.now() >= deadline || phaseEnd >= deadline;
      trace(`attempt ${n}: ${phase} timeout after ${Date.now() - att.t0}ms`);
      return done({ type: exhausted ? 'hold' : 'retry', reason: phase + '_timeout', slow: true });
    };
    const tag = `attempt ${n} model=${model || '-'}`;
    telemetry.onRequestStage(requestId, { stage: 'connecting', attempt: n, model: model || primary || '-' });

    let r;
    try {
      // redirect: manual — never let the Authorization header follow a redirect to another host
      r = await upstreamFetch(url, { ...(PROXY ? { timing } : {}), method: req.method, headers, body, signal: att.ac.signal, redirect: 'manual' }, timing);
    } catch (e) {
      if (clientGone || att.cancelled) return done({ type: 'cancelled' });
      if (att.preludeIdle) return timeout('prelude_idle');
      if (att.timedOut) return timeout('headers');
      trace(`${tag}: net fail ${errText(e)}`);
      const failure = permanentFailure(e);
      if (failure || !canRetry) return done({ type: 'fatal', reason: failure || 'network_error' });
      return done({ type: 'retry', reason: e.cause?.code || e.code || 'network_error', slow: false });
    }
    if (att.timedOut) return timeout('headers');
    arm(attemptEnd);
    timing.headers_ms = Date.now() - att.t0;
    const plan = r.headers.get('x-codex-plan-type');
    const pct = (name) => {
      const raw = r.headers.get(name);
      if (raw === null || raw.trim() === '') return null;
      const n = Number(raw);
      return Number.isFinite(n) && n >= 0 && n <= 100 ? n : null;
    };
    timing.server = {
      plan: ['pro', 'prolite', 'plus', 'free'].includes(plan) ? plan : null,
      safety_buffering: r.headers.has('x-codex-safety-buffering-enabled')
        ? r.headers.get('x-codex-safety-buffering-enabled') === 'true' : null,
      faster_model_header: r.headers.has('x-codex-safety-buffering-faster-model'),
      edge: r.headers.get('cf-ray')?.match(/-([A-Z]{3})$/)?.[1] ?? null,
      primary_used_pct: pct('x-codex-primary-used-percent'),
      secondary_used_pct: pct('x-codex-secondary-used-percent'),
    };
    telemetry.onRequestStage(requestId, { stage: 'waiting_output', headers_ms: timing.headers_ms });
    att.requestId = r.headers.get('x-oai-request-id') ?? r.headers.get('x-request-id');

    if (r.status !== 200) {
      let txt = '';
      try { txt = await r.text(); } catch {}
      if (clientGone || att.cancelled) return done({ type: 'cancelled' });
      trace(`${tag}: HTTP ${r.status} retry-after=${r.headers.get('retry-after')} ${txt.slice(0, 160).replace(/\s+/g, ' ')}`);
      // Ordinary 500/501 and usage limits pass through. Only an explicit route
      // limit with a usable server delay may pause other calls on this route.
      const errJ = parseJson(txt);
      const routeLimit = r.status === 429 && isModelCall(req) &&
        errorCode(errJ, null) === 'route_rate_limit_exceeded';
      const ra = routeLimit ? retryAfterOf(null, r.headers) ?? retryAfterOf(errJ) : retryAfterOf(errJ, r.headers);
      noteRetryAfter(ra);
      if (routeLimit) {
        summary.route_limits++;
        const until = Date.now() + (ra === 0 ? 1000 : Math.ceil(ra * 1000)) + 300 + Math.floor(Math.random() * 201);
        if (!att.timedOut && ra !== null && Number.isSafeInteger(until)) {
          queue.cooldown(until);
          trace(`route cooldown ${queue.until - Date.now()}ms`);
          lastOverload = null;
          lastHttp = { r, txt, errJ, requestId: att.requestId, route: true };
          return done({ type: 'retry', reason: 'route_rate_limit_exceeded', ra });
        }
        return done({ type: 'final', r, txt, errJ, reason: 'route_rate_limit_exceeded', ra });
      }
      const overload = isOverload(errJ, txt);
      const retryable = RETRY_HTTP.has(r.status) || ((r.status === 429 || r.status === 500) && overload);
      if (canRetry && retryable && !att.timedOut) {
        lastOverload = null;
        lastHttp = { r, txt, errJ, requestId: att.requestId };
        return done({ type: 'retry', reason: 'http_' + r.status, overload, ra, slow: Date.now() - att.t0 >= SLOW_FAIL_MS });
      }
      return done({ type: 'final', r, txt, errJ, reason: 'http_' + r.status });
    }
    if (!r.body) return done({ type: 'empty', r });
    // non-SSE 200 (GET /models JSON ...): handed to the caller to stream straight through
    if (!isSse(r, req)) return done({ type: 'passthrough', r });

    // ---- SSE 200: hold everything back until the first output event
    const dec = new TextDecoder();
    const st = { buf: '' };
    const pending = [];                             // original chunks not yet sent to the client
    const preludeFrames = [];                       // complete service events of this attempt (for give-up)
    let preludeEvents = 0;
    let preludeBytes = 0;
    const reader = r.body.getReader();
    const win = (why, kind, ev) => {
      att.committed = true;
      return done({ type: 'win', why, kind, ev, r, reader, pending });
    };
    armPreludeIdle();
    try {
      while (true) {
        const { value, done: eof } = await reader.read();
        if (eof) break;
        if (clientGone || att.cancelled) { att.ac.abort(); return done({ type: 'cancelled' }); }
        if (att.preludeIdle) return timeout('prelude_idle');
        if (att.timedOut) return timeout('content');
        const chunk = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
        pending.push(chunk);
        // Latin-1 maps one character to each byte, so framing preserves the exact bytes.
        st.buf += chunk.toString('latin1');
        for (const raw of takeEvents(st)) {
          const frame = Buffer.from(raw, 'latin1');
          const ev = classify(dec.decode(frame));
          if (ev.type && timing.sse_ms === null) {
            timing.sse_ms = Date.now() - att.t0;
            summary.first_sse_ms ??= elapsed();
          }
          // Queue heartbeats (": keep-alive", "keepalive") carry nothing. They must not use up the
          // event limit, or a long upstream queue would commit the stream before the overload arrives.
          const heartbeat = ev.kind === 'noise' || ev.type === 'keepalive';
          if (heartbeat) {
            timing.heartbeats++;
            timing.last_heartbeat_ms = Date.now() - att.t0;
          } else {
            timing.prelude_events++;
            timing.last_event_ms = Date.now() - att.t0;
            timing.last_event = /^[a-z_.]{1,60}$/.test(ev.type) ? ev.type : 'other';
            armPreludeIdle();
          }
          if (ev.kind === 'overload' && canRetry) {
            lastHttp = null;
            void drainTail(reader, att.ac, 180);
            const took = Date.now() - att.t0;
            lastOverload = { frame: Buffer.concat([...preludeFrames, frame]), requestId: att.requestId };
            const ra = retryAfterOf(ev.j, r.headers);
            noteRetryAfter(ra);
            summary.overload_ms += took;
            trace(`attempt ${n}: overload event ${ev.type}: ${ev.sig}${ra !== null ? ` (server asks retry-after ${ra}s, ${RESPECT_AFTER ? 'respected' : 'ignored'})` : ''}`);
            trace(`${tag}: overloaded at ${took}ms`);
            // Connection setup and upload can mask an immediate SSE rejection.
            return done({ type: 'retry', ra, reason: 'overload', slow: took - timing.sse_ms >= SLOW_FAIL_MS });
          }
          if (ev.kind === 'error' && canRetry && isSoftSseRetryable(ev.j) && softSseRetries < MAX_SOFT_SSE_RETRIES) {
            softSseRetries++;
            lastHttp = null;
            void drainTail(reader, att.ac, 180);
            lastOverload = { frame: Buffer.concat([...preludeFrames, frame]), requestId: att.requestId };
            trace(`attempt ${n}: transient SSE server_error (${softSseRetries}/${MAX_SOFT_SSE_RETRIES}), retrying: ${ev.sig}`);
            return done({ type: 'retry', reason: 'server_error', slow: false });
          }
          if (ev.kind === 'error' || ev.kind === 'overload') {
            trace(`attempt ${n}: upstream error (${ev.type}) passed to client: ${ev.sig}`);
            return win(ev.type, 'error', ev);
          }
          if (ev.kind === 'content') return win(ev.type, 'content', ev);
          // pre / noise: keep holding, but not forever
          preludeFrames.push(frame);
          if (!heartbeat) preludeEvents++;
          preludeBytes += frame.length;
          if (preludeEvents > PRELUDE_MAX_EVENTS) return win(`prelude limit (${preludeEvents} events, last ${ev.type || 'noise'})`, 'content', ev);
        }
        // bytes held back = finished service frames + an unfinished frame still in st.buf
        const held = preludeBytes + st.buf.length;
        if (held > PRELUDE_MAX_BYTES) return win(`prelude limit (${held}B held, ${preludeEvents} events)`, 'content', null);
      }
    } catch (e) {
      if (clientGone || att.cancelled) return done({ type: 'cancelled' });
      if (att.preludeIdle) return timeout('prelude_idle');
      if (att.timedOut) return timeout('content');
      trace(`attempt ${n}: pre-content ${errText(e)}`);
      if (!canRetry) return done({ type: 'fatal', reason: 'pre_content_error' });
      return done({ type: 'retry', reason: 'pre_content_error', slow: false });
    }
    if (att.preludeIdle) return timeout('prelude_idle');
    if (att.timedOut) return timeout('content');
    // SSE stream that ended cleanly without any output event: passed through as is
    return done({ type: 'ended', r, rest: Buffer.concat(pending) });
  };

  // ---- scheduler: keep up to WIDTH attempts in flight; the first one with model output wins
  const racers = new Set();
  // Adaptive copy: at most one next to the running attempt. It is dropped, not queued, when there is no room,
  // and looked at again every second while that attempt is still undecided.
  let hedgeTimer = null, wake;
  let woken = new Promise(resolve => { wake = resolve; });
  scheduled.signal.addEventListener('abort', () => clearTimeout(hedgeTimer), { once: true });
  const armHedge = ms => {
    if (!hedgeRpm) return;
    clearTimeout(hedgeTimer);
    hedgeTimer = setTimeout(() => {
      if (scheduled.signal.aborted || clientGone || winner || stopReason || live.size !== 1 || racers.size !== 1) return;
      let running;
      const sent = Date.now() >= retryAt && !(proxyFailure?.until > Date.now()) &&
        queue.trySpare(hedgeRpm, () => {
          if (Date.now() >= deadline || !takeRetryToken()) return false;
          hedges++;
          summary.hedges = hedges;
          running = runAttempt(++attempt, null, true);
          return true;
        });
      if (!sent) return armHedge(1000);
      const slot = { previous: null, hedge: true };
      slot.p = running.then(result => ({ result, slot }));
      racers.add(slot);
      wake();
    }, ms);
  };
  const launch = (delayMs, retry = false, previous = null) => {
    const slot = { previous };
    slot.p = (async () => {
      if (delayMs > 0) await pause(delayMs);
      while (!scheduled.signal.aborted && !stopReason && Date.now() < deadline) {
        const wait = retryAt - Date.now();
        if (wait <= 0) break;
        await pause(wait);
      }
      let running;
      const dispatch = () => {
        if (scheduled.signal.aborted || clientGone || winner || stopReason || spent() || Date.now() >= deadline) return false;
        if (proxyFailure?.until > Date.now()) {
          running = { type: 'fatal', reason: proxyFailure.key };
          return false;
        }
        if (attempt && !takeRetryToken()) {
          if (retry) stopReason = 'retry budget';
          return false;
        }
        if (retry) summary.retries++;
        running = runAttempt(++attempt, previous);
        return true;
      };
      if (isModelCall(req) && !stopReason && !winner && !spent()) {
        telemetry.onRequestStage(requestId, { stage: queue.until > Date.now() ? 'cooldown' : 'queued' });
        const state = await queue.enqueue({
          owner: requestId, first: () => attempt === 0, deep: () => retry && (attempt - hedges) >= 2, signal: scheduled.signal, deadline, dispatch,
          observe(ms, route) {
            summary.queue_ms += ms;
            summary.route_wait_ms += route;
            summary.pause_ms += ms;
          },
        });
        if (state === 'route') stopReason = 'route retry-after exceeds hold';
      } else dispatch();
      return running || { type: 'skip' };
    })().then((result) => ({ result, slot }));
    racers.add(slot);
  };
  launch(0);
  for (let i = 1; i < WIDTH; i++) launch(HEDGE_DELAY * i);

  let finalFail = null;                              // non-retryable answer kept while another attempt may still win
  while (racers.size) {
    const settled = await Promise.race([...[...racers].map((x) => x.p), woken]);
    if (!settled) { woken = new Promise(resolve => { wake = resolve; }); continue; }   // a copy joined the race
    const { result: a, slot } = settled;
    racers.delete(slot);
    if (clientGone) { abortOthers(null); trace(`client gone, stop after ${attempt} attempts`); return; }
    if (a.type === 'skip' || a.type === 'cancelled' || a.type === 'hold') continue;
    if (a.type === 'retry') {
      const fast = a.reason === 'overload' && !a.slow;
      const fastStreak = fast ? (slot.previous?.streak ?? 0) + 1 : 0;
      const previous = { kind: fast ? 'fast_overload' : a.reason, at: Date.now(), attempt: a.n, streak: fastStreak };
      if (fast) {
        if (recentFast && recentFast.id !== requestId && previous.at - recentFast.at <= 5000) {
          queue.retryUntil = previous.at + 1500;
          summary.fast_wave = true;
        }
        recentFast = { id: requestId, at: previous.at };
      }
      summary.refused++;
      telemetry.onRequestStage(requestId, {
        stage: a.reason === 'route_rate_limit_exceeded' ? 'cooldown' : 'retrying',
        refused: summary.refused,
        last_reason: a.reason || null,
      });
      if (a.reason === 'route_rate_limit_exceeded') {
        fastFailures = 0;
        if (queue.until >= deadline) stopReason = 'route retry-after exceeds hold';
        if (slot.hedge && racers.size) { armHedge(0); continue; }
        if (!stopReason && !spent()) launch(0, true, previous);
        continue;
      }
      if (RESPECT_AFTER && a.ra != null) {
        retryAt = Math.max(retryAt, Date.now() + Math.ceil(a.ra * 1000));
        if (retryAt >= deadline) stopReason = 'retry-after exceeds hold';
      }
      fastFailures = a.slow || fast ? 0 : fastFailures + 1;
      // A refused copy is optional: send another only if there is room. A refused main attempt is replaced
      // through the ordinary queue below, even while its copy is still running.
      if (slot.hedge && racers.size) { armHedge(fast ? fastPause(fastStreak) : 200); continue; }
      if (!stopReason && !spent())
        launch(fast ? fastPause(fastStreak) : a.slow ? 100 + Math.random() * 200 : backoff(fastFailures), true, previous);
      continue;
    }
    if (a.type === 'final' || a.type === 'ended') {
      if (a.r.status === 429) {
        stopReason = 'rate limit';
        finalFail = a;
      }
      finalFail ??= a;
      if (racers.size && (!stopReason || live.size)) continue; // another attempt may still produce the answer
      break;
    }
    if (a.type === 'fatal') {
      winner = a;
      abortOthers(a);
      break;
    }
    winner = a;                                      // win, passthrough, empty
    cancelledParallel = live.size;
    if (live.size) trace(`attempt ${a.n} won, ${live.size} parallel attempt(s) cancelled`);
    abortOthers(a);
    break;
  }
  scheduled.abort();
  if (!winner && finalFail && !clientGone) winner = finalFail;
  if (clientGone) { abortOthers(null); return; }
  if (!winner) return giveUp(stopReason || (spent() ? 'max attempts' : 'hold'));
  abortOthers(winner);
  const w = winner;
  active = w.ac;
  if (w.type === 'fatal') {
    summary.outcome = 'failed';
    summary.error_code = w.reason;
    return sendJsonError(res, 503, 'relay: ' + w.reason, countResponseBytes);
  }
  summary.upstream_request_id = w.requestId;
  summary.won_attempt = w.n;
  if (w.hedge) summary.won_by_hedge = true;

  if (w.type === 'final') {
    res.statusCode = w.r.status;
    copyHeaders(w.r, res, isModelCall(req) ? summary : null);
    summary.outcome = w.r.status >= 400 ? 'failed' : 'completed';
    if (summary.outcome === 'failed') summary.error_code = errorCode(w.errJ, `http_${w.r.status}`);
    endResponse(w.txt);
    return;
  }
  if (w.type === 'ended') {
    trace(`attempt ${w.n}: stream ended without output (${w.rest.length}B), pass through`);
    copyHeaders(w.r, res, isModelCall(req) ? summary : null);
    observeSse(w.rest);
    summary.outcome ??= isModelCall(req) ? (w.rest.length ? 'upstream_incomplete' : 'upstream_empty') : 'completed';
    endResponse(w.rest);
    return;
  }
  if (w.type === 'empty') {
    summary.outcome = isModelCall(req) ? 'upstream_empty' : 'completed';
    copyHeaders(w.r, res, isModelCall(req) ? summary : null);
    endResponse();
    return;
  }
  if (w.type === 'passthrough') {
    copyHeaders(w.r, res, isModelCall(req) ? summary : null);
    let bytes = 0;
    const capture = modelsCache.capture(w.r, publish, summary);
    try {
      for await (const value of w.r.body) {
        if (clientGone) { w.ac.abort(); return; }
        bytes += value.byteLength;
        capture?.push(value);
        if (!await write(value)) return;
      }
    } catch (e) {
      if (clientGone) return;
      trace(`attempt ${w.n}: non-stream body broke after ${bytes}B: ${errText(e)}`);
      summary.outcome = 'upstream_broke';
      res.destroy(new Error('upstream body broken'));
      return;
    }
    summary.outcome = 'completed';
    capture?.complete();
    trace(`attempt ${w.n}: ${req.method} ${summary.path} ${bytes}B streamed through`);
    endResponse();
    return;
  }

  // ---- SSE winner: send what was held back, then stream bytes through untouched
  // after commit --hold no longer applies; a separate idle timer, reset on every chunk, catches a stalled stream
  let idleTimer = null;
  let idleFired = false;
  const armIdle = () => {
    if (!IDLE) return;
    clearTimeout(idleTimer);
    idleTimer = setTimeout(() => { idleFired = true; w.ac.abort(); }, IDLE * 1000);
  };
  summary.commit_reason = w.why;
  copyHeaders(w.r, res, isModelCall(req) ? summary : null);
  if (!res.getHeader('content-type')) res.setHeader('content-type', 'text/event-stream');
  trace(`attempt ${w.n} model=${w.model || '-'}: committed at ${Date.now() - w.t0}ms on ${w.why} (content-type: ${w.r.headers.get('content-type') || '-'})`);
  // Retain partial UTF-8 characters at the end of the last chunk: send the original bytes.
  const opening = Buffer.concat(w.pending);
  summary.first_event_ms = Math.round(performance.now() - receivedAt);
  telemetry.onRequestStage(requestId, { stage: 'streaming', first_event_ms: summary.first_event_ms });
  observeSse(opening);
  if (!await write(opening)) {
    if (summary.response_completed) void drainTail(w.reader, w.ac, 350);
    return;
  }
  armIdle();
  if (w.kind === 'error' && !summary.outcome) {
    summary.outcome = 'failed';
    summary.error_code = errorCode(w.ev?.j, w.ev?.type);
  }
  let upstreamBroke = false;
  try {
    while (true) {
      const { value, done } = await w.reader.read();
      if (done) break;
      if (clientGone) {
        if (summary.response_completed) await drainTail(w.reader, w.ac, 350);
        else w.ac.abort();
        return;
      }
      clearTimeout(idleTimer);
      observeSse(value);
      if (!await write(value)) {
        if (summary.response_completed) await drainTail(w.reader, w.ac, 350);
        return;
      }
      armIdle();
    }
  } catch (e) {
    if (clientGone) return;
    upstreamBroke = true;
    if (idleFired) trace(`attempt ${w.n}: no data for ${IDLE}s after the first output, upstream aborted`);
    else trace(`attempt ${w.n}: mid-stream ${errText(e)}`);
  } finally {
    clearTimeout(idleTimer);
    clearTimeout(completedCloseTimer);
  }
  if (clientGone) return;
  if (upstreamBroke) {
    // abort the HTTP response so the client sees a broken transfer, not a clean (truncated) end
    trace(`attempt ${w.n}: upstream broke mid-stream, aborting client response`);
    summary.outcome ??= idleFired ? 'upstream_idle' : 'upstream_broke';
    res.destroy(new Error('upstream stream broken'));
  } else {
    summary.outcome ??= isModelCall(req) ? 'upstream_incomplete' : 'completed';
    trace(`done in ${Date.now() - w.t0}ms model=${w.model || '-'}`);
    res.end();
  }
}

// ------------------------------------------------------------------------ server
const server = http.createServer((req, res) => {
  handleHttp(req, res).catch((e) => {
    const id = typeof res.relayId === 'string' ? res.relayId.slice(0, 8) : 'internal';
    log(`[${id}] handler error ${req.method} ${req.url}: ${errText(e)}`);
    try { sendJsonError(res, 502, 'relay internal error'); } catch {}
  });
});
// WebSocket is not supported (the client runs with supports_websockets = false)
server.on('upgrade', (req, socket) => {
  log(`refused WebSocket upgrade ${req.url}`);
  try { socket.end('HTTP/1.1 501 Not Implemented\r\nConnection: close\r\nContent-Length: 0\r\n\r\n'); } catch {}
});
server.on('clientError', (e, socket) => { try { socket.destroy(); } catch {} });
// relay.pid lets stop.cmd stop exactly this process (a command-line match would also hit test runs)
const PIDFILE = HERE + 'relay.pid';
server.listen(PORT, '127.0.0.1', () => {
  try { fs.writeFileSync(PIDFILE, String(process.pid)); } catch {}
  log(`relay listening on 127.0.0.1:${PORT} pid=${process.pid} directKeepAlive=${directAgent ? keepAliveMs + 'ms' : 'builtin'} up=${UP.href}${PROXY_SAFE ? ' proxy=' + PROXY_SAFE : ''} suppressModelsEtag=${SUPPRESS_MODELS_ETAG} gzipPost=${GZIP_POST} maxRpm=${MAX_RPM} headersTimeout=${HEADER_TIMEOUT}s attemptTimeout=${ATTEMPT_TIMEOUT}s preludeIdle=${PRELUDE_IDLE ? PRELUDE_IDLE + 's' : 'off'} modelsTtl=${MODELS_TTL}s max=${MAX} hold=${HOLD}s idle=${IDLE ? IDLE + 's' : 'off'} rotateEvery=${ROTATE ? ROTATE_EVERY : 'off'} respectRetryAfter=${RESPECT_AFTER} retryBurst=${RETRY_BURST} parallel=${PARALLEL}${PARALLEL > 1 || HEDGE_RPM ? ' hedgeDelay=' + HEDGE_DELAY + 'ms' : ''} hedgeRpm=${HEDGE_RPM || 'off'} hedgeAfter=${HEDGE_AFTER} hedgeBefore=${HEDGE_BEFORE ? HEDGE_BEFORE + 'ms' : 'off'}`);
});
process.on('exit', () => {
  flushLogsSync();
  telemetry?.close();
  try { if (fs.readFileSync(PIDFILE, 'utf8').trim() === String(process.pid)) fs.unlinkSync(PIDFILE); } catch {}
});
let shuttingDown = false;
const shutdown = (sig) => {
  if (shuttingDown) return;
  shuttingDown = true;
  log(`received ${sig}, shutting down`);
  try { telemetry?.close(); } catch {}
  try { server.close(); } catch {}
  process.exit(0);
};
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
// EADDRINUSE: another relay already owns the port — exit 0 so the supervisor loop does not respawn
server.on('error', (e) => { log('server error: ' + e.code); if (e.code === 'EADDRINUSE') process.exit(0); });

process.on('unhandledRejection', (e) => log(`unhandled rejection: ${errText(e)}`));
// after an uncaught exception the process state is not trustworthy: log it and exit 1,
// relay-hidden.vbs restarts node in 3 s (exit code 0 would stop the supervisor instead)
process.on('uncaughtException', (e) => {
  log(`uncaught exception, exiting for a clean restart: ${errText(e)}${e?.stack ? '\n' + e.stack : ''}`);
  process.exit(1);
});
