// Real-time telemetry store, SSE broadcaster, config/restart API, and
// self-contained web UI for Codex Retry Relay.
import fs from 'node:fs';
import path from 'node:path';

const STAMP_RE = /^(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d)([+-]\d\d:\d\d) (.*)$/;
const MAX_REQUESTS = 4000;
const MAX_ATTEMPTS = 6000;
const MAX_LOGS = 300;
const MAX_SSE_CLIENTS = 16;
const MAX_JSON_BODY = 16 * 1024;
const LOAD_SCALE_WINDOW_MS = 60_000;

const WINDOWS = {
  '15m': 15 * 60_000,
  '1h': 60 * 60_000,
  '6h': 6 * 60 * 60_000,
  '24h': 24 * 60 * 60_000,
  all: null,
};
const TIMEOUT_REASONS = new Set(['headers_timeout', 'content_timeout', 'prelude_idle_timeout']);

function parseWindow(raw) {
  return Object.prototype.hasOwnProperty.call(WINDOWS, raw) ? raw : '1h';
}

function pct(values, p) {
  if (!values.length) return null;
  const s = values.slice().sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor((s.length - 1) * p))];
}

function logFilesIn(dir, logFile) {
  const base = path.basename(logFile);
  let names = [];
  try { names = fs.readdirSync(dir); } catch { return []; }
  const escaped = base.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const re = new RegExp(`^${escaped}(?:\\.(?:1|\\d{13}))?$`);
  const list = [];
  for (const name of names) {
    if (!re.test(name)) continue;
    const full = path.join(dir, name);
    try {
      const st = fs.statSync(full);
      if (st.isFile()) list.push({ full, mtime: st.mtimeMs, isCurrent: name === base });
    } catch {}
  }
  list.sort((a, b) => (a.isCurrent !== b.isCurrent ? (a.isCurrent ? 1 : -1) : a.mtime - b.mtime));
  return list.map((x) => x.full);
}

function isAllowedUiPost(req, port) {
  if (req.headers['x-relay-ui'] !== '1') return false;
  const origin = req.headers.origin;
  if (origin) {
    try {
      const u = new URL(origin);
      const okHost = u.hostname === '127.0.0.1' || u.hostname === 'localhost';
      const okPort = String(u.port || (u.protocol === 'https:' ? 443 : 80)) === String(port);
      if (!okHost || !okPort) return false;
    } catch {
      return false;
    }
  }
  return true;
}

async function readJsonBody(req) {
  const chunks = [];
  let len = 0;
  for await (const c of req) {
    len += c.length;
    if (len > MAX_JSON_BODY) throw Object.assign(new Error('Body too large'), { status: 413 });
    chunks.push(c);
  }
  if (!len) return {};
  try {
    return JSON.parse(Buffer.concat(chunks, len).toString('utf8'));
  } catch {
    throw Object.assign(new Error('Invalid JSON body'), { status: 400 });
  }
}

function sendJson(res, status, data) {
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
  });
  res.end(JSON.stringify(data));
}

export class RelayTelemetry {
  constructor({ logDir, logPath, config, controls, getRuntimeState }) {
    this.logDir = logDir;
    this.logPath = logPath;
    this.config = config;
    this.controls = controls || null;
    this.getRuntimeState = getRuntimeState;
    this.requests = [];
    this.attempts = [];
    this.logs = [];
    this.active = new Map();
    this.loadScales = new Map();
    this.clients = new Set();
    this.pushTimer = null;
    this.tickTimer = null;
    this.lastBroadcastAt = 0;
    this.lastActiveTick = false;
    this._bootstrapFromLogs();
    this._startTick();
  }

  _bootstrapFromLogs() {
    const cutoff = Date.now() - 24 * 3600_000;
    const files = logFilesIn(this.logDir, this.logPath);
    for (const file of files) {
      let text;
      try { text = fs.readFileSync(file, 'utf8'); } catch { continue; }
      for (const line of text.split(/\r?\n/)) {
        if (!line) continue;
        const m = STAMP_RE.exec(line);
        if (!m) continue;
        const ts = Date.parse(`${m[1]}T${m[2]}${m[3]}`);
        if (!Number.isFinite(ts) || ts < cutoff) continue;
        const rawMsg = m[4];
        const msg = rawMsg.replace(/^\[[0-9a-f]{8}\] /, '');
        if (msg.startsWith('request_summary ')) {
          try {
            const obj = JSON.parse(msg.slice(16));
            obj._ts = ts;
            this.requests.push(obj);
          } catch {}
        } else if (msg.startsWith('attempt_summary ')) {
          try {
            const obj = JSON.parse(msg.slice(16));
            obj._ts = Number.isFinite(obj.started) ? obj.started : ts;
            this.attempts.push(obj);
          } catch {}
        } else {
          this.logs.push({ ts, line });
        }
      }
    }
    if (this.requests.length > MAX_REQUESTS) this.requests = this.requests.slice(-MAX_REQUESTS);
    if (this.attempts.length > MAX_ATTEMPTS) this.attempts = this.attempts.slice(-MAX_ATTEMPTS);
    if (this.logs.length > MAX_LOGS) this.logs = this.logs.slice(-MAX_LOGS);
    const modelsByReq = new Map();
    for (const a of this.attempts) if (a.request_id && a.model) modelsByReq.set(a.request_id, a.model);
    for (const r of this.requests) if (!r.model && r.request_id && modelsByReq.has(r.request_id)) r.model = modelsByReq.get(r.request_id);
  }

  _startTick() {
    this.tickTimer = setInterval(() => {
      if (!this.clients.size) return;
      const rt = this.getRuntimeState();
      const busy = this.active.size > 0 || rt.rpmUsed > 0 || rt.queuePending > 0 || rt.retryTokens < rt.retryBurst ||
        rt.routeCooldownMs > 0 || rt.proxyCooldownMs > 0;
      const scaleExpired = this.loadScales.size > 1 &&
        [...this.loadScales.values()].some(seen => Date.now() - seen >= LOAD_SCALE_WINDOW_MS);
      if (busy || this.lastActiveTick || scaleExpired) {
        this.lastActiveTick = busy;
        this._broadcastSnapshots();
      } else if (Date.now() - this.lastBroadcastAt >= 15_000) {
        this.lastBroadcastAt = Date.now();
        for (const c of this.clients) {
          try { c.res.write(': ping\n\n'); } catch {}
        }
      }
    }, 1000);
    this.tickTimer.unref();
  }

  close() {
    clearInterval(this.tickTimer);
    clearTimeout(this.pushTimer);
    for (const c of this.clients) {
      try { c.res.end(); } catch {}
    }
    this.clients.clear();
  }

  notifyConfigChange() {
    this._broadcastSnapshots();
  }

  _scheduleBroadcast() {
    if (!this.clients.size || this.pushTimer) return;
    const wait = Math.max(0, 150 - (Date.now() - this.lastBroadcastAt));
    this.pushTimer = setTimeout(() => {
      this.pushTimer = null;
      this._broadcastSnapshots();
    }, wait);
    this.pushTimer.unref();
  }

  _broadcastSnapshots() {
    if (!this.clients.size) return;
    this.lastBroadcastAt = Date.now();
    const cache = new Map();
    for (const c of [...this.clients]) {
      if (c.res.destroyed || c.res.writableEnded) {
        this.clients.delete(c);
        continue;
      }
      let payload = cache.get(c.window);
      if (!payload) {
        payload = `event: snapshot\ndata: ${JSON.stringify(this.snapshot(c.window))}\n\n`;
        cache.set(c.window, payload);
      }
      try { c.res.write(payload); } catch { this.clients.delete(c); }
    }
  }

  onLog(line) {
    if (line.includes(' request_summary ') || line.includes(' attempt_summary ')) return;
    const entry = { ts: Date.now(), line };
    this.logs.push(entry);
    if (this.logs.length > MAX_LOGS) this.logs.shift();
    if (!this.clients.size) return;
    const payload = `event: log\ndata: ${JSON.stringify(entry)}\n\n`;
    for (const c of [...this.clients]) {
      if (c.res.destroyed || c.res.writableEnded) { this.clients.delete(c); continue; }
      try { c.res.write(payload); } catch { this.clients.delete(c); }
    }
  }

  onRequestStart(info) {
    this.active.set(info.id, {
      id: info.id,
      shortId: info.id.slice(0, 8),
      method: info.method,
      path: info.path,
      model: info.model || '-',
      req_bytes: info.req_bytes || 0,
      gzip_bytes: info.gzip_bytes || null,
      startedAt: Date.now(),
      stage: info.stage || 'starting',
      attempt: 0,
      refused: 0,
      queue_ms: 0,
      headers_ms: null,
      first_event_ms: null,
      activity: null,
      last_reason: null,
    });
    this._scheduleBroadcast();
  }

  onRequestStage(id, patch) {
    const rec = this.active.get(id);
    if (!rec) return;
    Object.assign(rec, patch);
    this._scheduleBroadcast();
  }

  onAttempt(row) {
    const entry = { ...row, _ts: Number.isFinite(row.started) ? row.started : Date.now() };
    this.attempts.push(entry);
    if (this.attempts.length > MAX_ATTEMPTS) this.attempts.shift();
    this._scheduleBroadcast();
  }

  onRequestEnd(summary) {
    const act = this.active.get(summary.request_id);
    this.active.delete(summary.request_id);
    const entry = { ...summary, _ts: Date.now() };
    if (!entry.model && act?.model && act.model !== '-') entry.model = act.model;
    this.requests.push(entry);
    if (this.requests.length > MAX_REQUESTS) this.requests.shift();
    this._scheduleBroadcast();
  }

  // Both live counts use the same axis. Keep headroom and retain each observed
  // range for a minute so a brief dip doesn't immediately rescale the bars.
  _loadScale(now, pending) {
    const peak = Math.max(this.active.size, pending);
    let scale = 8;
    while (peak > scale * 0.8) scale *= 2;
    this.loadScales.set(scale, now);
    for (const [range, seen] of this.loadScales) {
      if (now - seen >= LOAD_SCALE_WINDOW_MS || seen > now) this.loadScales.delete(range);
    }
    return Math.max(...this.loadScales.keys());
  }

  snapshot(windowKey = '1h') {
    const win = parseWindow(windowKey);
    const now = Date.now();
    const span = WINDOWS[win];
    const from = span === null ? 0 : now - span;
    const reqs = this.requests.filter((r) => r._ts >= from);
    const atts = this.attempts.filter((a) => a._ts >= from);
    const modelReqs = reqs.filter((r) => r.method === 'POST' && r.path === '/responses');
    const modelsReqs = reqs.filter((r) => r.method === 'GET' && r.path === '/models');

    let completed = 0, firstTry = 0, retried = 0, saved = 0, hedgeSaved = 0, failed = 0, clientGone = 0;
    let clientGoneWaiting = 0, clientGoneStreaming = 0;
    let hedgeCalls = 0, hedgeSent = 0, hedgeWon = 0;
    let totalAttemptsSum = 0, totalRefusedSum = 0, route429Calls = 0, routeLimitsTotal = 0;
    let routeWaitTotal = 0, timeoutsTotal = 0, savedRetryAfterSec = 0;
    let gzipCount = 0, gzipRawSum = 0, gzipOutSum = 0;

    const ttfoVals = [], totalVals = [], queueVals = [], reqBytesVals = [], responseBytesVals = [];
    const byAttempt = new Map();
    const byActivity = {};
    const byError = {};

    for (const r of modelReqs) {
      const ok = r.response_completed === true && r.outcome === 'completed';
      const gone = r.outcome === 'client_gone_before_completed';
      if (ok) completed++;
      else if (gone) {
        clientGone++;
        if (r.commit_reason) clientGoneStreaming++;
        else clientGoneWaiting++;
      }
      else {
        failed++;
        const code = r.error_code || r.outcome || 'unknown';
        byError[code] = (byError[code] || 0) + 1;
      }

      const refused = typeof r.refused === 'number' ? r.refused : Math.max(0, (r.attempts || 1) - 1);
      const isRetried = typeof r.retries === 'number' ? r.retries > 0 : (refused > 0 && (r.attempts || 0) > 1);
      const isHedgeWon = !isRetried && r.won_by_hedge === true;
      if (isRetried) {
        retried++;
        if (ok) {
          saved++;
          if (r.retry_after_s > 0) savedRetryAfterSec += r.retry_after_s * Math.max(1, refused);
        }
      } else if (isHedgeWon) {
        if (ok) {
          hedgeSaved++;
          saved++;
        }
      } else if (ok && (r.attempts || 0) >= 1) {
        firstTry++;
      }

      totalAttemptsSum += r.attempts || 0;
      totalRefusedSum += refused;
      if (r.hedges > 0) {
        hedgeCalls++;
        hedgeSent += r.hedges;
        if (r.won_by_hedge) hedgeWon++;
      }
      if (r.route_limits > 0) { route429Calls++; routeLimitsTotal += r.route_limits; }
      if (r.route_wait_ms > 0) routeWaitTotal += r.route_wait_ms;
      if (r.timeouts > 0) timeoutsTotal += r.timeouts;

      if (ok && Number.isFinite(r.first_event_ms)) ttfoVals.push(r.first_event_ms);
      if (ok && Number.isFinite(r.total_ms)) totalVals.push(r.total_ms);
      if (Number.isFinite(r.queue_ms)) queueVals.push(r.queue_ms);
      if (Number.isFinite(r.req_bytes)) reqBytesVals.push(r.req_bytes);
      if (Number.isFinite(r.response_bytes)) responseBytesVals.push(r.response_bytes);
      if (r.gzip_bytes > 0 && r.req_bytes > 0) {
        gzipCount++;
        gzipRawSum += r.req_bytes;
        gzipOutSum += r.gzip_bytes;
      }

      const act = r.first_activity || (r.first_text_ms != null ? 'output_text' : null);
      if (act) byActivity[act] = (byActivity[act] || 0) + 1;

      const attKey = (r.attempts || 0) >= 4 ? '4+' : String(r.attempts || 0);
      if (r.attempts >= 1) {
        let g = byAttempt.get(attKey);
        if (!g) { g = { label: attKey, count: 0, ok: 0, ttfo: [] }; byAttempt.set(attKey, g); }
        g.count++;
        if (ok) {
          g.ok++;
          if (Number.isFinite(r.first_event_ms)) g.ttfo.push(r.first_event_ms);
        }
      }
    }

    let attKnown = 0, attOverload = 0, attOutput = 0, att429 = 0, attTimeout = 0;
    let att1N = 0, att1Ov = 0, att2N = 0, att2Ov = 0;
    const headersVals = [], afterHeadersVals = [], streamVals = [];
    const byModelMap = new Map();
    for (const a of atts) {
      if (a.result === 'overload') {
        attKnown++; attOverload++;
        if (a.attempt === 1) { att1N++; att1Ov++; }
        else if (a.attempt === 2) { att2N++; att2Ov++; }
      } else if (a.result === 'output') {
        attKnown++; attOutput++;
        if (a.attempt === 1) att1N++;
        else if (a.attempt === 2) att2N++;
      } else if (a.reason === 'route_rate_limit_exceeded' || a.status === 429) {
        att429++;
      } else if (TIMEOUT_REASONS.has(a.reason)) {
        attTimeout++;
      }
      if ((a.result === 'overload' || a.result === 'output') && a.model) {
        let gm = byModelMap.get(a.model);
        if (!gm) { gm = { model: a.model, n: 0, overload: 0, outMs: [] }; byModelMap.set(a.model, gm); }
        gm.n++;
        if (a.result === 'overload') gm.overload++;
        else if (Number.isFinite(a.elapsed_ms)) gm.outMs.push(a.elapsed_ms);
      }
      if (Number.isFinite(a.headers_ms)) headersVals.push(a.headers_ms);
      if (Number.isFinite(a.headers_ms) && Number.isFinite(a.elapsed_ms) && a.elapsed_ms >= a.headers_ms) {
        afterHeadersVals.push(a.elapsed_ms - a.headers_ms);
      }
    }
    for (const r of modelReqs) {
      if (r.response_completed && Number.isFinite(r.total_ms) && Number.isFinite(r.first_event_ms) && r.total_ms >= r.first_event_ms) {
        streamVals.push(r.total_ms - r.first_event_ms);
      }
    }

    let modelsHit = 0, modelsMiss = 0, modelsBypass = 0;
    const cacheReasons = {};
    for (const m of modelsReqs) {
      if (m.models_cache === 'hit' || m.models_cache === 'joined') modelsHit++;
      else if (m.models_cache === 'miss') modelsMiss++;
      else if (m.models_cache === 'bypass') modelsBypass++;
      if (Array.isArray(m.cache_reasons)) {
        for (const cr of m.cache_reasons) cacheReasons[cr] = (cacheReasons[cr] || 0) + 1;
      }
    }

    const bucketMs = win === '15m' ? 60_000 : win === '1h' ? 60_000 : win === '6h' ? 5 * 60_000 : 15 * 60_000;
    const bucketCount = win === '15m' ? 15 : win === '1h' ? 60 : win === '6h' ? 72 : 96;
    const endBucket = Math.floor(now / bucketMs) * bucketMs;
    const startBucket = win === 'all' && atts.length
      ? Math.max(endBucket - (bucketCount - 1) * bucketMs, Math.floor(atts[0]._ts / bucketMs) * bucketMs)
      : endBucket - (bucketCount - 1) * bucketMs;
    const buckets = new Map();
    for (let t = startBucket; t <= endBucket; t += bucketMs) {
      buckets.set(t, { ts: t, output: 0, overload: 0, rate429: 0, timeout: 0, other: 0, ttfo: [] });
    }
    for (const a of atts) {
      const k = Math.floor(a._ts / bucketMs) * bucketMs;
      const b = buckets.get(k);
      if (!b) continue;
      if (a.result === 'output') b.output++;
      else if (a.result === 'overload') b.overload++;
      else if (a.reason === 'route_rate_limit_exceeded' || a.status === 429) b.rate429++;
      else if (TIMEOUT_REASONS.has(a.reason)) b.timeout++;
      else b.other++;
    }
    if (!atts.length && modelReqs.length) {
      for (const r of modelReqs) {
        const k = Math.floor(r._ts / bucketMs) * bucketMs;
        const b = buckets.get(k);
        if (!b) continue;
        const ref = typeof r.refused === 'number' ? r.refused : 0;
        b.overload += ref;
        if (r.outcome === 'completed') b.output++;
        else if (r.error_code === 'route_rate_limit_exceeded') b.rate429++;
        else b.other++;
      }
    }
    for (const r of modelReqs) {
      if (r.outcome === 'completed' && Number.isFinite(r.first_event_ms)) {
        const k = Math.floor(r._ts / bucketMs) * bucketMs;
        const b = buckets.get(k);
        if (b) b.ttfo.push(r.first_event_ms);
      }
    }
    const series = [...buckets.values()].map((b) => {
      const known = b.output + b.overload;
      const total = b.output + b.overload + b.rate429 + b.timeout + b.other;
      return {
        ts: b.ts,
        total,
        output: b.output,
        overload: b.overload,
        rate429: b.rate429,
        timeout: b.timeout,
        other: b.other,
        overloadPct: known ? Math.round((1000 * b.overload) / known) / 10 : null,
        ttfoP50: pct(b.ttfo, 0.5),
      };
    });

    // Always return all 4 attempt buckets so the UI funnel height never jumps
    const attemptBreakdown = ['1', '2', '3', '4+'].map((k) => {
      const g = byAttempt.get(k);
      return g
        ? { label: k, count: g.count, ok: g.ok, ttfoP50: pct(g.ttfo, 0.5) }
        : { label: k, count: 0, ok: 0, ttfoP50: null };
    });

    const nonCancelled = completed + failed;
    const rt = this.getRuntimeState();
    const cfg = this.controls?.getConfig ? this.controls.getConfig() : this.config;
    const recentRequests = reqs.slice(-120).reverse();
    const recentReqIds = new Set(recentRequests.map((r) => r.request_id).filter(Boolean));
    const recentAttTail = atts.slice(-120);
    const tailSet = new Set(recentAttTail);
    const extraAtts = atts.filter((a) => a.request_id && recentReqIds.has(a.request_id) && !tailSet.has(a));
    const recentAttempts = [...extraAtts, ...recentAttTail].reverse();

    const byModel = [...byModelMap.values()]
      .sort((a, b) => b.n - a.n)
      .slice(0, 5)
      .map((g) => ({
        model: g.model,
        n: g.n,
        overload: g.overload,
        overloadPct: Math.round((1000 * g.overload) / g.n) / 10,
        outP50: pct(g.outMs, 0.5),
      }));

    return {
      now,
      window: win,
      bucketMs,
      config: cfg,
      runtime: {
        ...rt,
        loadScale: this._loadScale(now, rt.queuePending),
        uptimeMs: now - cfg.startedAt,
        sseClients: this.clients.size,
      },
      active: [...this.active.values()].sort((a, b) => a.startedAt - b.startedAt),
      kpi: {
        modelCalls: modelReqs.length,
        completed,
        firstTry,
        retried,
        saved,
        hedgeSaved,
        failed,
        clientGone,
        clientGoneWaiting,
        clientGoneStreaming,
        hedges: { calls: hedgeCalls, sent: hedgeSent, won: hedgeWon },
        byModel,
        successRate: nonCancelled ? Math.round((1000 * completed) / nonCancelled) / 10 : null,
        firstTryRate: modelReqs.length ? Math.round((1000 * firstTry) / modelReqs.length) / 10 : null,
        attemptsPerCall: modelReqs.length ? Math.round((100 * totalAttemptsSum) / modelReqs.length) / 100 : null,
        totalAttempts: totalAttemptsSum,
        totalRefused: totalRefusedSum,
        overloadRate: attKnown ? Math.round((1000 * attOverload) / attKnown) / 10 : null,
        overloadCount: attOverload,
        knownAttempts: attKnown,
        attempt1OverloadPct: att1N ? Math.round((1000 * att1Ov) / att1N) / 10 : null,
        attempt2OverloadPct: att2N ? Math.round((1000 * att2Ov) / att2N) / 10 : null,
        savedWaitSec: Math.round(savedRetryAfterSec),
        route429Count: Math.max(att429, routeLimitsTotal),
        route429Calls,
        routeWaitMs: routeWaitTotal,
        timeoutsTotal: Math.max(attTimeout, timeoutsTotal),
        ttfo: { p50: pct(ttfoVals, 0.5), p90: pct(ttfoVals, 0.9), max: pct(ttfoVals, 1) },
        totalMs: { p50: pct(totalVals, 0.5), p90: pct(totalVals, 0.9), max: pct(totalVals, 1) },
        headersMs: { p50: pct(headersVals, 0.5), p90: pct(headersVals, 0.9), max: pct(headersVals, 1) },
        afterHeadersMs: { p50: pct(afterHeadersVals, 0.5), p90: pct(afterHeadersVals, 0.9), max: pct(afterHeadersVals, 1) },
        streamMs: { p50: pct(streamVals, 0.5), p90: pct(streamVals, 0.9), max: pct(streamVals, 1) },
        queueMs: { p50: pct(queueVals, 0.5), p90: pct(queueVals, 0.9), max: pct(queueVals, 1) },
        reqBytes: { p50: pct(reqBytesVals, 0.5), p90: pct(reqBytesVals, 0.9), max: pct(reqBytesVals, 1) },
        responseBytes: { p50: pct(responseBytesVals, 0.5), p90: pct(responseBytesVals, 0.9), max: pct(responseBytesVals, 1) },
        gzip: gzipCount ? { count: gzipCount, ratio: Math.round((1000 * gzipOutSum) / gzipRawSum) / 10 } : null,
        models: { total: modelsReqs.length, hit: modelsHit, miss: modelsMiss, bypass: modelsBypass, reasons: cacheReasons },
        errors: byError,
        activities: byActivity,
      },
      series,
      attemptBreakdown,
      recentRequests,
      recentAttempts,
      recentLogs: this.logs.slice(-120),
    };
  }

  async handleHttp(req, res) {
    const u = new URL(req.url, 'http://127.0.0.1');
    const p = u.pathname;

    if (req.method === 'GET') {
      if (p === '/' || p === '/_relay' || p === '/_relay/') {
        res.writeHead(200, {
          'content-type': 'text/html; charset=utf-8',
          'cache-control': 'no-store',
          'x-content-type-options': 'nosniff',
        });
        res.end(DASHBOARD_HTML);
        return true;
      }
      if (p === '/_relay/stats') {
        const win = parseWindow(u.searchParams.get('window') || '1h');
        sendJson(res, 200, this.snapshot(win));
        return true;
      }
      if (p === '/_relay/config') {
        sendJson(res, 200, { ok: true, config: this.controls?.getConfig ? this.controls.getConfig() : this.config });
        return true;
      }
      if (p === '/_relay/events') {
        if (this.clients.size >= MAX_SSE_CLIENTS) {
          sendJson(res, 503, { error: 'too_many_ui_clients' });
          return true;
        }
        const win = parseWindow(u.searchParams.get('window') || '1h');
        res.writeHead(200, {
          'content-type': 'text/event-stream; charset=utf-8',
          'cache-control': 'no-cache, no-transform',
          connection: 'keep-alive',
          'x-accel-buffering': 'no',
        });
        const client = { res, window: win };
        this.clients.add(client);
        req.once('close', () => this.clients.delete(client));
        res.once('close', () => this.clients.delete(client));
        this.lastBroadcastAt = Date.now();
        try {
          res.write(`event: snapshot\ndata: ${JSON.stringify(this.snapshot(win))}\n\n`);
        } catch {
          this.clients.delete(client);
        }
        return true;
      }
      return false;
    }

    if (req.method === 'POST' && (p === '/_relay/config' || p === '/_relay/config/reset' || p === '/_relay/restart')) {
      if (!this.controls) {
        sendJson(res, 501, { ok: false, errors: ['Controls not enabled'] });
        return true;
      }
      if (!isAllowedUiPost(req, this.config.port)) {
        sendJson(res, 403, { ok: false, errors: ['Forbidden: missing X-Relay-UI header or invalid origin'] });
        return true;
      }
      if (p === '/_relay/config') {
        let body;
        try { body = await readJsonBody(req); }
        catch (e) { sendJson(res, e.status || 400, { ok: false, errors: [e.message] }); return true; }
        const result = this.controls.applyConfig(body);
        sendJson(res, result.ok ? 200 : 400, result);
        return true;
      }
      if (p === '/_relay/config/reset') {
        const result = this.controls.resetConfig();
        sendJson(res, result.ok ? 200 : 500, result);
        return true;
      }
      if (p === '/_relay/restart') {
        const result = this.controls.restart();
        sendJson(res, 202, result);
        return true;
      }
    }

    return false;
  }
}

const DASHBOARD_HTML = `<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Codex Retry Relay — Live Telemetry</title>
<style>
  :root {
    --bg: #080d18;
    --bg-elev: #0e1628;
    --card: #131d32;
    --card-hover: #182540;
    --muted-bg: #1b2842;
    --border: rgba(148, 163, 184, 0.14);
    --border-strong: rgba(148, 163, 184, 0.26);
    --text: #f1f5f9;
    --text-sec: #94a3b8;
    --text-dim: #8c9db5;
    --page-width: 1840px;
    --green: #22c55e;
    --green-soft: rgba(34, 197, 94, 0.14);
    --amber: #f59e0b;
    --amber-soft: rgba(245, 158, 11, 0.15);
    --rose: #ff718a;
    --rose-soft: rgba(244, 63, 94, 0.15);
    --sky: #38bdf8;
    --sky-soft: rgba(56, 189, 248, 0.15);
    --violet: #a78bfa;
    --violet-soft: rgba(167, 139, 250, 0.15);
    --shadow: 0 1px 2px rgba(0, 0, 0, 0.35), inset 0 1px 0 rgba(255, 255, 255, 0.04);
    --radius: 12px;
    --radius-sm: 8px;
    --sans: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, system-ui, sans-serif;
    --mono: "JetBrains Mono", "Cascadia Code", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  }
  [data-theme="light"] {
    --bg: #f1f5f9;
    --bg-elev: #ffffff;
    --card: #ffffff;
    --card-hover: #f8fafc;
    --muted-bg: #e2e8f0;
    --border: rgba(15, 23, 42, 0.10);
    --border-strong: rgba(15, 23, 42, 0.20);
    --text: #0f172a;
    --text-sec: #475569;
    --text-dim: #52647b;
    --green: #13753b;
    --green-soft: rgba(22, 163, 74, 0.12);
    --amber: #985004;
    --amber-soft: rgba(217, 119, 6, 0.12);
    --rose: #bb123e;
    --rose-soft: rgba(225, 29, 72, 0.12);
    --sky: #03659a;
    --sky-soft: rgba(2, 132, 199, 0.12);
    --violet: #6d28d9;
    --violet-soft: rgba(124, 58, 237, 0.12);
    --shadow: 0 1px 3px rgba(15, 23, 42, 0.06), 0 1px 2px rgba(15, 23, 42, 0.04);
  }
  * { box-sizing: border-box; }
  html { scrollbar-gutter: stable; overflow-y: scroll; }
  html, body {
    margin: 0;
    padding: 0;
    background: var(--bg);
    color: var(--text);
    font-family: var(--sans);
    font-size: 13px;
    line-height: 1.45;
    -webkit-font-smoothing: antialiased;
  }
  .num, code, pre, .mono { font-family: var(--mono); font-variant-numeric: tabular-nums; }
  button {
    font-family: inherit;
    font-size: 12px;
    color: var(--text);
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    padding: 6px 10px;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
    white-space: nowrap;
    transition: background 140ms ease, border-color 140ms ease, color 140ms ease;
  }
  button:hover:not(:disabled) { background: var(--card-hover); border-color: var(--border-strong); }
  button:disabled { opacity: 0.45; cursor: not-allowed; }
  button:focus-visible, input:focus-visible { outline: 2px solid var(--sky); outline-offset: 2px; }
  button[aria-pressed="true"], button.active {
    background: var(--sky-soft);
    border-color: var(--sky);
    color: var(--sky);
    font-weight: 600;
  }
  .btn-primary { background: var(--sky-soft); border-color: var(--sky); color: var(--sky); font-weight: 600; }
  .btn-primary:hover:not(:disabled) { background: rgba(56, 189, 248, 0.24); }
  .btn-warn { background: var(--amber-soft); border-color: rgba(245, 158, 11, 0.45); color: var(--amber); font-weight: 600; }
  .btn-warn:hover:not(:disabled) { background: rgba(245, 158, 11, 0.24); }
  .btn-danger { background: var(--rose-soft); border-color: rgba(244, 63, 94, 0.45); color: var(--rose); font-weight: 600; }
  .btn-danger:hover:not(:disabled) { background: rgba(244, 63, 94, 0.24); }

  /* Sticky Topbar */
  .topbar {
    position: sticky;
    top: 0;
    z-index: 30;
    background: color-mix(in srgb, var(--bg-elev) 90%, transparent);
    backdrop-filter: blur(12px);
    border-bottom: 1px solid var(--border);
  }
  .topbar-inner {
    max-width: var(--page-width);
    margin: 0 auto;
    padding: 8px 20px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px 12px;
    flex-wrap: wrap;
  }
  .brand { display: flex; align-items: center; gap: 10px; }
  .brand-mark {
    width: 30px; height: 30px; border-radius: 8px;
    background: linear-gradient(135deg, rgba(56,189,248,0.22), rgba(34,197,94,0.22));
    border: 1px solid rgba(56,189,248,0.35);
    display: grid; place-items: center; color: var(--sky); flex-shrink: 0;
  }
  .brand h1 { margin: 0; font-size: 15px; font-weight: 650; letter-spacing: -0.01em; }
  .brand-sub { font-size: 11px; color: var(--text-sec); display: flex; flex-wrap: wrap; align-items: center; gap: 4px 8px; }
  .live-pill {
    display: inline-flex; align-items: center; gap: 6px;
    padding: 2px 9px; border-radius: 999px;
    font-size: 11px; font-weight: 600; letter-spacing: 0.03em;
    border: 1px solid transparent; white-space: nowrap;
    min-width: 72px; justify-content: center;
  }
  .live-pill.live { background: var(--green-soft); color: var(--green); border-color: rgba(34,197,94,0.3); }
  .live-pill.paused { background: var(--amber-soft); color: var(--amber); border-color: rgba(245,158,11,0.3); }
  .live-pill.offline { background: var(--rose-soft); color: var(--rose); border-color: rgba(244,63,94,0.3); }
  .dot { width: 7px; height: 7px; border-radius: 50%; background: currentColor; flex-shrink: 0; }
  .live-pill.live .dot { animation: pulse 1.8s ease-in-out infinite; }
  @keyframes pulse {
    0%, 100% { opacity: 1; transform: scale(1); }
    50% { opacity: 0.4; transform: scale(0.82); }
  }
  @media (prefers-reduced-motion: reduce) {
    .live-pill.live .dot, .radar-dot { animation: none !important; }
  }

  .controls { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
  .controls > button { padding: 5px 8px; }
  .seg {
    display: inline-flex; background: var(--bg);
    border: 1px solid var(--border); border-radius: var(--radius-sm);
    padding: 2px; gap: 2px;
  }
  .seg button {
    border: none; background: transparent; padding: 4px 9px;
    border-radius: 6px; color: var(--text-sec); font-weight: 500;
  }
  .seg button:hover { color: var(--text); background: var(--card); }
  .seg button.active { background: var(--card); color: var(--sky); box-shadow: 0 1px 2px rgba(0,0,0,0.2); }

  /* Main Container */
  .wrap {
    max-width: var(--page-width);
    margin: 0 auto;
    padding: 14px 20px 36px;
    display: flex;
    flex-direction: column;
    gap: 14px;
  }

  /* Config strip */
  .config-strip {
    display: flex;
    align-items: center;
    gap: 5px 6px;
    flex-wrap: wrap;
    min-height: 24px;
    font-size: 11px;
    color: var(--text-sec);
  }
  .cfg-chip {
    display: inline-flex; align-items: center; gap: 5px;
    padding: 2px 7px; background: var(--card);
    border: 1px solid var(--border); border-radius: 6px;
    max-width: 100%;
  }
  .cfg-chip strong { color: var(--text); font-weight: 600; font-family: var(--mono); overflow-wrap: anywhere; }
  .cfg-chip.saved { border-color: rgba(56, 189, 248, 0.4); color: var(--sky); cursor: pointer; }
  .cfg-chip.saved:hover { background: var(--sky-soft); }

  /* Alert Banner */
  .alert-banner {
    display: none;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    padding: 9px 14px;
    border-radius: var(--radius);
    background: var(--rose-soft);
    border: 1px solid rgba(244, 63, 94, 0.35);
    color: var(--text);
  }
  .alert-banner.show { display: flex; }
  .alert-banner.warn { background: var(--amber-soft); border-color: rgba(245, 158, 11, 0.35); }
  .alert-banner.healthy { background: var(--green-soft); border-color: rgba(34, 197, 94, 0.35); }
  .alert-banner.healthy .warning-icon, .alert-banner:not(.healthy) .healthy-icon { display: none; }
  .alert-left svg, .card-title svg { flex-shrink: 0; }
  .alert-banner.info { background: var(--sky-soft); border-color: rgba(56, 189, 248, 0.35); }
  .alert-left { display: flex; align-items: center; gap: 10px; font-weight: 600; overflow-wrap: anywhere; }
  .health-detail { font-size: 11.5px; font-weight: 500; color: var(--text-sec); }

  /* Cards */
  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    box-shadow: var(--shadow);
    padding: 14px 16px;
    min-width: 0;
  }
  .card-head {
    display: flex; align-items: center; justify-content: space-between;
    gap: 8px; margin-bottom: 12px; min-height: 20px; flex-wrap: wrap;
  }
  .card-title {
    font-size: 12px; font-weight: 600; text-transform: uppercase;
    letter-spacing: 0.05em; color: var(--text-sec);
    display: flex; align-items: center; gap: 7px;
  }
  .card-meta { font-size: 11.5px; color: var(--text-dim); white-space: nowrap; }

  /* Row 1: Fixed-Height Live Ops (zero vertical jump!) */
  .ops-grid {
    display: grid;
    grid-template-columns: clamp(378px, 26%, 450px) minmax(0, 1fr);
    gap: 14px;
    align-items: stretch;
  }
  @media (max-width: 1040px) { .ops-grid { grid-template-columns: 1fr; } }

  .gauge-wrap {
    display: grid;
    grid-template-columns: 140px 1fr;
    gap: 14px;
    align-items: center;
    min-height: 124px;
  }
  .gauge-box { position: relative; width: 140px; height: 96px; display: grid; place-items: center; }
  .gauge-val { position: absolute; bottom: 6px; text-align: center; }
  .gauge-box.unlimited .gauge-val { position: static; grid-area: 1 / 1; }
  .gauge-box.unlimited svg { display: none; }
  .gauge-big { font-size: 24px; font-weight: 700; line-height: 1.05; }
  .gauge-lbl { font-size: 11px; color: var(--text-sec); }

  .rt-meters { display: flex; flex-direction: column; gap: 9px; }
  .meter-row { display: flex; flex-direction: column; gap: 4px; }
  .meter-top { display: flex; flex-wrap: wrap; justify-content: space-between; column-gap: 6px; font-size: 11.5px; color: var(--text-sec); }
  .meter-top strong { color: var(--text); font-family: var(--mono); }
  .meter-top .scale { margin-right: auto; }
  .scale { color: var(--text-dim); font-size: 10.5px; white-space: nowrap; font-weight: 400; text-transform: none; letter-spacing: normal; }
  .bar-track { height: 6px; background: var(--muted-bg); border-radius: 99px; overflow: hidden; }
  .bar-fill { height: 100%; border-radius: 99px; transition: width 220ms ease, background 220ms ease; }
  @media (prefers-reduced-motion: reduce) { .bar-fill { transition: none; } }

  /* Active In-flight — FIXED HEIGHT so page never shifts when requests start/end */
  .active-list {
    display: flex;
    flex-direction: column;
    gap: 6px;
    height: 124px;
    overflow-y: auto;
    scrollbar-gutter: stable;
  }
  .active-empty {
    height: 100%;
    display: flex; align-items: center; justify-content: center; gap: 10px;
    color: var(--text-dim); border: 1px dashed var(--border);
    border-radius: var(--radius-sm); font-size: 12.5px;
  }
  .radar-dot {
    width: 8px; height: 8px; border-radius: 50%;
    background: var(--green); box-shadow: 0 0 0 4px var(--green-soft);
    animation: pulse 2.2s ease-in-out infinite;
  }
  .active-item {
    display: grid;
    grid-template-columns: 74px 104px 1fr 170px 64px;
    align-items: center;
    gap: 10px;
    padding: 7px 11px;
    border-radius: var(--radius-sm);
    background: var(--bg-elev);
    border: 1px solid var(--border);
    font-size: 12px;
    flex-shrink: 0;
  }
  .active-item strong { text-align: right; }

  /* Keep room for two lines of telemetry, growing the entire row if needed. */
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(6, minmax(0, 1fr));
    gap: 12px;
  }
  @media (max-width: 1230px) { .kpi-grid { grid-template-columns: repeat(3, minmax(0, 1fr)); } }
  @media (max-width: 680px) { .kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  .kpi {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    box-shadow: var(--shadow);
    padding: 13px 14px;
    display: flex; flex-direction: column; gap: 4px;
    position: relative; overflow: hidden; overflow-wrap: anywhere;
    min-height: 112px;
  }
  .kpi::before {
    content: ""; position: absolute; top: 0; left: 0; right: 0; height: 2px;
    background: var(--kpi-accent, transparent); opacity: 0.75;
  }
  .kpi-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--text-sec); }
  .kpi-value { font-size: 23px; font-weight: 700; letter-spacing: -0.02em; line-height: 1.15; margin-top: 1px; }
  .kpi-sub { font-size: 11px; color: var(--text-sec); display: flex; flex-wrap: wrap; gap: 2px 8px; margin-top: auto; line-height: 1.35; }
  @media (min-width: 1600px) {
    .kpi-label, .kpi-sub, .card-meta, .config-strip { font-size: 12px; }
    .kpi { min-height: 116px; }
  }

  /* Row 3: Matched-Height Charts */
  .charts-grid {
    display: grid;
    grid-template-columns: 1.65fr 1fr;
    gap: 14px;
    align-items: stretch;
  }
  @media (max-width: 1080px) { .charts-grid { grid-template-columns: 1fr; } }

  .chart-legend { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; font-size: 11.5px; color: var(--text-sec); }
  .leg-item { display: inline-flex; align-items: center; gap: 5px; }
  .leg-swatch { width: 9px; height: 9px; border-radius: 2px; }
  .leg-line { width: 14px; height: 2px; border-radius: 2px; }

  .chart-shell { position: relative; width: 100%; height: 284px; overflow: clip; }
  .chart-shell svg { width: 100%; height: 100%; display: block; }
  .tooltip {
    position: absolute; pointer-events: none; z-index: 20;
    background: var(--bg-elev); border: 1px solid var(--border-strong);
    border-radius: var(--radius-sm); padding: 8px 10px; font-size: 11.5px;
    box-shadow: 0 8px 24px rgba(0, 0, 0, 0.45); min-width: 170px;
    opacity: 0; transition: opacity 90ms ease;
  }
  .tooltip.show { opacity: 1; }
  .tt-title { font-weight: 650; margin-bottom: 5px; color: var(--text); font-family: var(--mono); }
  .tt-row { display: flex; justify-content: space-between; gap: 14px; color: var(--text-sec); }
  .tt-row strong { color: var(--text); font-family: var(--mono); }

  /* Right analytics column — stable vertical sizing */
  .sub-section + .sub-section { margin-top: 12px; padding-top: 12px; border-top: 1px solid var(--border); }
  .sub-title { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--text-dim); margin-bottom: 8px; }
  .sub-title:has(.scale) { display: flex; justify-content: space-between; flex-wrap: wrap; gap: 2px 8px; }
  .wf-list, .funnel-grid {
    display: grid; grid-template-columns: max-content minmax(0, 1fr) max-content;
    gap: 6px 10px; font-size: 11.5px;
  }
  .wf-row, .funnel-row {
    display: grid; grid-column: 1 / -1; grid-template-columns: subgrid;
    align-items: center; min-height: 18px; white-space: nowrap;
  }
  .wf-lbl { color: var(--text-sec); white-space: nowrap; }
  .wf-val { text-align: right; color: var(--text); font-family: var(--mono); white-space: nowrap; }

  .pill-row { display: flex; flex-wrap: wrap; gap: 6px; min-height: 26px; align-items: center; }
  .mini-pill {
    display: inline-flex; align-items: center; gap: 5px;
    padding: 2px 8px; border-radius: 999px;
    background: var(--bg-elev); border: 1px solid var(--border);
    font-size: 11px; color: var(--text-sec); max-width: 100%; overflow-wrap: anywhere;
  }
  .mini-pill strong { color: var(--text); font-family: var(--mono); flex-shrink: 0; }

  /* Badges */
  .badge {
    display: inline-flex; align-items: center; justify-content: center; gap: 4px;
    padding: 2px 7px; border-radius: 6px;
    font-size: 11px; font-weight: 600; white-space: nowrap;
  }
  .b-green { background: var(--green-soft); color: var(--green); }
  .b-amber { background: var(--amber-soft); color: var(--amber); }
  .b-rose { background: var(--rose-soft); color: var(--rose); }
  .b-sky { background: var(--sky-soft); color: var(--sky); }
  .b-violet { background: var(--violet-soft); color: var(--violet); }
  .b-muted { background: var(--muted-bg); color: var(--text-sec); }

  /* Row 4: Feed & Fixed-Layout Tables (zero column width jitter!) */
  .tabs-bar {
    display: flex; align-items: center; justify-content: space-between;
    gap: 10px; flex-wrap: wrap; margin-bottom: 10px;
  }
  .tab-btns { display: flex; gap: 6px; flex-wrap: wrap; }
  .filter-bar { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .search-input {
    background: var(--bg); color: var(--text);
    border: 1px solid var(--border); border-radius: var(--radius-sm);
    padding: 5px 10px; font-size: 12px; width: 210px;
  }
  .search-input::placeholder { color: var(--text-dim); }

  .table-wrap {
    overflow-x: auto;
    height: 410px;
    overflow-y: scroll;
    scrollbar-gutter: stable;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
  }
  table {
    width: 100%;
    min-width: 1180px;
    border-collapse: collapse;
    table-layout: fixed;
    font-size: 12px;
  }
  /* The request feed has several compact numeric columns. Keep Attempts from
     consuming the same width as the endpoint and model columns, while leaving
     enough room for the detail summary. */
  table.request-table {
    min-width: 1100px;
  }
  .request-table thead th { padding: 7px 8px; }
  .request-table tbody td { padding: 6px 8px; }
  .request-table th:nth-child(6), .request-table td:nth-child(6) { padding-left: 5px; padding-right: 5px; }
  thead th {
    position: sticky; top: 0; z-index: 2;
    background: var(--bg-elev); color: var(--text-sec);
    font-weight: 600; font-size: 11px; text-transform: uppercase;
    letter-spacing: 0.04em; text-align: left;
    padding: 8px 10px; border-bottom: 1px solid var(--border);
    white-space: normal;
  }
  tbody tr { border-bottom: 1px solid var(--border); transition: background 100ms ease; }
  tbody tr.clickable { cursor: pointer; }
  tbody tr.clickable:focus-visible { outline: 2px solid var(--sky); outline-offset: -2px; }
  tbody tr.clickable:hover { background: var(--card-hover); }
  tbody td {
    padding: 7px 10px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    vertical-align: middle;
  }
  th:last-child, td:last-child { padding-right: 16px; }
  tbody tr.detail-row { background: var(--bg); }
  tbody tr.detail-row td { white-space: normal; overflow: visible; padding: 10px 14px; }
  .detail-pre {
    margin: 0; font-size: 11.5px; line-height: 1.45;
    color: var(--text-sec); max-height: 220px; overflow: auto;
    white-space: pre-wrap; word-break: break-all;
  }
  .detail-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
  .detail-layout { display: grid; grid-template-columns: minmax(260px, 0.9fr) minmax(280px, 1.1fr); gap: 14px; }
  .detail-section { min-width: 0; }
  .detail-section-title { font-size: 11px; font-weight: 650; text-transform: uppercase; letter-spacing: 0.04em; color: var(--text-dim); margin-bottom: 7px; }
  .attempt-timeline { display: flex; flex-direction: column; gap: 6px; }
  .attempt-step { display: grid; grid-template-columns: 30px 1fr auto; gap: 8px; align-items: center; padding: 7px 9px; border: 1px solid var(--border); border-radius: var(--radius-sm); background: var(--card); }
  .attempt-step .step-num { width: 22px; height: 22px; border-radius: 50%; display: grid; place-items: center; font: 11px var(--mono); background: var(--muted-bg); color: var(--text-sec); }
  .attempt-step .step-main { min-width: 0; }
  .attempt-step .step-main strong { display: block; font-size: 12px; overflow-wrap: anywhere; }
  .attempt-step .step-main span { display: block; color: var(--text-dim); font-size: 11px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .attempt-step .step-time { text-align: right; font: 11px var(--mono); color: var(--text-sec); }
  .attempt-step.ok .step-num { background: var(--green-soft); color: var(--green); }
  .attempt-step.warn .step-num { background: var(--amber-soft); color: var(--amber); }
  .attempt-step.err .step-num { background: var(--rose-soft); color: var(--rose); }
  @media (max-width: 760px) { .detail-layout { grid-template-columns: 1fr; } }

  /* Live Log */
  .log-box {
    background: var(--bg); border: 1px solid var(--border);
    border-radius: var(--radius-sm); padding: 10px 12px;
    height: 410px; overflow-y: scroll; scrollbar-gutter: stable;
    font-family: var(--mono); font-size: 11.5px; line-height: 1.5;
  }
  .log-line { padding: 1px 0; white-space: pre-wrap; word-break: break-word; color: var(--text-sec); }
  .log-line.ok { color: var(--green); }
  .log-line.warn { color: var(--amber); }
  .log-line.err { color: var(--rose); }
  .log-line.info { color: var(--sky); }

  /* Settings Slide-Over Drawer & Restart Modal */
  .scrim {
    position: fixed; inset: 0; z-index: 60;
    background: rgba(2, 6, 23, 0.62);
    backdrop-filter: blur(3px);
    opacity: 0; pointer-events: none;
    transition: opacity 180ms ease;
  }
  .scrim.open { opacity: 1; pointer-events: auto; }

  .drawer {
    position: fixed; top: 0; right: 0; bottom: 0; z-index: 70;
    width: min(490px, 100%);
    background: var(--bg-elev);
    border-left: 1px solid var(--border-strong);
    box-shadow: -12px 0 40px rgba(0, 0, 0, 0.5);
    display: flex; flex-direction: column;
    transform: translateX(102%);
    visibility: hidden;
    transition: transform 200ms cubic-bezier(0.22, 1, 0.36, 1), visibility 0s 200ms;
  }
  .drawer.open { transform: translateX(0); visibility: visible; transition-delay: 0s; }
  html:has(.scrim.open) { overflow: hidden; }
  .drawer-head {
    padding: 14px 18px;
    border-bottom: 1px solid var(--border);
    display: flex; align-items: center; justify-content: space-between; gap: 10px;
  }
  .drawer-head h2 { margin: 0; font-size: 15px; font-weight: 650; }
  .drawer-body {
    flex: 1; overflow-y: auto; padding: 16px 18px;
    display: flex; flex-direction: column; gap: 16px;
  }
  .drawer-foot {
    padding: 12px 18px;
    border-top: 1px solid var(--border);
    background: var(--card);
    display: flex; flex-direction: column; gap: 8px;
  }
  .foot-actions { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; }
  .foot-right { display: flex; gap: 8px; flex-wrap: wrap; margin-left: auto; justify-content: flex-end; }

  .form-sec { display: flex; flex-direction: column; gap: 10px; }
  .form-sec-title {
    font-size: 11px; font-weight: 650; text-transform: uppercase;
    letter-spacing: 0.05em; color: var(--text-dim);
    padding-bottom: 4px; border-bottom: 1px solid var(--border);
  }
  .field-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
  .field { display: flex; flex-direction: column; gap: 4px; min-width: 0; }
  .field-grid label { flex: 1; align-items: flex-end; gap: 4px; }
  .field.full { grid-column: 1 / -1; }
  .field label { font-size: 11.5px; font-weight: 500; color: var(--text-sec); display: flex; justify-content: space-between; }
  .field.full label { flex-wrap: wrap; gap: 4px; }
  .field label span { color: var(--text-dim); font-family: var(--mono); font-size: 10.5px; }
  .field input[type="number"], .field input[type="text"] {
    width: 100%; background: var(--bg); color: var(--text);
    border: 1px solid var(--border); border-radius: var(--radius-sm);
    padding: 6px 9px; font-family: var(--mono); font-size: 12px;
  }
  .quick-row { display: flex; gap: 6px; margin-top: 2px; }
  .quick-row button { padding: 3px 8px; font-size: 11px; }

  .toggle-row {
    display: flex; align-items: center; justify-content: space-between; gap: 12px;
    padding: 7px 10px; border-radius: var(--radius-sm);
    background: var(--card); border: 1px solid var(--border);
  }
  .toggle-info { display: flex; flex-direction: column; }
  .toggle-info strong { font-size: 12px; font-weight: 600; color: var(--text); }
  .toggle-info span { font-size: 11px; color: var(--text-dim); }
  .switch { position: relative; width: 36px; height: 20px; flex-shrink: 0; }
  .switch input { opacity: 0; width: 0; height: 0; position: absolute; }
  .slider {
    position: absolute; inset: 0; border-radius: 99px; cursor: pointer;
    background: var(--muted-bg); border: 1px solid var(--border-strong);
    transition: background 150ms ease, border-color 150ms ease;
  }
  .slider::before {
    content: ""; position: absolute; width: 14px; height: 14px; left: 2px; top: 2px;
    border-radius: 50%; background: var(--text-sec);
    transition: transform 150ms ease, background 150ms ease;
  }
  .switch input:checked + .slider { background: var(--sky-soft); border-color: var(--sky); }
  .switch input:checked + .slider::before { transform: translateX(16px); background: var(--sky); }
  .switch input:focus-visible + .slider { outline: 2px solid var(--sky); outline-offset: 2px; }

  .err-box {
    display: none; padding: 8px 10px; border-radius: var(--radius-sm);
    background: var(--rose-soft); border: 1px solid rgba(244, 63, 94, 0.35);
    color: var(--rose); font-size: 11.5px;
  }
  .err-box.show { display: block; }

  /* Restart Confirm Modal */
  .modal {
    position: fixed; top: 50%; left: 50%; z-index: 80;
    transform: translate(-50%, -50%) scale(0.96);
    width: min(400px, calc(100vw - 32px));
    background: var(--bg-elev);
    border: 1px solid var(--border-strong);
    border-radius: var(--radius);
    box-shadow: 0 20px 50px rgba(0, 0, 0, 0.55);
    padding: 18px;
    opacity: 0; pointer-events: none; visibility: hidden;
    transition: opacity 150ms ease, transform 150ms ease, visibility 0s 150ms;
  }
  .modal.open { opacity: 1; pointer-events: auto; visibility: visible; transition-delay: 0s; transform: translate(-50%, -50%) scale(1); }
  .modal h3 { margin: 0 0 8px; font-size: 15px; font-weight: 650; }
  .modal p { margin: 0 0 14px; color: var(--text-sec); font-size: 12.5px; }
  .modal-warn {
    padding: 8px 10px; border-radius: var(--radius-sm); margin-bottom: 14px;
    background: var(--amber-soft); border: 1px solid rgba(245, 158, 11, 0.35);
    color: var(--amber); font-size: 12px; font-weight: 500;
  }
  .modal-foot { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 8px; }
  .dirty-note { display: none; align-items: center; gap: 6px; color: var(--amber); font-size: 11px; }
  .dirty-note.show { display: inline-flex; }
  .field label .restart-badge { color: var(--amber); font-family: var(--sans); font-size: 10px; }
  .chart-data { margin-top: 8px; border-top: 1px solid var(--border); padding-top: 7px; }
  .chart-data summary { cursor: pointer; color: var(--text-sec); font-size: 11px; }
  #timelineTable { max-height: 250px; overflow: auto; margin-top: 7px; }
  .chart-data table { min-width: 100%; width: auto; table-layout: auto; font-size: 11px; }
  .chart-data th { white-space: nowrap; }
  .chart-data th, .chart-data td { padding: 4px 6px; text-align: right; border-bottom: 1px solid var(--border); }
  .chart-data th:first-child, .chart-data td:first-child { text-align: left; }
  .sr-only { position: absolute !important; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; border: 0; }

  /* Toast */
  .toast {
    position: fixed; bottom: 18px; right: 20px; z-index: 90;
    background: var(--bg-elev); color: var(--text);
    border: 1px solid var(--border-strong);
    border-radius: var(--radius-sm);
    padding: 9px 14px; font-size: 12px; font-weight: 500;
    box-shadow: 0 10px 30px rgba(0, 0, 0, 0.45);
    opacity: 0; transform: translateY(8px); pointer-events: none;
    transition: opacity 160ms ease, transform 160ms ease;
  }
  .toast.show { opacity: 1; transform: translateY(0); }
  .toast.ok { border-color: rgba(34, 197, 94, 0.5); color: var(--green); }
  .toast.warn { border-color: rgba(245, 158, 11, 0.5); color: var(--amber); }
  .toast.err { border-color: rgba(244, 63, 94, 0.5); color: var(--rose); }

  .hidden { display: none !important; }
  .right { text-align: right; }
  .muted { color: var(--text-sec); }
  .dim { color: var(--text-dim); }
  @media (max-width: 760px) {
    .topbar { position: static; }
    .topbar-inner, .wrap { padding-inline: 12px; }
    .card, .kpi { padding: 12px; }
    .ops-grid, .charts-grid { grid-template-columns: minmax(0, 1fr); }
    .gauge-wrap { gap: 6px; }
    .alert-banner { flex-wrap: wrap; gap: 4px; overflow-wrap: anywhere; }
    .chart-legend { gap: 5px 10px; }
    .active-item { grid-template-columns: auto 1fr auto; gap: 5px 10px; }
    .active-hide-sm { display: none; }
    .active-item .badge { justify-self: start; }
    .active-item > :nth-child(3) { grid-column: 1 / -1; grid-row: 2; }
    .active-item strong { grid-column: 3; grid-row: 1; }
    .active-empty { padding: 12px; }
    .radar-dot { flex-shrink: 0; }
    .filter-bar, .filter-bar .seg, .quick-row { flex-wrap: wrap; }
  }
  @media (max-width: 420px) {
    .field-grid { grid-template-columns: 1fr; }
    .drawer-head, .drawer-body, .drawer-foot { padding-inline: 12px; }
    .kpi-value { font-size: 20px; }
    .gauge-wrap { grid-template-columns: 1fr; }
    .gauge-box { justify-self: center; }
    .wf-row .bar-track, .funnel-row .bar-track { grid-column: 1 / -1; grid-row: 2; }
    .wf-row .wf-val, .funnel-row .right { grid-column: 3; }
  }
</style>
</head>
<body>

<header class="topbar">
  <div class="topbar-inner">
    <div class="brand">
      <div class="brand-mark" aria-hidden="true">
        <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
          <polyline points="22 12 18 12 15 21 9 3 6 12 2 12"></polyline>
        </svg>
      </div>
      <div>
        <h1 data-i18n="brand">Codex Retry Relay</h1>
        <div class="brand-sub">
          <span id="livePill" class="live-pill offline"><span class="dot"></span><span id="liveLabel">CONNECTING</span></span>
          <span id="updatedAt" class="mono">Waiting for stream...</span>
        </div>
      </div>
    </div>

    <div class="controls">
       <div class="seg" role="group" aria-label="Time window" data-i18n-aria="timeWindow">
        <button data-win="15m">15m</button>
        <button data-win="1h" class="active">1h</button>
        <button data-win="6h">6h</button>
        <button data-win="24h">24h</button>
        <button data-win="all" data-i18n="all">All</button>
      </div>
       <button id="settingsBtn" title="Configure relay parameters (S)" data-i18n-title="settingsTitle">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="3"></circle><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"></path></svg>
         <span data-i18n="settings">Settings</span>
      </button>
       <button id="restartBtn" class="btn-warn" title="Restart relay process" data-i18n-title="restartTitle">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><polyline points="23 4 23 10 17 10"></polyline><path d="M20.49 15a9 9 0 1 1-2.12-9.36L23 10"></path></svg>
         <span data-i18n="restart">Restart</span>
      </button>
       <button id="pauseBtn" aria-pressed="false" title="Pause / Resume live updates (P)" data-i18n-title="pauseTitle">
        <svg id="pauseIcon" width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><rect x="6" y="4" width="4" height="16"></rect><rect x="14" y="4" width="4" height="16"></rect></svg>
         <span id="pauseText" data-i18n="pause">Pause</span>
      </button>
       <button id="exportBtn" title="Download current telemetry JSON" data-i18n-title="jsonTitle">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"></path><polyline points="7 10 12 15 17 10"></polyline><line x1="12" y1="15" x2="12" y2="3"></line></svg>
         <span data-i18n="json">JSON</span>
      </button>
       <button id="reportBtn" title="Download incident report" data-i18n-title="reportTitle">
         <span aria-hidden="true">▤</span><span data-i18n="report">Report</span>
       </button>
       <button id="langBtn" title="Switch language" aria-label="Switch language">RU</button>
      <button id="themeBtn" title="Toggle light / dark theme (T)">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="5"></circle><line x1="12" y1="1" x2="12" y2="3"></line><line x1="12" y1="21" x2="12" y2="23"></line><line x1="4.22" y1="4.22" x2="5.64" y2="5.64"></line><line x1="18.36" y1="18.36" x2="19.78" y2="19.78"></line><line x1="1" y1="12" x2="3" y2="12"></line><line x1="21" y1="12" x2="23" y2="12"></line><line x1="4.22" y1="19.78" x2="5.64" y2="18.36"></line><line x1="18.36" y1="5.64" x2="19.78" y2="4.22"></line></svg>
         <span id="themeText" data-i18n="light">Light</span>
      </button>
    </div>
  </div>
</header>

<main class="wrap">
  <div id="configStrip" class="config-strip" aria-label="Relay configuration"></div>

  <div id="alertBanner" class="alert-banner" role="status" aria-live="polite">
    <div class="alert-left">
      <svg class="healthy-icon" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="var(--green)" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="m8 12 3 3 5-6"/></svg>
      <svg class="warning-icon" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"></path><line x1="12" y1="9" x2="12" y2="13"></line><line x1="12" y1="17" x2="12.01" y2="17"></line></svg>
       <span id="alertText"></span>
    </div>
       <span id="alertRight" class="mono"></span>
  </div>

  <!-- Row 1: Real-Time Ops -->
  <section class="ops-grid">
    <div class="card">
      <div class="card-head">
        <div class="card-title">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="10"></circle><polyline points="12 6 12 12 16 14"></polyline></svg>
           <span data-i18n="capacity">Live Capacity &amp; Queue</span>
        </div>
        <span id="rtClients" class="card-meta mono">1 viewer</span>
      </div>
      <div class="gauge-wrap">
        <div class="gauge-box unlimited" id="rpmGauge">
          <svg width="140" height="96" viewBox="0 0 140 96" aria-hidden="true">
            <path d="M 16 82 A 54 54 0 0 1 124 82" fill="none" stroke="var(--muted-bg)" stroke-width="11" stroke-linecap="round"></path>
            <path id="rpmArc" d="M 16 82 A 54 54 0 0 1 124 82" pathLength="100" fill="none" stroke="var(--green)" stroke-width="11" stroke-linecap="round" stroke-dasharray="100" stroke-dashoffset="100"></path>
          </svg>
          <div class="gauge-val">
            <div id="rpmValue" class="gauge-big num">—</div>
            <div id="rpmCap" class="gauge-lbl mono">RPM</div>
          </div>
        </div>
        <div class="rt-meters">
          <div class="meter-row">
             <div class="meter-top" data-i18n-title="queueHint"><span data-i18n="queueDepth">Queue Depth</span><span class="scale" id="sQueue"></span><strong id="mQueue">—</strong></div>
            <div class="bar-track"><div id="bQueue" class="bar-fill" style="width:0%;background:var(--violet)"></div></div>
          </div>
          <div class="meter-row">
             <div class="meter-top"><span data-i18n="retryTokens">Retry Tokens</span><strong id="mTokens">—</strong></div>
            <div class="bar-track"><div id="bTokens" class="bar-fill" style="width:0%;background:var(--sky)"></div></div>
          </div>
          <div class="meter-row">
             <div class="meter-top" data-i18n-title="inflightHint"><span data-i18n="inflight">In-Flight Turns</span><span class="scale" id="sInflight"></span><strong id="mInflight">—</strong></div>
            <div class="bar-track"><div id="bInflight" class="bar-fill" style="width:0%;background:var(--green)"></div></div>
          </div>
          <div class="meter-row">
             <div class="meter-top"><span data-i18n="modelsCache">Models Cache</span><strong id="mCache">0 entries</strong></div>
          </div>
        </div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <div class="card-title">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"></polygon></svg>
           <span data-i18n="activeRequests">Active In-Flight Requests</span>
        </div>
        <span id="activeCount" class="card-meta mono">0 active</span>
      </div>
      <div id="activeList" class="active-list">
         <div class="active-empty"><span class="radar-dot"></span><span data-i18n="noActive">No active model requests — listening on localhost</span></div>
      </div>
    </div>
  </section>

  <!-- Row 2: 6 KPI Cards -->
  <section class="kpi-grid" aria-label="Key metrics">
    <div class="kpi" style="--kpi-accent: var(--green)">
      <div class="kpi-label" data-i18n="successRate">Success Rate</div>
      <div id="kSuccess" class="kpi-value num">—</div>
      <div id="kSuccessSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--amber)">
      <div class="kpi-label" data-i18n="overloadRate">Overload Rate</div>
      <div id="kOverload" class="kpi-value num">—</div>
      <div id="kOverloadSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--sky)">
      <div class="kpi-label" data-i18n="firstOutput">First Output (p50)</div>
      <div id="kTtfo" class="kpi-value num">—</div>
      <div id="kTtfoSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--green)">
      <div class="kpi-label" data-i18n="recovered">Recovered by Relay</div>
      <div id="kSaved" class="kpi-value num">—</div>
      <div id="kSavedSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--rose)">
      <div class="kpi-label" data-i18n="limits">429s &amp; Timeouts</div>
      <div id="kLimits" class="kpi-value num">—</div>
      <div id="kLimitsSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--violet)">
      <div class="kpi-label" data-i18n="modelsBody">Models Endpoint &amp; Body</div>
      <div id="kModels" class="kpi-value num">—</div>
      <div id="kModelsSub" class="kpi-sub"></div>
    </div>
  </section>

  <!-- Row 3: Charts -->
  <section class="charts-grid">
    <div class="card">
      <div class="card-head">
        <div class="card-title">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><line x1="18" y1="20" x2="18" y2="10"></line><line x1="12" y1="20" x2="12" y2="4"></line><line x1="6" y1="20" x2="6" y2="14"></line></svg>
           <span data-i18n="timeline">Throughput &amp; Overload Timeline</span>
        </div>
        <div class="chart-legend">
           <span class="leg-item"><span class="leg-swatch" style="background:var(--green)"></span><span data-i18n="output">Output</span></span>
           <span class="leg-item"><span class="leg-swatch" style="background:var(--amber)"></span><span data-i18n="overload">Overload</span></span>
           <span class="leg-item"><span class="leg-swatch" style="background:var(--rose)"></span><span data-i18n="limits">429s &amp; Timeouts</span></span>
           <span class="leg-item"><span class="leg-swatch" style="background:var(--text-dim)"></span><span data-i18n="other">Other</span></span>
           <span class="leg-item"><span class="leg-line" style="background:var(--sky)"></span><span data-i18n="overloadPct">Overload %</span></span>
        </div>
      </div>
      <div class="chart-shell" id="chartShell">
        <svg id="timelineSvg" role="img" aria-label="Throughput and overload chart"></svg>
        <div id="chartTooltip" class="tooltip"></div>
      </div>
      <details class="chart-data">
        <summary data-i18n="showTable">Show data table</summary>
        <div id="timelineTable"></div>
      </details>
    </div>

    <div class="card">
      <div class="card-head">
        <div class="card-title">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><rect x="3" y="3" width="18" height="18" rx="2"></rect><line x1="3" y1="9" x2="21" y2="9"></line><line x1="9" y1="21" x2="9" y2="9"></line></svg>
           <span data-i18n="latencyAttempts">Latency Profile &amp; Attempts</span>
        </div>
      </div>
      <div class="sub-section">
        <div class="sub-title"><span data-i18n="latencyBreakdown">Latency Breakdown</span><span class="scale" id="latencyScale"></span></div>
        <div id="waterfall" class="wf-list"></div>
      </div>
      <div class="sub-section">
        <div class="sub-title"><span data-i18n="attemptsPerCall">Attempts per Call</span><span class="scale" data-i18n="attemptScale"></span></div>
        <div id="attemptFunnel" class="funnel-grid"></div>
      </div>
      <div class="sub-section">
        <div class="sub-title" data-i18n="activityType">First Activity Type</div>
        <div id="activityPills" class="pill-row"></div>
      </div>
      <div id="modelAnalytics" class="sub-section hidden">
        <div class="sub-title" data-i18n="modelsHedges">Models &amp; Spare Copies</div>
        <div id="modelPills" class="pill-row"></div>
      </div>
    </div>
  </section>

  <!-- Row 4: Live Feed -->
  <section class="card">
    <div class="tabs-bar">
      <div class="tab-btns" role="tablist">
         <button role="tab" data-tab="requests" class="active"><span data-i18n="modelRequests">Model Requests</span> <span id="tabReqCount" class="mono dim">0</span></button>
         <button role="tab" data-tab="attempts"><span data-i18n="attempts">Attempts</span> <span id="tabAttCount" class="mono dim">0</span></button>
         <button role="tab" data-tab="logs"><span data-i18n="liveLog">Live Log</span> <span id="tabLogCount" class="mono dim">0</span></button>
      </div>
      <div class="filter-bar">
        <div id="reqFilters" class="seg">
           <button data-flt="all" class="active" data-i18n="all">All</button>
           <button data-flt="retried" data-i18n="retried">Retried</button>
           <button data-flt="errors" data-i18n="errors429">Errors / 429</button>
           <button data-flt="models" data-i18n="modelsGet">GET /models</button>
        </div>
        <label id="autoScrollWrap" class="hidden" style="display:inline-flex;align-items:center;gap:5px;font-size:12px;color:var(--text-sec);cursor:pointer;">
          <input id="autoScroll" type="checkbox" checked> Auto-scroll
        </label>
         <input id="searchBox" class="search-input" type="search" placeholder="Filter ID, model, error... (/)" data-i18n-placeholder="searchPlaceholder">
      </div>
    </div>

    <div id="panelRequests" class="table-wrap">
      <table class="request-table">
        <colgroup>
          <col style="width:6%">
          <col style="width:6%">
          <col style="width:10%">
          <col style="width:11%">
          <col style="width:8%">
          <col style="width:5.5%">
          <col style="width:5%">
          <col style="width:8%">
          <col style="width:7%">
          <col style="width:7%">
          <col style="width:7%">
          <col style="width:auto">
        </colgroup>
        <thead>
          <tr>
            <th>Time</th>
            <th>ID</th>
            <th>Endpoint</th>
            <th>Model</th>
            <th>Status</th>
            <th class="right">Attempts</th>
            <th class="right">Queue</th>
            <th class="right">First Out</th>
            <th class="right">Total</th>
            <th class="right" data-i18n="requestSize">Request</th>
            <th class="right" data-i18n="responseSize">Response</th>
            <th>Details</th>
          </tr>
        </thead>
        <tbody id="reqTbody"></tbody>
      </table>
    </div>

    <div id="panelAttempts" class="table-wrap hidden">
      <table>
        <colgroup>
          <col style="width:7%">
          <col style="width:5.5%">
          <col style="width:8.5%">
          <col style="width:3.5%">
          <col style="width:11%">
          <col style="width:9%">
          <col style="width:5%">
          <col style="width:8.5%">
          <col style="width:7.5%">
          <col style="width:10.5%">
          <col style="width:8.5%">
          <col style="width:auto">
        </colgroup>
        <thead>
          <tr>
            <th>Time</th>
            <th>Seq</th>
            <th>Req ID</th>
            <th class="right">#</th>
            <th>Model</th>
            <th>Result</th>
            <th class="right">HTTP</th>
            <th class="right">Headers</th>
            <th class="right">Decision</th>
            <th class="right" data-i18n="elapsed">Elapsed</th>
            <th class="right">Pending</th>
            <th>Reason</th>
          </tr>
        </thead>
        <tbody id="attTbody"></tbody>
      </table>
    </div>

    <div id="panelLogs" class="log-box hidden"></div>
  </section>
</main>

<!-- Scrim -->
<div id="scrim" class="scrim"></div>

<!-- Settings Slide-Over Drawer -->
<aside id="settingsDrawer" class="drawer" role="dialog" aria-modal="true" aria-labelledby="settingsTitle">
  <div class="drawer-head">
    <div>
       <h2 id="settingsTitle" data-i18n="relaySettings">Relay Settings</h2>
       <div class="dim" style="font-size:11px;"><span data-i18n="savedTo">Saved to</span> <span class="mono">relay.config.json</span> · <span data-i18n="appliesLive">Applies live or with restart</span></div>
    </div>
    <button id="closeSettingsBtn" aria-label="Close settings">
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><line x1="18" y1="6" x2="6" y2="18"></line><line x1="6" y1="6" x2="18" y2="18"></line></svg>
    </button>
  </div>
  <div class="drawer-body">
    <div class="form-sec">
       <div class="form-sec-title" data-i18n="trafficConcurrency">Traffic &amp; Concurrency</div>
      <div class="field-grid">
        <div class="field">
          <label>Parallel Attempts <span>1..4</span></label>
          <div id="cfgParallelSeg" class="seg" style="width:100%;justify-content:space-between;">
            <button type="button" data-par="1" style="flex:1">1</button>
            <button type="button" data-par="2" style="flex:1">2</button>
            <button type="button" data-par="3" style="flex:1">3</button>
            <button type="button" data-par="4" style="flex:1">4</button>
          </div>
        </div>
        <div class="field">
          <label for="cfgHedgeDelay">Hedge Delay (ms) <span>0..60000</span></label>
          <input id="cfgHedgeDelay" type="number" min="0" max="60000" step="100">
        </div>
        <div class="field">
          <label for="cfgHedgeRpm">Spare Copy RPM (0 = off) <span>0..10000</span></label>
          <input id="cfgHedgeRpm" type="number" min="0" max="10000">
        </div>
        <div class="field">
          <label for="cfgHedgeAfter">Spare Copy After Refusals <span>0..100</span></label>
          <input id="cfgHedgeAfter" type="number" min="0" max="100">
        </div>
        <div class="field">
          <label for="cfgHedgeBefore">Spare Copy After Silence (ms) <span>0..60000</span></label>
          <input id="cfgHedgeBefore" type="number" min="0" max="60000" step="100">
        </div>
        <div id="cfgHedgeHint" class="field full dim" style="display:none;font-size:11px;color:var(--amber);"></div>
        <div class="field">
          <label for="cfgMaxRpm">Max RPM (0 = off) <span>0..10000</span></label>
          <input id="cfgMaxRpm" type="number" min="0" max="10000">
        </div>
        <div class="field">
          <label for="cfgRetryBurst">Retry Burst <span>1..10000</span></label>
          <input id="cfgRetryBurst" type="number" min="1" max="10000">
        </div>
      </div>
    </div>

    <div class="form-sec">
       <div class="form-sec-title" data-i18n="routingProxy">Routing &amp; Proxy</div>
      <div class="field full">
        <label for="cfgProxy">Upstream Proxy URL <span id="cfgProxyHint">empty = direct</span></label>
        <input id="cfgProxy" type="text" placeholder="http://127.0.0.1:8080" autocomplete="off">
        <div class="quick-row">
          <button type="button" id="qProxyDirect">Direct (no proxy)</button>
          <button type="button" id="qProxyLocal">http://127.0.0.1:8080</button>
        </div>
      </div>
    </div>

    <div class="form-sec">
       <div class="form-sec-title" data-i18n="timeoutsBudget">Timeouts &amp; Retry Budget</div>
      <div class="field-grid">
        <div class="field">
          <label for="cfgHeadersTimeout">Headers Timeout (s) <span>0..86400</span></label>
          <input id="cfgHeadersTimeout" type="number" min="0" max="86400">
        </div>
        <div class="field">
          <label for="cfgAttemptTimeout">Attempt Timeout (s) <span>0..86400</span></label>
          <input id="cfgAttemptTimeout" type="number" min="0" max="86400">
        </div>
        <div class="field">
          <label for="cfgHold">Total Hold (s) <span>1..3600</span></label>
          <input id="cfgHold" type="number" min="1" max="3600">
        </div>
        <div class="field">
          <label for="cfgMax">Max Attempts <span>1..1000</span></label>
          <input id="cfgMax" type="number" min="1" max="1000">
        </div>
        <div class="field">
          <label for="cfgIdle">Stream Idle (s) <span>0..86400</span></label>
          <input id="cfgIdle" type="number" min="0" max="86400">
        </div>
        <div class="field">
          <label for="cfgPreludeIdle">Prelude Idle (s) <span>0 = off</span></label>
          <input id="cfgPreludeIdle" type="number" min="0" max="86400">
        </div>
        <div class="field">
          <label for="cfgModelsTtl">Models Cache TTL (s) <span>0..3600</span></label>
          <input id="cfgModelsTtl" type="number" min="0" max="3600">
        </div>
      </div>
    </div>

    <div class="form-sec">
       <div class="form-sec-title" data-i18n="experiments">Experiments &amp; Behavior</div>
      <div class="toggle-row">
        <div class="toggle-info"><strong>Gzip Compress POST</strong><span>Compress /responses bodies ≥ 64 KB</span></div>
        <label class="switch"><input id="cfgGzipPost" type="checkbox"><span class="slider"></span></label>
      </div>
      <div class="toggle-row">
        <div class="toggle-info"><strong>Suppress x-models-etag</strong><span>Reduce automatic /models refresh polls</span></div>
        <label class="switch"><input id="cfgSuppressEtag" type="checkbox"><span class="slider"></span></label>
      </div>
      <div class="toggle-row">
        <div class="toggle-info"><strong>Respect Retry-After</strong><span>Honor upstream overload wait hints</span></div>
        <label class="switch"><input id="cfgRespectAfter" type="checkbox"><span class="slider"></span></label>
      </div>
      <div class="toggle-row">
        <div class="toggle-info"><strong>Model Rotation</strong><span>Fallback to alternate models after failures</span></div>
        <label class="switch"><input id="cfgRotate" type="checkbox"><span class="slider"></span></label>
      </div>
      <div class="field" style="max-width:190px;">
        <label for="cfgRotateEvery">Rotate Every N Failures <span>1..100</span></label>
        <input id="cfgRotateEvery" type="number" min="1" max="100">
      </div>
    </div>
  </div>
  <div class="drawer-foot">
    <div id="cfgError" class="err-box" role="alert"></div>
     <div class="foot-actions">
       <span id="cfgDirty" class="dirty-note"><span aria-hidden="true">●</span><span data-i18n="unsaved">Unsaved changes</span></span>
       <button type="button" id="resetCfgBtn" data-i18n="resetDefaults">Reset Defaults</button>
      <div class="foot-right">
         <button type="button" id="applyLiveBtn" class="btn-primary" data-i18n="applyLive">Apply Live</button>
         <button type="button" id="saveRestartBtn" class="btn-warn" data-i18n="saveRestart">Save &amp; Restart</button>
      </div>
    </div>
  </div>
</aside>

<!-- Restart Confirmation Modal -->
<div id="restartModal" class="modal" role="dialog" aria-modal="true" aria-labelledby="restartTitle">
  <h3 id="restartTitle" data-i18n="restartQuestion">Restart Relay Process?</h3>
  <p id="restartDesc">Current PID will exit so the supervisor (<span class="mono">relay-hidden.vbs</span>) respawns a clean instance in ~3 seconds.</p>
  <div id="restartWarn" class="modal-warn hidden"></div>
  <div class="modal-foot">
    <button type="button" id="cancelRestartBtn" data-i18n="cancel">Cancel</button>
    <button type="button" id="confirmRestartBtn" class="btn-danger" data-i18n="restartNow">Restart Now</button>
  </div>
</div>

<!-- Toast -->
<div id="toast" class="toast" role="status" aria-live="polite"></div>

<script>
(() => {
  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c]));
  const fmtMs = (ms) => {
    if (ms == null || !Number.isFinite(ms)) return '—';
    if (ms < 1000) return Math.round(ms) + 'ms';
    if (ms < 60000) return (ms / 1000).toFixed(1) + 's';
    const m = Math.floor(ms / 60000);
    const s = Math.round((ms % 60000) / 1000);
    return m + 'm ' + s + 's';
  };
  const fmtDur = (sec) => {
    if (!sec || sec <= 0) return '0s';
    if (sec < 60) return sec + 's';
    if (sec < 3600) return Math.floor(sec / 60) + 'm';
    return (sec / 3600).toFixed(1) + 'h';
  };
  const fmtBytes = (b) => {
    if (b == null || !Number.isFinite(b)) return '—';
    if (b < 1024) return b + ' B';
    if (b < 1024 * 1024) return Math.round(b / 1024) + ' KB';
    return (b / (1024 * 1024)).toFixed(2) + ' MB';
  };
  const fmtTime = (ts) => new Date(ts).toTimeString().slice(0, 8);
  const fmtHm = (ts) => new Date(ts).toTimeString().slice(0, 5);

  const state = {
    window: '1h',
    tab: 'requests',
    filter: 'all',
    search: '',
    paused: false,
    expandedId: null,
    snap: null,
    logs: [],
    es: null,
    reconnectTimer: null,
    clockOffset: 0,
    restartingFromPid: null,
    drawerOpen: false,
    modalOpen: false,
    proxyDirty: false,
    selectedParallel: 1,
    language: localStorage.getItem('relay_ui_language') || (navigator.language && navigator.language.toLowerCase().startsWith('ru') ? 'ru' : 'en'),
    settingsDirty: false,
    proxyCooldownUntil: 0,
    keys: {},
  };

  const I18N = {
    en: {
      autoScale:'auto', unlimited:'unlimited', other:'Other',
      queueHint:'Attempts awaiting dispatch. The shared scale follows the last 60 seconds of observed load and expands automatically.',
      inflightHint:'Open requests, including those waiting in the queue. The shared scale follows the last 60 seconds of observed load and expands automatically.',
      attemptScale:'Share of calls · OK/total · TTFO p50',
      latencyBreakdown:'Latency breakdown', attemptsPerCall:'Attempts per call', activityType:'First activity type',
      time:'Time', timeout:'Timeout', elapsed:'Elapsed', updated:'Updated', waiting:'Waiting for stream…',
      LIVE:'LIVE', PAUSED:'PAUSED', RESTARTING:'RESTARTING', CONNECTING:'CONNECTING', RECONNECTING:'RECONNECTING',
      restartQuestion:'Restart Relay Process?', cancel:'Cancel', restartNow:'Restart Now',
      proxyDirect:'empty = direct', proxyMasked:'credentials masked (edit to replace)',
      port:'Port', route:'Route', parallel:'Parallel', timeouts:'Timeouts', uptime:'Uptime',
      on:'on', off:'off', suppressed:'suppressed', forwarded:'fwd', perCall:'/call', hit:'hit',
      noRequests:'No matching requests in this window.', noAttemptsInWindow:'No matching attempts in this window.',
      noActivity:'No activity data yet.', hideTable:'Hide data table', cap:'cap',
      brand:'Codex Retry Relay', timeWindow:'Time window', settingsTitle:'Configure relay parameters (S)', restartTitle:'Restart relay process', pauseTitle:'Pause / Resume live updates (P)', jsonTitle:'Download current telemetry JSON', reportTitle:'Download incident report', settings:'Settings', restart:'Restart', pause:'Pause', resume:'Resume', json:'JSON', report:'Report', light:'Light', dark:'Dark', capacity:'Live Capacity & Queue', activeRequests:'Active In-Flight Requests', noActive:'No active model requests — listening on localhost', queueDepth:'Queue Depth', retryTokens:'Retry Tokens', inflight:'In-Flight Turns', modelsCache:'Models Cache', successRate:'Success Rate', overloadRate:'Overload Rate', firstOutput:'First Output (p50)', recovered:'Recovered by Relay', limits:'429s & Timeouts', modelsBody:'Models Endpoint & Body', requestSize:'Request', responseSize:'Response', timeline:'Throughput & Overload Timeline', output:'Output', overload:'Overload', errors429:'Errors / 429', overloadPct:'Overload %', showTable:'Show data table', latencyAttempts:'Latency Profile & Attempts', modelRequests:'Model Requests', attempts:'Attempts', liveLog:'Live Log', all:'All', retried:'Retried', modelsGet:'GET /models', searchPlaceholder:'Filter ID, model, error... (/)', relaySettings:'Relay Settings', savedTo:'Saved to', appliesLive:'Applies live or with restart', trafficConcurrency:'Traffic & Concurrency', routingProxy:'Routing & Proxy', timeoutsBudget:'Timeouts & Retry Budget', experiments:'Experiments & Behavior', unsaved:'Unsaved changes', resetDefaults:'Reset Defaults', applyLive:'Apply Live', saveRestart:'Save & Restart', healthy:'Relay healthy', recoveredStatus:'Relay recovered requests after retries', degraded:'Upstream service is degraded', failedStatus:'Requests are failing', noData:'Waiting for telemetry', retryAfter:'server retry-after', chosenPause:'chosen pause', attemptsWord:'attempts', request:'Request', attemptTimeline:'Attempt timeline', telemetry:'Request telemetry', copyJson:'Copy JSON', copied:'Copied', upstream:'upstream', selected:'selected', forbidden:'Forbidden', edge:'edge', noAttempts:'No attempt records for this request', error:'error', errorsWord:'errors', savedByRelay:'recovered by relay', serverHint:'Server hint', modelEndpointCache:'Models endpoint cache', cacheDenied:'server forbids caching', cacheAvailable:'cache available', estimated:'estimated', queue:'Queue', headers:'HTTP headers', decision:'Server decision', stream:'Stream output', showDetails:'Show details', hideDetails:'Hide details', direct:'direct', customConfig:'custom config', healthyWindow:'in selected window', reportGenerated:'Incident report downloaded', language:'Switch language', remaining:'remaining', preludeIdleChip:'Prelude idle', hedgeChip:'Spare copy', rotateChip:'Rotate', hedgeBeforeIgnoredHint:'Spare Copy After Silence is ignored while Parallel > 1 or Spare Copy RPM = 0.', toastSaved:'Settings applied live & saved to relay.config.json', toastReset:'Reset to CLI / supervisor defaults', toastResetErr:'Reset failed', toastRestarting:'Restarting relay (PID {pid})… waiting for respawn', toastRestarted:'Relay restarted cleanly (PID {old} → {pid})', toastRestartErr:'Restart failed: ', saveFailed:'Failed to save settings', modelsHedges:'Models & Spare Copies', waitingShort:'before output', streamingShort:'during stream', hedgeWonShort:'spare won'
    },
    ru: {
      autoScale:'авто', unlimited:'без лимита', other:'Прочее',
      queueHint:'Попытки, ожидающие отправки. Общая шкала подстраивается под нагрузку за последние 60 секунд. Лимита очереди нет.',
      inflightHint:'Все незавершённые запросы, включая ожидающие в очереди. Общая шкала подстраивается под нагрузку за последние 60 секунд. Лимита одновременных запросов нет.',
      attemptScale:'Доля вызовов · успехи/всего · TTFO p50',
      latencyBreakdown:'Задержки по этапам', attemptsPerCall:'Попытки на вызов', activityType:'Первое событие',
      time:'Время', timeout:'Тайм-аут', elapsed:'Длительность', updated:'Обновлено', waiting:'Ожидание данных…',
      LIVE:'ОНЛАЙН', PAUSED:'ПАУЗА', RESTARTING:'ПЕРЕЗАПУСК', CONNECTING:'ПОДКЛЮЧЕНИЕ', RECONNECTING:'ПЕРЕПОДКЛЮЧЕНИЕ',
      restartQuestion:'Перезапустить Relay?', cancel:'Отмена', restartNow:'Перезапустить',
      proxyDirect:'пусто = напрямую', proxyMasked:'данные скрыты (измените для замены)',
      port:'Порт', route:'Маршрут', parallel:'Параллельно', timeouts:'Тайм-ауты', uptime:'В работе',
      on:'вкл.', off:'выкл.', suppressed:'скрыт', forwarded:'передан', perCall:' на вызов', hit:'из кэша',
      noRequests:'Нет подходящих запросов за выбранный период.', noAttemptsInWindow:'Нет подходящих попыток за выбранный период.',
      noActivity:'Данных о событиях пока нет.', hideTable:'Скрыть таблицу данных', cap:'лимит',
      brand:'Codex Retry Relay', timeWindow:'Период', settingsTitle:'Настроить параметры Relay (S)', restartTitle:'Перезапустить Relay', pauseTitle:'Пауза и продолжение обновлений (P)', jsonTitle:'Скачать текущую телеметрию JSON', reportTitle:'Скачать отчёт об инциденте', settings:'Настройки', restart:'Перезапуск', pause:'Пауза', resume:'Продолжить', json:'JSON', report:'Отчёт', light:'Светлая', dark:'Тёмная', capacity:'Текущая нагрузка и очередь', activeRequests:'Активные запросы', noActive:'Активных запросов нет — Relay слушает localhost', queueDepth:'Очередь', retryTokens:'Токены повторов', inflight:'Активные вызовы', modelsCache:'Кэш моделей', successRate:'Успешные вызовы', overloadRate:'Перегрузка upstream', firstOutput:'Первый вывод (p50)', recovered:'Восстановлено Relay', limits:'429 и тайм-ауты', modelsBody:'Метод /models и тело', requestSize:'Запрос', responseSize:'Ответ', timeline:'Поток запросов и перегрузка', output:'Вывод', overload:'Перегрузка', errors429:'Ошибки / 429', overloadPct:'Перегрузка %', showTable:'Показать таблицу данных', latencyAttempts:'Задержки и попытки', modelRequests:'Вызовы моделей', attempts:'Попытки', liveLog:'Живой журнал', all:'Все', retried:'С повторами', modelsGet:'GET /models', searchPlaceholder:'Фильтр ID, модели, ошибки... (/)', relaySettings:'Настройки Relay', savedTo:'Сохранено в', appliesLive:'Применяется сразу или после перезапуска', trafficConcurrency:'Трафик и параллельность', routingProxy:'Маршрутизация и прокси', timeoutsBudget:'Тайм-ауты и бюджет повторов', experiments:'Эксперименты и поведение', unsaved:'Есть несохранённые изменения', resetDefaults:'Сбросить настройки', applyLive:'Применить сразу', saveRestart:'Сохранить и перезапустить', healthy:'Relay работает стабильно', recoveredStatus:'Relay восстановил запросы после повторных попыток', degraded:'Upstream работает нестабильно', failedStatus:'Есть завершившиеся ошибкой вызовы', noData:'Ожидание телеметрии', retryAfter:'рекомендация сервера', chosenPause:'выбранная пауза', attemptsWord:'попыток', request:'Запрос', attemptTimeline:'Хронология попыток', telemetry:'Телеметрия запроса', copyJson:'Копировать JSON', copied:'Скопировано', upstream:'upstream', selected:'выбрано', forbidden:'Доступ запрещён', edge:'узел', noAttempts:'Для этого запроса нет записей попыток', error:'ошибка', errorsWord:'ошибок', savedByRelay:'восстановлено Relay', serverHint:'Подсказка сервера', modelEndpointCache:'Кэш метода /models', cacheDenied:'сервер запретил кэширование', cacheAvailable:'кэш доступен', estimated:'оценка', queue:'Очередь', headers:'Заголовки', decision:'Решение', stream:'Вывод потока', showDetails:'Показать детали', hideDetails:'Скрыть детали', direct:'напрямую', customConfig:'свои настройки', healthyWindow:'в выбранном периоде', reportGenerated:'Отчёт об инциденте скачан', language:'Сменить язык', remaining:'осталось', preludeIdleChip:'Простой до вывода', hedgeChip:'Резерв', rotateChip:'Ротация', hedgeBeforeIgnoredHint:'Резервная копия после тишины игнорируется при Параллельно > 1 или RPM резервной копии = 0.', toastSaved:'Настройки применены и сохранены в relay.config.json', toastReset:'Сброшено к настройкам запуска', toastResetErr:'Не удалось сбросить настройки', toastRestarting:'Перезапуск Relay (PID {pid})… ожидание запуска', toastRestarted:'Relay перезапущен (PID {old} → {pid})', toastRestartErr:'Ошибка перезапуска: ', saveFailed:'Не удалось сохранить настройки', modelsHedges:'Модели и резервные копии', waitingShort:'до вывода', streamingShort:'в потоке', hedgeWonShort:'резерв'
    }
  };
  const t = (key) => (I18N[state.language] && I18N[state.language][key]) || I18N.en[key] || key;
  function applyLanguage(lang) {
    state.language = lang === 'ru' ? 'ru' : 'en';
    localStorage.setItem('relay_ui_language', state.language);
    document.documentElement.lang = state.language;
    document.querySelectorAll('[data-i18n]').forEach((el) => { const key = el.dataset.i18n; if (I18N[state.language][key]) el.textContent = I18N[state.language][key]; });
    document.querySelectorAll('[data-i18n-title]').forEach((el) => { const key = el.dataset.i18nTitle; if (I18N[state.language][key]) el.title = I18N[state.language][key]; });
    document.querySelectorAll('[data-i18n-placeholder]').forEach((el) => { const key = el.dataset.i18nPlaceholder; if (I18N[state.language][key]) el.placeholder = I18N[state.language][key]; });
    document.querySelectorAll('[data-i18n-aria]').forEach((el) => { el.setAttribute('aria-label', t(el.dataset.i18nAria)); });
    const staticLabels = {
      'Parallel Attempts':['Параллельные попытки','Parallel Attempts'], 'Hedge Delay (ms)':['Задержка резервной копии (мс)','Hedge Delay (ms)'], 'Spare Copy RPM (0 = off)':['RPM резервной копии (0 = выкл.)','Spare Copy RPM (0 = off)'], 'Spare Copy After Refusals':['Резервная копия после отказов','Spare Copy After Refusals'], 'Spare Copy After Silence (ms)':['Резервная копия после тишины (мс)','Spare Copy After Silence (ms)'], 'Max RPM (0 = off)':['Макс. RPM (0 = выкл.)','Max RPM (0 = off)'], 'Retry Burst':['Запас повторов','Retry Burst'], 'Upstream Proxy URL':['URL прокси upstream','Upstream Proxy URL'], 'empty = direct':['пусто = напрямую','empty = direct'], 'Direct (no proxy)':['Напрямую (без прокси)','Direct (no proxy)'], 'Headers Timeout (s)':['Тайм-аут заголовков (с)','Headers Timeout (s)'], 'Attempt Timeout (s)':['Тайм-аут попытки (с)','Attempt Timeout (s)'], 'Total Hold (s)':['Общий бюджет ожидания (с)','Total Hold (s)'], 'Max Attempts':['Максимум попыток','Max Attempts'], 'Stream Idle (s)':['Простой потока (с)','Stream Idle (s)'], 'Prelude Idle (s)':['Простой до вывода (с)','Prelude Idle (s)'], 'Models Cache TTL (s)':['TTL кэша моделей (с)','Models Cache TTL (s)'], 'Gzip Compress POST':['Сжатие POST gzip','Gzip Compress POST'], 'Compress /responses bodies ≥ 64 KB':['Сжимать тела /responses от 64 КБ','Compress /responses bodies ≥ 64 KB'], 'Suppress x-models-etag':['Скрывать x-models-etag','Suppress x-models-etag'], 'Reduce automatic /models refresh polls':['Уменьшить автообновление /models','Reduce automatic /models refresh polls'], 'Respect Retry-After':['Учитывать Retry-After','Respect Retry-After'], 'Honor upstream overload wait hints':['Учитывать подсказки ожидания upstream','Honor upstream overload wait hints'], 'Model Rotation':['Ротация моделей','Model Rotation'], 'Fallback to alternate models after failures':['Переходить на другие модели после отказов','Fallback to alternate models after failures'], 'Rotate Every N Failures':['Ротация после N отказов','Rotate Every N Failures'], 'Time':['Время','Time'], 'ID':['ID','ID'], 'Endpoint':['Метод','Endpoint'], 'Model':['Модель','Model'], 'Status':['Статус','Status'], 'Attempts':['Попытки','Attempts'], 'Queue':['Очередь','Queue'], 'First Out':['Первый вывод','First Out'], 'Total':['Всего','Total'], 'Payload':['Тело','Payload'], 'Request':['Запрос','Request'], 'Response':['Ответ','Response'], 'Details':['Детали','Details'], 'Seq':['№','Seq'], 'Req ID':['ID запроса','Req ID'], 'Result':['Результат','Result'], 'HTTP':['HTTP','HTTP'], 'Headers':['Заголовки','Headers'], 'Decision':['Решение','Decision'], 'Elapsed':['Время','Elapsed'], 'Pending':['Ожидание','Pending'], 'Reason':['Причина','Reason'], 'Auto-scroll':['Автопрокрутка','Auto-scroll']
    };
    const target = state.language === 'ru' ? 0 : 1;
    const source = state.language === 'ru' ? 1 : 0;
    // Only translate static labels. Leave telemetry, logs and dynamic text intact.
    const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    const nodes = [];
    while (walker.nextNode()) nodes.push(walker.currentNode);
    for (const node of nodes) {
      if (!node.parentElement?.matches('.field label, .toggle-info > *, #qProxyDirect, #autoScrollWrap, .table-wrap th:not([data-i18n])')) continue;
      const raw = node.nodeValue || '';
      const trimmed = raw.trim();
      for (const pair of Object.values(staticLabels)) {
        if (trimmed === pair[source]) { node.nodeValue = raw.replace(trimmed, pair[target]); break; }
      }
    }
    $('langBtn').textContent = state.language === 'ru' ? 'EN' : 'RU';
    $('langBtn').title = t('language');
    $('langBtn').setAttribute('aria-label', t('language'));
    $('pauseText').textContent = t(state.paused ? 'resume' : 'pause');
    $('liveLabel').textContent = t($('liveLabel').dataset.status || 'CONNECTING');
    if (!state.snap) $('updatedAt').textContent = t('waiting');
    const theme = document.documentElement.getAttribute('data-theme') || 'dark';
    $('themeText').textContent = theme === 'dark' ? t('light') : t('dark');
    if (typeof syncSpareCopyFields === 'function') syncSpareCopyFields();
    if (state.snap) { state.keys = {}; renderAll(); }
  }

  let toastTimer = null;
  function showToast(msg, kind = 'ok', ms = 3200) {
    const el = $('toast');
    el.textContent = msg;
    el.className = 'toast show ' + kind;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => el.classList.remove('show'), ms);
  }

  // Theme
  const savedTheme = localStorage.getItem('relay_ui_theme') || 'dark';
  applyTheme(savedTheme);
  function applyTheme(theme) {
    document.documentElement.setAttribute('data-theme', theme);
    $('themeText').textContent = theme === 'dark' ? t('light') : t('dark');
    localStorage.setItem('relay_ui_theme', theme);
  }
  $('themeBtn').addEventListener('click', () => {
    applyTheme(document.documentElement.getAttribute('data-theme') === 'dark' ? 'light' : 'dark');
  });
  $('langBtn').addEventListener('click', () => applyLanguage(state.language === 'ru' ? 'en' : 'ru'));
  applyLanguage(state.language);

  function setConnStatus(mode, label) {
    $('livePill').className = 'live-pill ' + mode;
    $('liveLabel').dataset.status = label;
    $('liveLabel').textContent = t(label);
  }

  // SSE Connection
  function connect() {
    if (state.es) { try { state.es.close(); } catch {} state.es = null; }
    clearTimeout(state.reconnectTimer);
    if (state.paused) { setConnStatus('paused', 'PAUSED'); return; }
    setConnStatus('offline', state.restartingFromPid ? 'RESTARTING' : 'CONNECTING');
    const es = new EventSource('/_relay/events?window=' + encodeURIComponent(state.window));
    state.es = es;
    es.onopen = () => { if (!state.restartingFromPid) setConnStatus('live', 'LIVE'); };
    es.addEventListener('snapshot', (ev) => {
      if (state.paused) return;
      try {
        const snap = JSON.parse(ev.data);
        if (state.restartingFromPid && snap.config.pid !== state.restartingFromPid) {
          const oldPid = state.restartingFromPid;
          state.restartingFromPid = null;
          showToast(t('toastRestarted').replace('{old}', oldPid).replace('{pid}', snap.config.pid), 'ok', 4200);
        }
        state.clockOffset = snap.now - Date.now();
        state.snap = snap;
        if (Array.isArray(snap.recentLogs) && snap.recentLogs.length) {
          if (!state.logs.length) {
            state.logs = snap.recentLogs.slice();
          } else {
            const last = state.logs[state.logs.length - 1];
            const fresh = snap.recentLogs.filter((l) => l.ts > last.ts || (l.ts === last.ts && !state.logs.some((e) => e.ts === l.ts && e.line === l.line)));
            if (fresh.length) {
              state.logs.push(...fresh);
              if (state.logs.length > 300) state.logs = state.logs.slice(-300);
            }
          }
        }
        setConnStatus('live', 'LIVE');
        renderAll();
      } catch {}
    });
    es.addEventListener('log', (ev) => {
      if (state.paused) return;
      try {
        const entry = JSON.parse(ev.data);
        state.logs.push(entry);
        if (state.logs.length > 300) state.logs.shift();
        $('tabLogCount').textContent = state.logs.length;
        if (state.tab === 'logs') renderLogs();
      } catch {}
    });
    es.onerror = () => {
      if (state.paused) return;
      setConnStatus('offline', state.restartingFromPid ? 'RESTARTING' : 'RECONNECTING');
      try { es.close(); } catch {}
      state.es = null;
      state.reconnectTimer = setTimeout(connect, state.restartingFromPid ? 1000 : 2000);
    };
  }

  document.addEventListener('visibilitychange', () => {
    if (document.hidden) {
      if (state.es) { try { state.es.close(); } catch {} state.es = null; }
    } else if (!state.paused) {
      connect();
    }
  });

  // Topbar controls
  document.querySelectorAll('[data-win]').forEach((btn) => {
    btn.addEventListener('click', () => {
      state.window = btn.dataset.win;
      state.keys = {};
      document.querySelectorAll('[data-win]').forEach((b) => b.classList.toggle('active', b === btn));
      if (state.paused) fetchOnce(); else connect();
    });
  });

  $('pauseBtn').addEventListener('click', togglePause);
  function togglePause() {
    state.paused = !state.paused;
    $('pauseBtn').setAttribute('aria-pressed', String(state.paused));
    $('pauseText').textContent = t(state.paused ? 'resume' : 'pause');
    $('pauseIcon').innerHTML = state.paused
      ? '<polygon points="5 3 19 12 5 21 5 3"></polygon>'
      : '<rect x="6" y="4" width="4" height="16"></rect><rect x="14" y="4" width="4" height="16"></rect>';
    if (state.paused) {
      if (state.es) { try { state.es.close(); } catch {} state.es = null; }
      setConnStatus('paused', 'PAUSED');
    } else {
      connect();
    }
  }

  $('exportBtn').addEventListener('click', () => {
    if (!state.snap) return;
    const blob = new Blob([JSON.stringify(state.snap, null, 2)], { type: 'application/json' });
    const a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = 'relay-stats-' + state.window + '-' + new Date().toISOString().replace(/[:.]/g, '-') + '.json';
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  });

  $('reportBtn').addEventListener('click', () => {
    if (!state.snap) return;
    const s = state.snap;
    const k = s.kpi || {};
    const lines = [
      '# Codex Retry Relay incident report',
      '',
      '- Generated: ' + new Date(s.now).toISOString(),
      '- Window: ' + s.window,
      '- Relay PID: ' + (s.config?.pid ?? '—'),
      '- Endpoint: ' + (s.config?.up ?? '—'),
      '- Route: ' + (s.config?.proxy || t('direct')),
      '- Model calls: ' + (k.modelCalls ?? 0),
      '- Completed: ' + (k.completed ?? 0),
      '- Failed: ' + (k.failed ?? 0),
      '- Client gone: ' + (k.clientGone ?? 0),
      '- First try rate: ' + (k.firstTryRate == null ? '—' : k.firstTryRate + '%'),
      '- Overload attempts: ' + (k.overloadCount ?? 0) + '/' + (k.knownAttempts ?? 0),
      '- Attempts per call: ' + (k.attemptsPerCall ?? '—'),
      '- First output p50: ' + fmtMs(k.ttfo?.p50),
      '- First output p90: ' + fmtMs(k.ttfo?.p90),
      '- 429 count: ' + (k.route429Count ?? 0),
      '- Timeouts: ' + (k.timeoutsTotal ?? 0),
      '- Saved by relay: ' + (k.saved ?? 0),
      '',
      '## Recent errors',
      '~~~json',
      JSON.stringify(k.errors || {}, null, 2),
      '~~~',
      '',
      '## Recent request metadata',
      '~~~json',
      JSON.stringify((s.recentRequests || []).slice(0, 20).map((r) => { const x = { ...r }; delete x._ts; return x; }), null, 2),
      '~~~',
      '',
      'This report contains metadata only. Request bodies, authorization headers, cookies and response text are excluded.'
    ];
    const blob = new Blob([lines.join('\\n')], { type: 'text/markdown;charset=utf-8' });
    const a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = 'relay-incident-' + state.window + '-' + new Date().toISOString().replace(/[:.]/g, '-') + '.md';
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 1000);
    showToast(t('reportGenerated'), 'ok');
  });

  // Settings Drawer
  function syncSpareCopyFields() {
    const blocked = state.selectedParallel > 1;
    const rpmOff = Number($('cfgHedgeRpm').value) <= 0;
    const beforeVal = Number($('cfgHedgeBefore').value);
    $('cfgHedgeRpm').disabled = blocked;
    $('cfgHedgeAfter').disabled = blocked;
    $('cfgHedgeBefore').disabled = blocked || rpmOff;
    const hint = $('cfgHedgeHint');
    if (hint) {
      const ignored = beforeVal > 0 && (blocked || rpmOff);
      hint.textContent = ignored ? t('hedgeBeforeIgnoredHint') : '';
      hint.style.display = ignored ? 'block' : 'none';
    }
  }
  function setParallelUi(n, mark = true) {
    state.selectedParallel = n;
    document.querySelectorAll('[data-par]').forEach((b) => b.classList.toggle('active', Number(b.dataset.par) === n));
    syncSpareCopyFields();
    if (mark) markSettingsDirty();
  }
  document.querySelectorAll('[data-par]').forEach((b) => {
    b.addEventListener('click', () => setParallelUi(Number(b.dataset.par)));
  });
  $('cfgHedgeRpm').addEventListener('input', syncSpareCopyFields);
  $('cfgHedgeBefore').addEventListener('input', syncSpareCopyFields);

  function markSettingsDirty() {
    state.settingsDirty = true;
    $('cfgDirty').classList.add('show');
  }
  function clearSettingsDirty() {
    state.settingsDirty = false;
    $('cfgDirty').classList.remove('show');
  }

  function populateSettingsForm(cfg) {
    if (!cfg) return;
    $('cfgHedgeDelay').value = cfg.hedgeDelay ?? 0;
    $('cfgHedgeRpm').value = cfg.hedgeRpm ?? 0;
    $('cfgHedgeAfter').value = cfg.hedgeAfter ?? 1;
    $('cfgHedgeBefore').value = cfg.hedgeBefore ?? 0;
    setParallelUi(cfg.parallel || 1, false);
    $('cfgMaxRpm').value = cfg.maxRpm ?? 19;
    $('cfgRetryBurst').value = cfg.retryBurst ?? 30;
    $('cfgHeadersTimeout').value = cfg.headersTimeout ?? 15;
    $('cfgAttemptTimeout').value = cfg.attemptTimeout ?? 30;
    $('cfgHold').value = cfg.hold ?? 240;
    $('cfgMax').value = cfg.max ?? 15;
    $('cfgIdle').value = cfg.idle ?? 300;
    $('cfgPreludeIdle').value = cfg.preludeIdle ?? 0;
    $('cfgModelsTtl').value = cfg.modelsTtl ?? 180;
    $('cfgGzipPost').checked = Boolean(cfg.gzipPost);
    $('cfgSuppressEtag').checked = Boolean(cfg.suppressModelsEtag);
    $('cfgRespectAfter').checked = Boolean(cfg.respectRetryAfter);
    $('cfgRotate').checked = Boolean(cfg.rotate);
    $('cfgRotateEvery').value = cfg.rotateEvery ?? 3;
    $('cfgRotateEvery').disabled = !cfg.rotate;
    $('cfgProxy').value = cfg.proxy || '';
    $('cfgProxyHint').textContent = t(cfg.hasProxyAuth ? 'proxyMasked' : 'proxyDirect');
    state.proxyDirty = false;
    clearSettingsDirty();
    $('cfgError').classList.remove('show');
  }

  $('cfgProxy').addEventListener('input', () => { state.proxyDirty = true; markSettingsDirty(); });
  $('cfgRotate').addEventListener('change', (e) => { $('cfgRotateEvery').disabled = !e.target.checked; markSettingsDirty(); });
  document.querySelectorAll('#settingsDrawer input').forEach((el) => el.addEventListener('input', markSettingsDirty));
  document.querySelectorAll('#settingsDrawer input[type="checkbox"]').forEach((el) => el.addEventListener('change', markSettingsDirty));
  $('qProxyDirect').addEventListener('click', () => { $('cfgProxy').value = ''; state.proxyDirty = true; markSettingsDirty(); });
  $('qProxyLocal').addEventListener('click', () => { $('cfgProxy').value = 'http://127.0.0.1:8080'; state.proxyDirty = true; markSettingsDirty(); });

  function readSettingsPayload() {
    const numField = (id) => {
      const raw = $(id).value.trim();
      return raw === '' ? null : Number(raw);
    };
    return {
      parallel: state.selectedParallel,
      hedgeDelay: numField('cfgHedgeDelay'),
      hedgeRpm: numField('cfgHedgeRpm'),
      hedgeAfter: numField('cfgHedgeAfter'),
      hedgeBefore: numField('cfgHedgeBefore'),
      maxRpm: numField('cfgMaxRpm'),
      retryBurst: numField('cfgRetryBurst'),
      headersTimeout: numField('cfgHeadersTimeout'),
      attemptTimeout: numField('cfgAttemptTimeout'),
      hold: numField('cfgHold'),
      max: numField('cfgMax'),
      idle: numField('cfgIdle'),
      preludeIdle: numField('cfgPreludeIdle'),
      modelsTtl: numField('cfgModelsTtl'),
      gzipPost: $('cfgGzipPost').checked,
      suppressModelsEtag: $('cfgSuppressEtag').checked,
      respectRetryAfter: $('cfgRespectAfter').checked,
      rotate: $('cfgRotate').checked,
      rotateEvery: numField('cfgRotateEvery'),
      proxy: state.proxyDirty ? $('cfgProxy').value.trim() : '__KEEP__',
    };
  }

  let previousFocus;
  function showDialog(id, initialFocus) {
    previousFocus = document.activeElement;
    document.querySelector('.topbar').inert = true;
    document.querySelector('main').inert = true;
    $('scrim').classList.add('open');
    $(id).classList.add('open');
    $(initialFocus).focus({ preventScroll: true });
  }
  function openSettings() {
    closeModals();
    populateSettingsForm(state.snap?.config);
    state.drawerOpen = true;
    showDialog('settingsDrawer', 'closeSettingsBtn');
  }
  function openRestartModal() {
    closeModals();
    const pid = state.snap?.config?.pid ?? '—';
    const act = state.snap?.active?.length ?? 0;
    $('restartDesc').textContent = state.language === 'ru'
      ? 'Текущий процесс (PID ' + pid + ') завершится. Если Relay запущен через супервизор, он запустится снова примерно через 3 секунды.'
      : 'The current process (PID ' + pid + ') will exit. If a supervisor is running, it will restart Relay in about 3 seconds.';
    const warn = $('restartWarn');
    if (act > 0) {
      warn.textContent = state.language === 'ru'
        ? 'Перезапуск прервёт активные запросы (' + act + ').'
        : act + (act === 1 ? ' active request is' : ' active requests are') + ' currently in flight and will be interrupted.';
      warn.classList.remove('hidden');
    } else {
      warn.classList.add('hidden');
    }
    state.modalOpen = true;
    showDialog('restartModal', 'cancelRestartBtn');
  }
  function closeModals() {
    if (!state.drawerOpen && !state.modalOpen) return;
    state.drawerOpen = false;
    state.modalOpen = false;
    $('scrim').classList.remove('open');
    $('settingsDrawer').classList.remove('open');
    $('restartModal').classList.remove('open');
    document.querySelector('.topbar').inert = false;
    document.querySelector('main').inert = false;
    previousFocus?.focus({ preventScroll: true });
  }

  $('settingsBtn').addEventListener('click', openSettings);
  $('closeSettingsBtn').addEventListener('click', closeModals);
  $('restartBtn').addEventListener('click', openRestartModal);
  $('cancelRestartBtn').addEventListener('click', closeModals);
  $('scrim').addEventListener('click', closeModals);

  async function postUi(path, body) {
    const r = await fetch(path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Relay-UI': '1' },
      body: JSON.stringify(body || {}),
    });
    const data = await r.json().catch(() => ({ ok: false, errors: ['Invalid server response'] }));
    return { status: r.status, data };
  }

  async function saveConfig(andRestart) {
    $('cfgError').classList.remove('show');
    const payload = readSettingsPayload();
    const { data } = await postUi('/_relay/config', payload);
    if (!data.ok) {
      $('cfgError').textContent = (data.errors || [t('saveFailed')]).join('; ');
      $('cfgError').classList.add('show');
      return;
    }
    if (andRestart) {
      clearSettingsDirty();
      closeModals();
      await triggerRestart();
    } else {
      closeModals();
      clearSettingsDirty();
      showToast(t('toastSaved'), 'ok');
    }
  }

  async function triggerRestart() {
    const oldPid = state.snap?.config?.pid;
    state.restartingFromPid = oldPid || -1;
    setConnStatus('offline', 'RESTARTING');
    showToast(t('toastRestarting').replace('{pid}', oldPid || '?'), 'warn', 6000);
    try {
      const { data } = await postUi('/_relay/restart', {});
      if (!data.ok) {
        state.restartingFromPid = null;
        showToast(t('toastRestartErr') + (data.errors || ['error']).join('; '), 'err');
        return;
      }
    } catch {}
    if (state.paused) togglePause();
    setTimeout(connect, 1500);
  }

  $('applyLiveBtn').addEventListener('click', () => saveConfig(false));
  $('saveRestartBtn').addEventListener('click', () => saveConfig(true));
  $('resetCfgBtn').addEventListener('click', async () => {
    const { data } = await postUi('/_relay/config/reset', {});
    if (data.ok) {
      populateSettingsForm(data.config);
      showToast(t('toastReset'), 'ok');
    } else {
      showToast(t('toastResetErr'), 'err');
    }
  });
  $('confirmRestartBtn').addEventListener('click', async () => {
    closeModals();
    await triggerRestart();
  });

  // Tabs & Filters
  document.querySelectorAll('[data-tab]').forEach((btn) => {
    btn.addEventListener('click', () => {
      state.tab = btn.dataset.tab;
      document.querySelectorAll('[data-tab]').forEach((b) => b.classList.toggle('active', b === btn));
      $('panelRequests').classList.toggle('hidden', state.tab !== 'requests');
      $('panelAttempts').classList.toggle('hidden', state.tab !== 'attempts');
      $('panelLogs').classList.toggle('hidden', state.tab !== 'logs');
      $('reqFilters').classList.toggle('hidden', state.tab !== 'requests');
      $('autoScrollWrap').classList.toggle('hidden', state.tab !== 'logs');
      state.keys.feed = null;
      renderFeed();
    });
  });

  document.querySelectorAll('[data-flt]').forEach((btn) => {
    btn.addEventListener('click', () => {
      state.filter = btn.dataset.flt;
      document.querySelectorAll('[data-flt]').forEach((b) => b.classList.toggle('active', b === btn));
      state.keys.req = null;
      renderRequests();
    });
  });

  $('searchBox').addEventListener('input', (e) => {
    state.search = e.target.value.trim().toLowerCase();
    state.keys.req = null;
    state.keys.att = null;
    renderFeed();
  });

  // Keyboard shortcuts
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      if (state.drawerOpen || state.modalOpen) { closeModals(); return; }
      if (document.activeElement?.tagName === 'INPUT') { document.activeElement.blur(); return; }
    }
    if (state.drawerOpen || state.modalOpen || e.ctrlKey || e.altKey || e.metaKey) return;
    if (e.target.tagName === 'INPUT' || e.target.tagName === 'TEXTAREA') return;
    if (e.key === 'p' || e.key === 'P') togglePause();
    else if (e.key === 't' || e.key === 'T') $('themeBtn').click();
    else if (e.key === 's' || e.key === 'S') openSettings();
    else if (e.key === '/') { e.preventDefault(); $('searchBox').focus(); }
    else if (['1','2','3','4','5'].includes(e.key)) {
      const wins = ['15m','1h','6h','24h','all'];
      const b = document.querySelector('[data-win="' + wins[Number(e.key)-1] + '"]');
      if (b) b.click();
    }
  });

  async function fetchOnce() {
    try {
      const r = await fetch('/_relay/stats?window=' + encodeURIComponent(state.window));
      if (!r.ok) return;
      state.snap = await r.json();
      state.keys = {};
      renderAll();
    } catch {}
  }

  // Smooth 200ms timer for active elapsed counters & cooldown countdown (text-only mutations, zero layout shift)
  setInterval(() => {
    if (!state.snap || state.paused) return;
    const now = Date.now() + state.clockOffset;
    if (state.snap.active && state.snap.active.length) {
      document.querySelectorAll('[data-started]').forEach((el) => {
        const s = Number(el.dataset.started);
        if (s) el.textContent = fmtMs(Math.max(0, now - s));
      });
    }
    const proxyCdEnd = state.proxyCooldownUntil || 0;
    const cdEnd = state.snap.runtime.routeUntil || 0;
    if (proxyCdEnd > now) $('alertRight').textContent = ((proxyCdEnd - now) / 1000).toFixed(1) + 's ' + t('remaining');
    else if (cdEnd > now) $('alertRight').textContent = ((cdEnd - now) / 1000).toFixed(1) + 's ' + t('remaining');
  }, 200);

  function renderAll() {
    const s = state.snap;
    if (!s) return;
    $('updatedAt').textContent = t('updated') + ' ' + fmtTime(s.now);
    renderConfig(s);
    renderAlerts(s);
    renderOps(s);
    renderKpis(s);
    renderTimeline(s);
    renderAnalytics(s);
    renderFeed();
  }

  function renderConfig(s) {
    const c = s.config;
    const upStr = fmtDur(Math.floor(s.runtime.uptimeMs / 1000));
    const key = [c.pid, c.port, c.proxy, c.parallel, c.maxRpm, c.headersTimeout, c.attemptTimeout, c.preludeIdle, c.hold, c.hedgeRpm, c.hedgeAfter, c.hedgeBefore, c.rotate, c.rotateEvery, c.gzipPost, c.suppressModelsEtag, c.modelsTtl, c.hasSavedConfig, upStr].join('|');
    if (state.keys.cfg === key) return;
    state.keys.cfg = key;
    const fmtHedgeWait = (ms) => ms >= 1000 && ms % 1000 === 0 ? (ms / 1000) + 's' : ms + 'ms';
    const trafficParts = [(c.maxRpm ? c.maxRpm + ' RPM' : t('unlimited'))];
    if (c.parallel > 1) trafficParts.push('×' + c.parallel);
    else if (c.hedgeRpm > 0) trafficParts.push(t('hedgeChip').toLowerCase() + ' ' + c.hedgeRpm + (c.hedgeBefore > 0 ? '/' + fmtHedgeWait(c.hedgeBefore) : ''));
    const timeoutVal = c.headersTimeout + '/' + c.attemptTimeout + (c.preludeIdle > 0 ? '/' + c.preludeIdle : '') + '/' + c.hold + 's';
    const timeoutTip = t('timeouts') + ': ' + t('headers') + ' ' + c.headersTimeout + 's · ' + t('attempts') + ' ' + c.attemptTimeout + 's' +
      (c.preludeIdle > 0 ? ' · ' + t('preludeIdleChip') + ' ' + c.preludeIdle + 's' : '') + ' · Hold ' + c.hold + 's';
    const activeFlags = [];
    if (c.gzipPost) activeFlags.push('gzip');
    if (c.suppressModelsEtag) activeFlags.push('no-etag');
    if (c.modelsTtl > 0) activeFlags.push('models ' + c.modelsTtl + 's');
    if (c.rotate) activeFlags.push(t('rotateChip').toLowerCase() + ' ×' + c.rotateEvery);
    if (c.respectRetryAfter) activeFlags.push('retry-after');
    const flagsTip = 'Gzip: ' + t(c.gzipPost ? 'on' : 'off') + ' · ETag: ' + t(c.suppressModelsEtag ? 'suppressed' : 'forwarded') +
      ' · Models TTL: ' + (c.modelsTtl ? c.modelsTtl + 's' : t('off')) + ' · ' + t('rotateChip') + ': ' + (c.rotate ? '×' + c.rotateEvery : t('off'));
    const chips = [
      ['', '127.0.0.1:' + c.port + ' · ' + (c.proxy || t('direct')), t('port') + ' 127.0.0.1:' + c.port + ' · ' + t('route') + ': ' + (c.proxy || t('direct'))],
      ['', trafficParts.join(' · '), t('parallel') + ': ' + c.parallel + ' · Max RPM: ' + (c.maxRpm || t('off')) + (c.parallel === 1 && c.hedgeRpm > 0 ? ' · ' + t('hedgeChip') + ': ' + c.hedgeRpm + ' RPM (after ' + c.hedgeAfter + (c.hedgeBefore > 0 ? ', ' + c.hedgeBefore + 'ms' : '') + ')' : '')],
      [t('timeouts'), timeoutVal, timeoutTip],
    ];
    if (activeFlags.length) chips.push(['', activeFlags.join(' · '), flagsTip]);
    chips.push(['PID', c.pid + ' · ' + upStr, 'PID ' + c.pid + ' · ' + t('uptime') + ' ' + upStr]);
    let html = chips.map(([k, v, tip]) => '<span class="cfg-chip" title="' + esc(tip) + '">' + (k ? esc(k) + ' ' : '') + '<strong>' + esc(v) + '</strong></span>').join('');
    if (c.hasSavedConfig) html += '<button type="button" class="cfg-chip saved" id="cfgSavedChip" title="' + esc(t('settingsTitle')) + '">' + esc(t('customConfig')) + '</button>';
    $('configStrip').innerHTML = html;
    $('cfgSavedChip')?.addEventListener('click', openSettings);
  }

  function renderAlerts(s) {
    const rt = s.runtime;
    const banner = $('alertBanner');
    state.proxyCooldownUntil = rt.proxyCooldownMs > 0 ? s.now + rt.proxyCooldownMs : 0;
    if (rt.proxyCooldownMs > 0) {
      banner.className = 'alert-banner show';
      $('alertText').textContent = t('failedStatus') + ' · proxy circuit breaker (' + (rt.proxyFailureKey || 'proxy_error') + ')';
      $('alertRight').textContent = (rt.proxyCooldownMs / 1000).toFixed(1) + 's ' + t('remaining');
    } else if (rt.routeCooldownMs > 0) {
      banner.className = 'alert-banner show warn';
      $('alertText').textContent = t('degraded') + ' · HTTP 429 route_rate_limit_exceeded';
      $('alertRight').textContent = (rt.routeCooldownMs / 1000).toFixed(1) + 's ' + t('remaining');
    } else if (!s.kpi || !s.kpi.modelCalls) {
      banner.className = 'alert-banner show info';
      $('alertText').textContent = t('noData');
      $('alertRight').textContent = t('healthyWindow');
    } else if ((s.kpi.failed || 0) > 0) {
      banner.className = 'alert-banner show';
      $('alertText').textContent = t('failedStatus');
      $('alertRight').textContent = s.kpi.failed + ' ' + t('errorsWord');
    } else if ((s.kpi.overloadRate || 0) >= 20 || (s.kpi.saved || 0) > 0) {
      banner.className = 'alert-banner show warn';
      $('alertText').textContent = t(s.kpi.saved ? 'recoveredStatus' : 'degraded');
      const retryAfter = (s.recentRequests || []).find((r) => r.retry_after_s > 0)?.retry_after_s;
      $('alertRight').textContent = (s.kpi.saved
        ? (state.language === 'ru' ? 'Восстановлено · ' + s.kpi.saved : s.kpi.saved + ' ' + t('savedByRelay'))
        : t('overload') + ' · ' + s.kpi.overloadRate + '%') + (retryAfter ? ' · ' + t('serverHint') + ' ' + retryAfter + 's' : '');
    } else {
      banner.className = 'alert-banner show healthy';
      $('alertText').textContent = t('healthy');
      $('alertRight').textContent = s.kpi.modelCalls + ' ' + t('healthyWindow');
    }
  }

  function renderOps(s) {
    const rt = s.runtime;
    const maxRpm = rt.rpmMax;
    const ratio = maxRpm ? Math.min(1, rt.rpmUsed / maxRpm) : 0;
    const arc = $('rpmArc');
    $('rpmGauge').classList.toggle('unlimited', !maxRpm);
    arc.style.visibility = ratio ? 'visible' : 'hidden';
    arc.style.strokeDashoffset = String(100 * (1 - ratio));
    arc.style.stroke = ratio >= 0.92 ? 'var(--rose)' : ratio >= 0.72 ? 'var(--amber)' : 'var(--green)';
    $('rpmValue').textContent = rt.rpmUsed;
    $('rpmCap').textContent = maxRpm ? '/ ' + maxRpm + ' RPM' : 'RPM · ' + t('unlimited');
    $('rtClients').textContent = state.language === 'ru' ? 'SSE · ' + rt.sseClients : rt.sseClients + (rt.sseClients === 1 ? ' viewer' : ' viewers');

    const actCount = s.active.length;
    for (const [name, count] of [['Queue', rt.queuePending], ['Inflight', actCount]]) {
      $('m' + name).textContent = String(count);
      $('s' + name).textContent = '· ' + t('autoScale') + ' 0–' + rt.loadScale;
      $('b' + name).style.width = (100 * count / rt.loadScale) + '%';
    }

    const tokens = Math.floor(rt.retryTokens);
    const tokPct = 100 * tokens / rt.retryBurst;
    $('mTokens').textContent = tokens + ' / ' + rt.retryBurst;
    $('bTokens').style.width = tokPct + '%';
    $('bTokens').style.background = tokPct < 25 ? 'var(--rose)' : tokPct < 55 ? 'var(--amber)' : 'var(--sky)';

    $('mCache').textContent = state.language === 'ru' ? rt.modelsCacheEntries : rt.modelsCacheEntries + (rt.modelsCacheEntries === 1 ? ' entry' : ' entries');
    $('activeCount').textContent = state.language === 'ru' ? 'В работе · ' + actCount : actCount + ' active';

    // Only rebuild active list DOM when structure/stages change (elapsed ticks via 200ms text update)
    const actKey = s.active.map((a) => [a.id, a.stage, a.attempt, a.refused, a.activity, a.last_reason, a.model, a.req_bytes].join(':')).join('|') || 'EMPTY_' + s.config.port;
    if (state.keys.active === actKey) return;
    state.keys.active = actKey;

    const list = $('activeList');
    if (!actCount) {
       list.innerHTML = '<div class="active-empty"><span class="radar-dot"></span><span>' + esc(t('noActive')) + ' · 127.0.0.1:' + esc(s.config.port) + '</span></div>';
      return;
    }
    const now = s.now;
    const stageMeta = {
      queued: [state.language === 'ru' ? 'В очереди' : 'Queued', 'b-violet'],
      connecting: [state.language === 'ru' ? 'Заголовки' : 'Headers', 'b-sky'],
      waiting_output: [state.language === 'ru' ? 'Ожидание SSE' : 'Waiting SSE', 'b-sky'],
      streaming: [state.language === 'ru' ? 'Поток' : 'Streaming', 'b-green'],
      retrying: [state.language === 'ru' ? 'Повтор' : 'Retrying', 'b-amber'],
      cooldown: [state.language === 'ru' ? 'Пауза' : 'Cooldown', 'b-rose'],
      starting: [state.language === 'ru' ? 'Запуск' : 'Starting', 'b-muted'],
    };
    list.innerHTML = s.active.map((a) => {
      const [lbl, cls] = stageMeta[a.stage] || [a.stage, 'b-muted'];
      const elapsed = Math.max(0, now - a.startedAt);
      const attTxt = a.attempt ? ('#' + a.attempt + (a.refused ? ' · ' + a.refused + ' ref' : '')) : 'init';
      const detail = a.activity ? a.activity : (a.last_reason || a.path);
      return '<div class="active-item">' +
        '<span class="mono muted">' + esc(a.shortId) + '</span>' +
        '<span class="badge ' + cls + '">' + esc(lbl) + '</span>' +
        '<span class="mono" style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">' + esc(a.model !== '-' ? a.model : a.method + ' ' + a.path) + ' <span class="dim">· ' + esc(detail) + '</span></span>' +
        '<span class="mono muted active-hide-sm right">' + esc(attTxt) + (a.req_bytes ? ' · ' + fmtBytes(a.req_bytes) : '') + '</span>' +
        '<strong class="num" data-started="' + a.startedAt + '">' + fmtMs(elapsed) + '</strong>' +
      '</div>';
    }).join('');
  }

  function renderKpis(s) {
    const k = s.kpi;
    const key = JSON.stringify(k);
    if (state.keys.kpi === key) return;
    state.keys.kpi = key;

    $('kSuccess').textContent = k.successRate != null ? k.successRate.toFixed(1) + '%' : '—';
    $('kSuccess').style.color = k.successRate == null ? 'var(--text)' : k.successRate >= 98 ? 'var(--green)' : k.successRate >= 90 ? 'var(--amber)' : 'var(--rose)';
    const goneTip = k.clientGone
      ? (t('waitingShort') + ': ' + (k.clientGoneWaiting || 0) + ' · ' + t('streamingShort') + ': ' + (k.clientGoneStreaming || 0))
      : '';
    $('kSuccessSub').innerHTML =
      '<span>' + (state.language === 'ru' ? 'с 1-й' : '1st') + ' <strong class="num">' + k.firstTry + '</strong> (' + (k.firstTryRate != null ? k.firstTryRate + '%' : '—') + ')</span>' +
      '<span>' + (state.language === 'ru' ? 'ошибки' : 'Fail') + ' <strong class="num">' + k.failed + '</strong></span>' +
      '<span' + (goneTip ? ' title="' + esc(goneTip) + '"' : '') + '>' + (state.language === 'ru' ? 'отмена' : 'Gone') + ' <strong class="num">' + k.clientGone + '</strong>' + (k.clientGoneWaiting ? ' (' + k.clientGoneWaiting + ')' : '') + '</span>';

    $('kOverload').textContent = k.overloadRate != null ? k.overloadRate.toFixed(1) + '%' : '—';
    $('kOverload').style.color = k.overloadRate == null ? 'var(--text)' : k.overloadRate >= 45 ? 'var(--rose)' : k.overloadRate >= 20 ? 'var(--amber)' : 'var(--green)';
    $('kOverloadSub').innerHTML =
      '<span><strong class="num">' + k.overloadCount + '/' + k.knownAttempts + '</strong> ' + (state.language === 'ru' ? 'попыток' : 'att') + '</span>' +
      '<span><strong class="num">' + (k.attemptsPerCall ?? '—') + '</strong>' + t('perCall') + '</span>' +
      (k.attempt2OverloadPct != null ? '<span>#2 <strong class="num">' + k.attempt2OverloadPct + '%</strong></span>' : '');

    $('kTtfo').textContent = fmtMs(k.ttfo.p50);
    $('kTtfoSub').innerHTML =
      '<span>p90 <strong class="num">' + fmtMs(k.ttfo.p90) + '</strong></span>' +
      '<span>' + t('headers') + ' <strong class="num">' + fmtMs(k.headersMs.p50) + '</strong></span>' +
      '<span>' + t('decision') + ' <strong class="num">' + fmtMs(k.afterHeadersMs.p50) + '</strong></span>';

    $('kSaved').textContent = String(k.saved);
    $('kSavedSub').innerHTML =
      '<span>' + (state.language === 'ru' ? 'из' : 'of') + ' <strong class="num">' + k.retried + '</strong> ' + (state.language === 'ru' ? 'с повторами' : 'retried') + '</span>' +
      (k.hedgeSaved > 0 ? '<span>+<strong class="num">' + k.hedgeSaved + '</strong> ' + (state.language === 'ru' ? 'хедж' : 'hedge') + '</span>' : '') +
      (k.savedWaitSec > 0 ? '<span>~<strong class="num">' + fmtDur(k.savedWaitSec) + '</strong> ' + (state.language === 'ru' ? 'оценка' : 'saved') + '</span>' : '<span>' + (state.language === 'ru' ? 'всего ' + k.modelCalls : k.modelCalls + ' calls') + '</span>');

    $('kLimits').textContent = k.route429Count + ' / ' + k.timeoutsTotal;
    $('kLimits').style.color = (k.route429Count > 5 || k.timeoutsTotal > 3) ? 'var(--rose)' : (k.route429Count > 0 || k.timeoutsTotal > 0) ? 'var(--amber)' : 'var(--green)';
    $('kLimitsSub').innerHTML =
      '<span>q90 <strong class="num">' + fmtMs(k.queueMs.p90) + '</strong></span>' +
      (k.routeWaitMs ? '<span>' + t('queue') + ' <strong class="num">' + fmtMs(k.routeWaitMs) + '</strong></span>' : '<span>' + (state.language === 'ru' ? 'без остановок' : 'no route stalls') + '</span>');

    const mTotal = k.models.total;
    const hitPct = mTotal ? Math.round((100 * k.models.hit) / mTotal) : null;
    $('kModels').textContent = hitPct != null ? hitPct + '% ' + t('hit') : fmtBytes(k.reqBytes.p50);
    const topReason = Object.entries(k.models.reasons || {}).sort((a, b) => b[1] - a[1])[0];
    $('kModelsSub').innerHTML =
      '<span>/models <strong class="num">' + k.models.hit + '/' + mTotal + '</strong></span>' +
      '<span>POST <strong class="num">' + fmtBytes(k.reqBytes.p50) + '</strong></span>' +
      '<span>' + t('responseSize') + ' <strong class="num">' + fmtBytes(k.responseBytes.p50) + '</strong></span>' +
      (k.gzip ? '<span>gzip <strong class="num">' + k.gzip.ratio + '%</strong></span>' : (topReason ? '<span class="dim">' + esc(topReason[0]) + '</span>' : ''));
  }

  const chartData = document.querySelector('.chart-data');
  chartData.addEventListener('toggle', () => {
    const summary = chartData.querySelector('summary');
    summary.dataset.i18n = chartData.open ? 'hideTable' : 'showTable';
    summary.textContent = t(summary.dataset.i18n);
  });

  function renderTimeline(s) {
    const svg = $('timelineSvg');
    const shell = $('chartShell');
    const series = s.series || [];
    const W = shell.clientWidth || 720;
    const chartKey = W + '|' + s.bucketMs + '|' + s.config.maxRpm + '|' + JSON.stringify(series);
    if (state.keys.chart === chartKey) return;
    state.keys.chart = chartKey;

    const H = 284;
    const pad = { top: 16, right: 42, bottom: 26, left: 36 };
    const cw = W - pad.left - pad.right;
    const ch = H - pad.top - pad.bottom;

    const rpmLine = s.bucketMs === 60_000 ? s.config.maxRpm : 0;
    const peak = Math.max(4, rpmLine * 1.08, ...series.map((b) => b.total));
    const maxBar = 4 * Math.ceil(peak / 4);

    const n = series.length || 1;
    const step = cw / n;
    const barW = Math.min(18, step * 0.68);
    const yBar = (v) => pad.top + ch - (v / maxBar) * ch;
    const yPct = (p) => pad.top + ch - (p / 100) * ch;

    const out = [];
    for (let i = 0; i <= 4; i++) {
      const v = (maxBar / 4) * i;
      const y = yBar(v);
      out.push('<line x1="' + pad.left + '" y1="' + y + '" x2="' + (W - pad.right) + '" y2="' + y + '" stroke="var(--border)" stroke-dasharray="' + (i === 0 ? '' : '2,3') + '"/>');
      out.push('<text x="' + (pad.left - 7) + '" y="' + (y + 3.5) + '" text-anchor="end" fill="var(--text-dim)" font-size="10" font-family="var(--mono)">' + v + '</text>');
    }
    for (const p of [0, 50, 100]) {
      const y = yPct(p);
      out.push('<text x="' + (W - pad.right + 6) + '" y="' + (y + 3.5) + '" text-anchor="start" fill="var(--text-dim)" font-size="10" font-family="var(--mono)">' + p + '%</text>');
    }
    if (rpmLine) {
      const yr = yBar(rpmLine);
      out.push('<line x1="' + pad.left + '" y1="' + yr + '" x2="' + (W - pad.right) + '" y2="' + yr + '" stroke="var(--rose)" stroke-opacity="0.55" stroke-dasharray="4,4"/>');
      out.push('<text x="' + (W - pad.right - 4) + '" y="' + (yr - 4) + '" text-anchor="end" fill="var(--rose)" font-size="10" font-family="var(--mono)">' + t('cap') + ' ' + s.config.maxRpm + ' RPM</text>');
    }

    const pts = [];
    const labelEvery = Math.max(1, Math.ceil(n / 8), Math.ceil(48 / step));
    series.forEach((b, i) => {
      const cx = pad.left + step * i + step / 2;
      const x = cx - barW / 2;
      let acc = 0;
      const segs = [
        [b.output, 'var(--green)'],
        [b.overload, 'var(--amber)'],
        [b.rate429 + b.timeout, 'var(--rose)'],
        [b.other, 'var(--text-dim)'],
      ];
      for (const [val, color] of segs) {
        if (!val) continue;
        const yTop = yBar(acc + val);
        const yBot = yBar(acc);
        const h = yBot - yTop;
        out.push('<rect x="' + x.toFixed(1) + '" y="' + yTop.toFixed(2) + '" width="' + barW.toFixed(1) + '" height="' + h.toFixed(2) + '" rx="1.5" fill="' + color + '" fill-opacity="0.88"/>');
        acc += val;
      }
      if (b.overloadPct != null) pts.push([cx, yPct(b.overloadPct), i]);
      const isLast = i === n - 1;
      const tooClose = !isLast && (n - 1 - i) * step < 42;
      if ((i % labelEvery === 0 && !tooClose) || isLast) {
        out.push('<text x="' + cx.toFixed(1) + '" y="' + (H - 7) + '" text-anchor="middle" fill="var(--text-dim)" font-size="10" font-family="var(--mono)">' + fmtHm(b.ts) + '</text>');
      }
       out.push('<rect class="bar-hit" tabindex="0" role="img" aria-label="' + esc(fmtHm(b.ts) + ': ' + b.output + ' ' + t('output') + ', ' + b.overload + ' ' + t('overload') + ', ' + (b.rate429 + b.timeout) + ' ' + t('limits') + ', ' + b.other + ' ' + t('other')) + '" data-idx="' + i + '" x="' + (pad.left + step * i).toFixed(1) + '" y="' + pad.top + '" width="' + step.toFixed(1) + '" height="' + ch + '" fill="transparent" style="cursor:crosshair"/>');
    });

    if (pts.length) {
      // A missing denominator is a gap, not a measured rate.
      const d = pts.map(([x, y, index], i) =>
        (i && pts[i - 1][2] === index - 1 ? 'L' : 'M') + x.toFixed(1) + ',' + y.toFixed(1)).join(' ');
      out.push('<path d="' + d + '" fill="none" stroke="var(--sky)" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" style="pointer-events:none"/>');
      for (const [x, y] of pts) {
        out.push('<circle cx="' + x.toFixed(1) + '" cy="' + y.toFixed(1) + '" r="2.3" fill="var(--sky)" style="pointer-events:none"/>');
      }
    }

    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    svg.setAttribute('aria-label', t('timeline'));
    svg.innerHTML = out.join('');

    $('timelineTable').innerHTML = '<table><thead><tr><th>' + t('time') + '</th><th>' + esc(t('output')) + '</th><th>' + esc(t('overload')) + '</th><th>429</th><th>' + t('timeout') + '</th><th>' + t('other') + '</th><th>' + esc(t('overloadPct')) + '</th><th>TTFO p50</th></tr></thead><tbody>' +
      series.map((b) => '<tr><td class="mono">' + esc(fmtHm(b.ts)) + '</td><td>' + b.output + '</td><td>' + b.overload + '</td><td>' + b.rate429 + '</td><td>' + b.timeout + '</td><td>' + b.other + '</td><td>' + (b.overloadPct == null ? '—' : b.overloadPct + '%') + '</td><td>' + fmtMs(b.ttfoP50) + '</td></tr>').join('') + '</tbody></table>';

    const tt = $('chartTooltip');
    tt.classList.remove('show');
    if (!shell.dataset.ttBound) {
      shell.dataset.ttBound = '1';
      shell.addEventListener('mouseleave', () => tt.classList.remove('show'));
    }
    svg.querySelectorAll('.bar-hit').forEach((hit) => {
      hit.addEventListener('mouseenter', () => {
        const idx = Number(hit.dataset.idx);
        const b = series[idx];
        if (!b) return;
        hit.setAttribute('fill', 'rgba(148,163,184,0.10)');
         tt.innerHTML =
          '<div class="tt-title">' + fmtHm(b.ts) + (s.bucketMs > 60_000 ? ' – ' + fmtHm(b.ts + s.bucketMs) : '') + '</div>' +
           '<div class="tt-row"><span>' + t('output') + '</span><strong style="color:var(--green)">' + b.output + '</strong></div>' +
           '<div class="tt-row"><span>' + t('overload') + '</span><strong style="color:var(--amber)">' + b.overload + '</strong></div>' +
           '<div class="tt-row"><span>429 / ' + t('timeout') + '</span><strong style="color:var(--rose)">' + b.rate429 + ' / ' + b.timeout + '</strong></div>' +
           '<div class="tt-row"><span>' + t('other') + '</span><strong>' + b.other + '</strong></div>' +
           '<div class="tt-row"><span>' + t('overloadPct') + '</span><strong style="color:var(--sky)">' + (b.overloadPct != null ? b.overloadPct + '%' : '—') + '</strong></div>' +
           '<div class="tt-row"><span>TTFO p50</span><strong>' + fmtMs(b.ttfoP50) + '</strong></div>';
        const left = pad.left + step * idx + step / 2;
        const width = tt.offsetWidth;
        tt.style.left = (left + width + 12 <= W ? left + 12 : Math.max(0, left - width - 12)) + 'px';
        tt.style.top = '14px';
        tt.classList.add('show');
      });
      hit.addEventListener('mouseleave', () => {
        hit.setAttribute('fill', 'transparent');
        tt.classList.remove('show');
      });
      hit.addEventListener('focus', () => hit.dispatchEvent(new Event('mouseenter')));
      hit.addEventListener('blur', () => hit.dispatchEvent(new Event('mouseleave')));
    });
  }

  function renderAnalytics(s) {
    const k = s.kpi;
    const key = JSON.stringify([k.queueMs, k.headersMs, k.afterHeadersMs, k.streamMs, s.attemptBreakdown, k.activities, k.byModel, k.hedges]);
    if (state.keys.ana === key) return;
    state.keys.ana = key;

    const stages = [
      [t('queue'), k.queueMs.p50, k.queueMs.p90, 'var(--violet)'],
      [t('headers'), k.headersMs.p50, k.headersMs.p90, 'var(--sky)'],
      [t('decision'), k.afterHeadersMs.p50, k.afterHeadersMs.p90, 'var(--amber)'],
      [t('stream'), k.streamMs.p50, k.streamMs.p90, 'var(--green)'],
    ];
    const maxLat = Math.max(...stages.map((x) => x[2] || 0));
    $('latencyScale').textContent = 'p50 / p90' + (maxLat ? ' · 0–' + fmtMs(maxLat) : '');
    $('waterfall').innerHTML = stages.map(([lbl, p50, p90, col]) => {
      const w50 = maxLat ? 100 * p50 / maxLat : 0;
      const w90 = maxLat ? 100 * p90 / maxLat : 0;
      return '<div class="wf-row">' +
        '<span class="wf-lbl">' + lbl + '</span>' +
        '<div class="bar-track" style="position:relative;height:8px">' +
          '<div style="position:absolute;inset:0;width:' + w90.toFixed(1) + '%;background:' + col + ';opacity:0.28;border-radius:99px"></div>' +
          '<div style="position:absolute;inset:0;width:' + w50.toFixed(1) + '%;background:' + col + ';border-radius:99px"></div>' +
        '</div>' +
        '<span class="wf-val">' + fmtMs(p50) + ' <span class="dim">/ ' + fmtMs(p90) + '</span></span>' +
      '</div>';
    }).join('');

    const ab = s.attemptBreakdown || [];
    const calls = ab.reduce((sum, group) => sum + group.count, 0);
    $('attemptFunnel').innerHTML = ab.map((g) => {
      const w = calls ? 100 * g.count / calls : 0;
      const share = !calls ? '—' : w > 0 && w < 0.1 ? '&lt;0.1%' : w < 100 && w > 99.9 ? '&gt;99.9%' : Number(w.toFixed(1)) + '%';
      const col = g.label === '1' ? 'var(--green)' : g.label === '2' ? 'var(--sky)' : g.label === '3' ? 'var(--amber)' : 'var(--rose)';
      return '<div class="funnel-row">' +
         '<span class="mono muted">' + esc(g.label) + '</span>' +
        '<div class="bar-track" style="height:7px"><div class="bar-fill" style="width:' + w + '%;background:' + col + '"></div></div>' +
        '<span class="mono right">' + share + ' · ' + g.ok + '/' + g.count + ' <span class="dim">· ' + fmtMs(g.ttfoP50) + '</span></span>' +
      '</div>';
    }).join('');

    const acts = Object.entries(k.activities || {}).sort((a, b) => b[1] - a[1]);
    $('activityPills').innerHTML = acts.length
      ? acts.slice(0, 5).map(([name, cnt]) => '<span class="mini-pill">' + esc(name) + ' <strong>' + cnt + '</strong></span>').join('')
      : '<span class="dim">' + t('noActivity') + '</span>';

    const mPills = [];
    for (const m of (k.byModel || [])) {
      const tip = m.model + ': ' + m.overload + '/' + m.n + ' ' + t('overload').toLowerCase() + (m.outP50 != null ? ' · p50 ' + fmtMs(m.outP50) : '');
      mPills.push('<span class="mini-pill" title="' + esc(tip) + '">' + esc(m.model) + ' <strong>' + m.overloadPct + '%</strong>' + (m.outP50 != null ? ' <span class="dim">' + fmtMs(m.outP50) + '</span>' : '') + '</span>');
    }
    if (k.hedges && k.hedges.sent > 0) {
      const winPct = Math.round((100 * k.hedges.won) / k.hedges.calls);
      mPills.push('<span class="mini-pill">' + esc(t('hedgeWonShort')) + ' <strong>' + k.hedges.won + '/' + k.hedges.calls + '</strong> <span class="dim">(' + winPct + '%)</span></span>');
    }
    $('modelAnalytics').classList.toggle('hidden', !mPills.length);
    $('modelPills').innerHTML = mPills.join('');
  }

  function renderFeed() {
    if (!state.snap) return;
    $('tabReqCount').textContent = state.snap.recentRequests.length;
    $('tabAttCount').textContent = state.snap.recentAttempts.length;
    $('tabLogCount').textContent = state.logs.length;
    if (state.tab === 'requests') renderRequests();
    else if (state.tab === 'attempts') renderAttempts();
    else renderLogs();
  }

  function renderRequests() {
    const q = state.search;
    const all = state.snap?.recentRequests || [];
    const topId = all[0]?.request_id || '';
     const key = state.filter + '|' + q + '|' + state.expandedId + '|' + all.length + '|' + (state.snap?.recentAttempts?.length || 0) + '|' + topId;
    if (state.keys.req === key) return;
    state.keys.req = key;

    const rows = all.filter((r) => {
      if (state.filter === 'models') { if (r.path !== '/models') return false; }
      else if (state.filter === 'retried') { if (!(r.retries > 0 || r.refused > 0)) return false; }
      else if (state.filter === 'errors') { if (!(r.outcome === 'failed' || r.route_limits > 0 || r.timeouts > 0 || r.outcome === 'upstream_broke')) return false; }
      else { if (r.path !== '/responses' && !q) return false; }
      if (!q) return true;
      return JSON.stringify(r).toLowerCase().includes(q);
    });

    const tb = $('reqTbody');
    const focusedId = tb.contains(document.activeElement) ? document.activeElement.dataset.rid : null;
    if (!rows.length) {
      tb.innerHTML = '<tr><td colspan="12" class="dim" style="text-align:center;padding:24px">' + t('noRequests') + '</td></tr>';
      return;
    }

    tb.innerHTML = rows.slice(0, 80).map((r) => {
      const ok = r.outcome === 'completed' && (r.path !== '/responses' || r.response_completed !== false);
      const badge = ok
        ? '<span class="badge b-green">completed</span>'
        : r.outcome === 'client_gone_before_completed'
          ? '<span class="badge b-muted">client_gone</span>'
          : '<span class="badge b-rose">' + esc(r.error_code || r.outcome || 'failed') + '</span>';
      const detailParts = [];
      if (r.first_activity) detailParts.push(r.first_activity);
      if (r.models_cache) detailParts.push('cache:' + r.models_cache + (r.cache_reasons ? ' (' + r.cache_reasons.join(',') + ')' : ''));
      if (r.route_limits) detailParts.push('429×' + r.route_limits);
      if (r.timeouts) detailParts.push('timeout×' + r.timeouts);
      if (r.gzip_bytes) detailParts.push('gzip ' + fmtBytes(r.gzip_bytes));
      const model = r.path === '/responses' ? (r.model || 'responses') : '-';
      const expanded = state.expandedId === r.request_id;
       let html = '<tr class="clickable" tabindex="0" role="button" aria-expanded="' + String(expanded) + '" data-rid="' + esc(r.request_id) + '">' +
        '<td class="mono muted">' + fmtTime(r._ts) + '</td>' +
        '<td class="mono">' + esc((r.request_id || '').slice(0, 8)) + '</td>' +
        '<td class="mono">' + esc(r.method + ' ' + r.path) + '</td>' +
        '<td class="mono muted" title="' + esc(model) + '">' + esc(model) + '</td>' +
        '<td>' + badge + '</td>' +
        '<td class="right mono">' + (r.attempts ?? 0) + (r.refused ? ' <span style="color:var(--amber)">(' + r.refused + ')</span>' : '') + '</td>' +
        '<td class="right mono muted">' + (r.queue_ms ? fmtMs(r.queue_ms) : '—') + '</td>' +
        '<td class="right mono">' + fmtMs(r.first_event_ms) + '</td>' +
        '<td class="right mono">' + fmtMs(r.total_ms) + '</td>' +
        '<td class="right mono muted">' + fmtBytes(r.req_bytes) + '</td>' +
        '<td class="right mono muted">' + fmtBytes(r.response_bytes) + '</td>' +
        '<td class="muted" title="' + esc(detailParts.join(' · ')) + '">' + esc(detailParts.join(' · ') || '—') + '</td>' +
      '</tr>';
      if (expanded) {
        const clean = { ...r }; delete clean._ts;
        const attemptRows = (state.snap?.recentAttempts || []).filter((a) => a.request_id === r.request_id).sort((a, b) => (a.attempt || 0) - (b.attempt || 0));
        const timeline = attemptRows.length ? attemptRows.map((a) => {
          const kind = a.result === 'output' ? 'ok' : a.result === 'overload' ? 'warn' : a.status === 429 || String(a.reason || '').includes('timeout') ? 'err' : '';
          const label = a.result === 'output' ? t('output') : a.result === 'overload' ? t('overload') : (a.reason || t('error'));
          const details = [a.model || '-', a.status != null ? 'HTTP ' + a.status : '', a.retry_after_s != null ? t('retryAfter') + ' ' + a.retry_after_s + 's' : ''].filter(Boolean).join(' · ');
          return '<div class="attempt-step ' + kind + '"><span class="step-num">' + esc(a.attempt ?? '—') + '</span><div class="step-main"><strong>' + esc(label) + '</strong><span>' + esc(details) + '</span></div><span class="step-time">' + fmtMs(a.elapsed_ms) + '</span></div>';
        }).join('') : '<div class="dim">' + esc(t('noAttempts')) + '</div>';
        html += '<tr class="detail-row"><td colspan="12">' +
          '<div class="detail-head"><strong class="mono">' + esc(t('request')) + ' · ' + esc(r.request_id) + '</strong>' +
          '<button class="copy-json-btn" data-copy="' + esc(r.request_id) + '">' + esc(t('copyJson')) + '</button></div>' +
          '<div class="detail-layout"><div class="detail-section"><div class="detail-section-title">' + esc(t('attemptTimeline')) + '</div><div class="attempt-timeline">' + timeline + '</div></div>' +
          '<div class="detail-section"><div class="detail-section-title">' + esc(t('telemetry')) + '</div><pre class="detail-pre">' + esc(JSON.stringify(clean, null, 2)) + '</pre></div></div>' +
        '</td></tr>';
      }
      return html;
    }).join('');

    tb.querySelectorAll('tr.clickable').forEach((tr) => {
       if (focusedId && tr.dataset.rid === focusedId) tr.focus({ preventScroll: true });
       const toggle = () => {
        const id = tr.dataset.rid;
        state.expandedId = state.expandedId === id ? null : id;
        state.keys.req = null;
        renderRequests();
       };
       tr.addEventListener('click', toggle);
       tr.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggle(); } });
    });
    tb.querySelectorAll('.copy-json-btn').forEach((btn) => {
      btn.addEventListener('click', (e) => {
        e.stopPropagation();
        const found = (state.snap?.recentRequests || []).find((x) => x.request_id === btn.dataset.copy);
        if (found) navigator.clipboard?.writeText(JSON.stringify(found, null, 2));
         btn.textContent = t('copied');
         setTimeout(() => { btn.textContent = t('copyJson'); }, 1200);
      });
    });
  }

  function renderAttempts() {
    const q = state.search;
    const all = state.snap?.recentAttempts || [];
    const topSeq = all[0]?.seq || 0;
    const key = q + '|' + all.length + '|' + topSeq;
    if (state.keys.att === key) return;
    state.keys.att = key;

    const rows = all.filter((a) => !q || JSON.stringify(a).toLowerCase().includes(q));
    const tb = $('attTbody');
    if (!rows.length) {
      tb.innerHTML = '<tr><td colspan="12" class="dim" style="text-align:center;padding:24px">' + t('noAttemptsInWindow') + '</td></tr>';
      return;
    }
    tb.innerHTML = rows.slice(0, 100).map((a) => {
      const badge = a.result === 'output'
        ? '<span class="badge b-green">output</span>'
        : a.result === 'overload'
          ? '<span class="badge b-amber">overload</span>'
          : (a.status === 429 || String(a.reason).includes('timeout'))
            ? '<span class="badge b-rose">' + esc(a.reason || 'error') + '</span>'
            : '<span class="badge b-muted">' + esc(a.result || 'other') + '</span>';
      const decMs = (Number.isFinite(a.elapsed_ms) && Number.isFinite(a.headers_ms)) ? Math.max(0, a.elapsed_ms - a.headers_ms) : null;
      const reasonTxt = (a.reason || '—') + (a.retry_after_s != null ? ' (ra ' + a.retry_after_s + 's)' : '');
      return '<tr>' +
        '<td class="mono muted">' + fmtTime(a._ts) + '</td>' +
        '<td class="mono dim">#' + esc(a.seq) + '</td>' +
        '<td class="mono">' + esc((a.request_id || '').slice(0, 8)) + '</td>' +
        '<td class="right mono">' + esc(a.attempt) + '</td>' +
        '<td class="mono muted" title="' + esc(a.model || '-') + '">' + esc(a.model || '-') + '</td>' +
        '<td>' + badge + '</td>' +
        '<td class="right mono">' + esc(a.status ?? '—') + '</td>' +
        '<td class="right mono muted">' + fmtMs(a.headers_ms) + '</td>' +
        '<td class="right mono muted">' + fmtMs(decMs) + '</td>' +
        '<td class="right mono">' + fmtMs(a.elapsed_ms) + '</td>' +
        '<td class="right mono muted">' + esc(a.pending ?? '—') + '</td>' +
        '<td class="muted" title="' + esc(reasonTxt) + '">' + esc(reasonTxt) + '</td>' +
      '</tr>';
    }).join('');
  }

  function renderLogs() {
    const q = state.search;
    const box = $('panelLogs');
    const items = state.logs.filter((l) => !q || l.line.toLowerCase().includes(q));
    box.innerHTML = items.map((l) => {
      const t = l.line;
      const cls = /overload|429|timeout|retry|cooldown|restart/i.test(t) ? 'warn'
        : /error|fail|giving up|broke|refused|exception/i.test(t) ? 'err'
        : /committed|done in|listening|config updated/i.test(t) ? 'ok'
        : /-->/.test(t) ? 'info' : '';
      return '<div class="log-line ' + cls + '">' + esc(t) + '</div>';
    }).join('');
    if ($('autoScroll').checked) box.scrollTop = box.scrollHeight;
  }

  window.addEventListener('resize', () => {
    if (state.snap) { state.keys.chart = null; renderTimeline(state.snap); }
  });
  connect();
})();
</script>
</body>
</html>
`;
