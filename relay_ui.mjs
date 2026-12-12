// Real-time telemetry store, SSE broadcaster, config/restart API, and
// self-contained zero-jitter English web UI for Codex Retry Relay.
import fs from 'node:fs';
import path from 'node:path';

const STAMP_RE = /^(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d)([+-]\d\d:\d\d) (.*)$/;
const MAX_REQUESTS = 4000;
const MAX_ATTEMPTS = 6000;
const MAX_LOGS = 300;
const MAX_SSE_CLIENTS = 16;
const MAX_JSON_BODY = 16 * 1024;

const WINDOWS = {
  '15m': 15 * 60_000,
  '1h': 60 * 60_000,
  '6h': 6 * 60 * 60_000,
  '24h': 24 * 60 * 60_000,
  all: null,
};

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
      const busy = this.active.size > 0 || rt.rpmUsed > 0 || rt.queuePending > 0 || rt.routeCooldownMs > 0 || rt.proxyCooldownMs > 0;
      if (busy || this.lastActiveTick) {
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

  snapshot(windowKey = '1h') {
    const win = parseWindow(windowKey);
    const now = Date.now();
    const span = WINDOWS[win];
    const from = span === null ? 0 : now - span;
    const reqs = this.requests.filter((r) => r._ts >= from);
    const atts = this.attempts.filter((a) => a._ts >= from);
    const modelReqs = reqs.filter((r) => r.method === 'POST' && r.path === '/responses');
    const modelsReqs = reqs.filter((r) => r.method === 'GET' && r.path === '/models');

    let completed = 0, firstTry = 0, retried = 0, saved = 0, failed = 0, clientGone = 0;
    let totalAttemptsSum = 0, totalRefusedSum = 0, route429Calls = 0, routeLimitsTotal = 0;
    let routeWaitTotal = 0, timeoutsTotal = 0, savedRetryAfterSec = 0;
    let gzipCount = 0, gzipRawSum = 0, gzipOutSum = 0;

    const ttfoVals = [], totalVals = [], queueVals = [], reqBytesVals = [];
    const byAttempt = new Map();
    const byActivity = {};
    const byError = {};

    for (const r of modelReqs) {
      const ok = r.response_completed === true && r.outcome === 'completed';
      const gone = r.outcome === 'client_gone_before_completed';
      if (ok) completed++;
      else if (gone) clientGone++;
      else {
        failed++;
        const code = r.error_code || r.outcome || 'unknown';
        byError[code] = (byError[code] || 0) + 1;
      }

      const refused = typeof r.refused === 'number' ? r.refused : Math.max(0, (r.attempts || 1) - 1);
      const isRetried = typeof r.retries === 'number' ? r.retries > 0 : (refused > 0 && (r.attempts || 0) > 1);
      if (isRetried) {
        retried++;
        if (ok) {
          saved++;
          if (r.retry_after_s > 0) savedRetryAfterSec += r.retry_after_s * Math.max(1, refused);
        }
      } else if (ok && (r.attempts || 0) >= 1) {
        firstTry++;
      }

      totalAttemptsSum += r.attempts || 0;
      totalRefusedSum += refused;
      if (r.route_limits > 0) { route429Calls++; routeLimitsTotal += r.route_limits; }
      if (r.route_wait_ms > 0) routeWaitTotal += r.route_wait_ms;
      if (r.timeouts > 0) timeoutsTotal += r.timeouts;

      if (ok && Number.isFinite(r.first_event_ms)) ttfoVals.push(r.first_event_ms);
      if (ok && Number.isFinite(r.total_ms)) totalVals.push(r.total_ms);
      if (Number.isFinite(r.queue_ms)) queueVals.push(r.queue_ms);
      if (Number.isFinite(r.req_bytes)) reqBytesVals.push(r.req_bytes);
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
      } else if (a.reason === 'headers_timeout' || a.reason === 'content_timeout') {
        attTimeout++;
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
      else if (a.reason === 'headers_timeout' || a.reason === 'content_timeout') b.timeout++;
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

    return {
      now,
      window: win,
      bucketMs,
      config: cfg,
      runtime: {
        ...rt,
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
        failed,
        clientGone,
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
        gzip: gzipCount ? { count: gzipCount, ratio: Math.round((1000 * gzipOutSum) / gzipRawSum) / 10 } : null,
        models: { total: modelsReqs.length, hit: modelsHit, miss: modelsMiss, bypass: modelsBypass, reasons: cacheReasons },
        errors: byError,
        activities: byActivity,
      },
      series,
      attemptBreakdown,
      recentRequests: reqs.slice(-120).reverse(),
      recentAttempts: atts.slice(-120).reverse(),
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
    --text-dim: #64748b;
    --green: #22c55e;
    --green-soft: rgba(34, 197, 94, 0.14);
    --amber: #f59e0b;
    --amber-soft: rgba(245, 158, 11, 0.15);
    --rose: #f43f5e;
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
    --text-dim: #64748b;
    --green: #16a34a;
    --green-soft: rgba(22, 163, 74, 0.12);
    --amber: #d97706;
    --amber-soft: rgba(217, 119, 6, 0.12);
    --rose: #e11d48;
    --rose-soft: rgba(225, 29, 72, 0.12);
    --sky: #0284c7;
    --sky-soft: rgba(2, 132, 199, 0.12);
    --violet: #7c3aed;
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
    max-width: 1480px;
    margin: 0 auto;
    padding: 10px 20px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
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
  .brand-sub { font-size: 11px; color: var(--text-sec); display: flex; align-items: center; gap: 8px; }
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

  .controls { display: flex; align-items: center; gap: 7px; flex-wrap: wrap; }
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
    max-width: 1480px;
    margin: 0 auto;
    padding: 14px 20px 36px;
    display: flex;
    flex-direction: column;
    gap: 14px;
  }

  /* Config Strip — single non-jumping row */
  .config-strip {
    display: flex;
    align-items: center;
    gap: 7px;
    overflow-x: auto;
    scrollbar-width: none;
    min-height: 28px;
    font-size: 11.5px;
    color: var(--text-sec);
  }
  .config-strip::-webkit-scrollbar { display: none; }
  .cfg-chip {
    display: inline-flex; align-items: center; gap: 5px;
    padding: 3px 8px; background: var(--card);
    border: 1px solid var(--border); border-radius: 6px;
    white-space: nowrap; flex-shrink: 0;
  }
  .cfg-chip strong { color: var(--text); font-weight: 600; font-family: var(--mono); }
  .cfg-chip.saved { border-color: rgba(56, 189, 248, 0.4); color: var(--sky); }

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
  .alert-left { display: flex; align-items: center; gap: 10px; font-weight: 600; }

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
    gap: 8px; margin-bottom: 12px; min-height: 20px;
  }
  .card-title {
    font-size: 12px; font-weight: 600; text-transform: uppercase;
    letter-spacing: 0.05em; color: var(--text-sec);
    display: flex; align-items: center; gap: 7px; white-space: nowrap;
  }
  .card-meta { font-size: 11.5px; color: var(--text-dim); white-space: nowrap; }

  /* Row 1: Fixed-Height Live Ops (zero vertical jump!) */
  .ops-grid {
    display: grid;
    grid-template-columns: 360px 1fr;
    gap: 14px;
    align-items: stretch;
  }
  @media (max-width: 1040px) { .ops-grid { grid-template-columns: 1fr; } }

  .gauge-wrap {
    display: grid;
    grid-template-columns: 140px 1fr;
    gap: 14px;
    align-items: center;
    height: 124px;
  }
  .gauge-box { position: relative; width: 140px; height: 96px; display: grid; place-items: center; }
  .gauge-val { position: absolute; bottom: 6px; text-align: center; }
  .gauge-big { font-size: 24px; font-weight: 700; line-height: 1.05; }
  .gauge-lbl { font-size: 11px; color: var(--text-sec); }

  .rt-meters { display: flex; flex-direction: column; gap: 9px; }
  .meter-row { display: flex; flex-direction: column; gap: 4px; }
  .meter-top { display: flex; justify-content: space-between; font-size: 11.5px; color: var(--text-sec); }
  .meter-top strong { color: var(--text); font-family: var(--mono); }
  .bar-track { height: 6px; background: var(--muted-bg); border-radius: 99px; overflow: hidden; }
  .bar-fill { height: 100%; border-radius: 99px; transition: width 220ms ease, background 220ms ease; }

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
  @media (max-width: 760px) {
    .active-item { grid-template-columns: 70px 96px 1fr 56px; }
    .active-hide-sm { display: none; }
  }

  /* Row 2: Fixed-Height 6 KPI Cards */
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(6, 1fr);
    gap: 12px;
  }
  @media (max-width: 1280px) { .kpi-grid { grid-template-columns: repeat(3, 1fr); } }
  @media (max-width: 680px) { .kpi-grid { grid-template-columns: repeat(2, 1fr); } }
  .kpi {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    box-shadow: var(--shadow);
    padding: 13px 14px;
    display: flex; flex-direction: column; gap: 4px;
    position: relative; overflow: hidden;
    height: 104px;
  }
  .kpi::before {
    content: ""; position: absolute; top: 0; left: 0; right: 0; height: 2px;
    background: var(--kpi-accent, transparent); opacity: 0.75;
  }
  .kpi-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--text-sec); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .kpi-value { font-size: 23px; font-weight: 700; letter-spacing: -0.02em; line-height: 1.15; margin-top: 1px; white-space: nowrap; }
  .kpi-sub { font-size: 11px; color: var(--text-sec); display: flex; flex-wrap: wrap; gap: 2px 8px; margin-top: auto; line-height: 1.35; max-height: 32px; overflow: hidden; }
  .kpi-sub span { white-space: nowrap; }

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

  .chart-shell { position: relative; width: 100%; height: 284px; }
  .chart-shell svg { width: 100%; height: 100%; display: block; overflow: visible; }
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
  .wf-list { display: flex; flex-direction: column; gap: 7px; }
  .wf-row { display: grid; grid-template-columns: 106px 1fr 104px; align-items: center; gap: 10px; font-size: 11.5px; }
  .wf-lbl { color: var(--text-sec); white-space: nowrap; }
  .wf-val { text-align: right; color: var(--text); font-family: var(--mono); white-space: nowrap; }

  .funnel-grid { display: flex; flex-direction: column; gap: 6px; }
  .funnel-row { display: grid; grid-template-columns: 54px 1fr 122px; align-items: center; gap: 10px; font-size: 11.5px; height: 18px; }

  .pill-row { display: flex; flex-wrap: wrap; gap: 6px; min-height: 26px; align-items: center; }
  .mini-pill {
    display: inline-flex; align-items: center; gap: 5px;
    padding: 2px 8px; border-radius: 999px;
    background: var(--bg-elev); border: 1px solid var(--border);
    font-size: 11px; color: var(--text-sec); white-space: nowrap;
  }
  .mini-pill strong { color: var(--text); font-family: var(--mono); }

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
    min-width: 980px;
    border-collapse: collapse;
    table-layout: fixed;
    font-size: 12px;
  }
  thead th {
    position: sticky; top: 0; z-index: 2;
    background: var(--bg-elev); color: var(--text-sec);
    font-weight: 600; font-size: 11px; text-transform: uppercase;
    letter-spacing: 0.04em; text-align: left;
    padding: 8px 10px; border-bottom: 1px solid var(--border);
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  tbody tr { border-bottom: 1px solid var(--border); transition: background 100ms ease; }
  tbody tr.clickable { cursor: pointer; }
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
    width: min(460px, 100vw);
    background: var(--bg-elev);
    border-left: 1px solid var(--border-strong);
    box-shadow: -12px 0 40px rgba(0, 0, 0, 0.5);
    display: flex; flex-direction: column;
    transform: translateX(102%);
    transition: transform 200ms cubic-bezier(0.22, 1, 0.36, 1);
  }
  .drawer.open { transform: translateX(0); }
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
  .foot-right { display: flex; gap: 8px; }

  .form-sec { display: flex; flex-direction: column; gap: 10px; }
  .form-sec-title {
    font-size: 11px; font-weight: 650; text-transform: uppercase;
    letter-spacing: 0.05em; color: var(--text-dim);
    padding-bottom: 4px; border-bottom: 1px solid var(--border);
  }
  .field-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
  .field { display: flex; flex-direction: column; gap: 4px; }
  .field.full { grid-column: 1 / -1; }
  .field label { font-size: 11.5px; font-weight: 500; color: var(--text-sec); display: flex; justify-content: space-between; }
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
    opacity: 0; pointer-events: none;
    transition: opacity 150ms ease, transform 150ms ease;
  }
  .modal.open { opacity: 1; pointer-events: auto; transform: translate(-50%, -50%) scale(1); }
  .modal h3 { margin: 0 0 8px; font-size: 15px; font-weight: 650; }
  .modal p { margin: 0 0 14px; color: var(--text-sec); font-size: 12.5px; }
  .modal-warn {
    padding: 8px 10px; border-radius: var(--radius-sm); margin-bottom: 14px;
    background: var(--amber-soft); border: 1px solid rgba(245, 158, 11, 0.35);
    color: var(--amber); font-size: 12px; font-weight: 500;
  }
  .modal-foot { display: flex; justify-content: flex-end; gap: 8px; }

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
        <h1>Codex Retry Relay</h1>
        <div class="brand-sub">
          <span id="livePill" class="live-pill offline"><span class="dot"></span><span id="liveLabel">CONNECTING</span></span>
          <span id="updatedAt" class="mono">Waiting for stream...</span>
        </div>
      </div>
    </div>

    <div class="controls">
      <div class="seg" role="group" aria-label="Time window">
        <button data-win="15m">15m</button>
        <button data-win="1h" class="active">1h</button>
        <button data-win="6h">6h</button>
        <button data-win="24h">24h</button>
        <button data-win="all">All</button>
      </div>
      <button id="settingsBtn" title="Configure relay parameters (S)">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="3"></circle><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"></path></svg>
        <span>Settings</span>
      </button>
      <button id="restartBtn" class="btn-warn" title="Restart relay process">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><polyline points="23 4 23 10 17 10"></polyline><path d="M20.49 15a9 9 0 1 1-2.12-9.36L23 10"></path></svg>
        <span>Restart</span>
      </button>
      <button id="pauseBtn" aria-pressed="false" title="Pause / Resume live updates (P)">
        <svg id="pauseIcon" width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><rect x="6" y="4" width="4" height="16"></rect><rect x="14" y="4" width="4" height="16"></rect></svg>
        <span id="pauseText">Pause</span>
      </button>
      <button id="exportBtn" title="Download current telemetry JSON">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"></path><polyline points="7 10 12 15 17 10"></polyline><line x1="12" y1="15" x2="12" y2="3"></line></svg>
        <span>JSON</span>
      </button>
      <button id="themeBtn" title="Toggle light / dark theme (T)">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="5"></circle><line x1="12" y1="1" x2="12" y2="3"></line><line x1="12" y1="21" x2="12" y2="23"></line><line x1="4.22" y1="4.22" x2="5.64" y2="5.64"></line><line x1="18.36" y1="18.36" x2="19.78" y2="19.78"></line><line x1="1" y1="12" x2="3" y2="12"></line><line x1="21" y1="12" x2="23" y2="12"></line><line x1="4.22" y1="19.78" x2="5.64" y2="18.36"></line><line x1="18.36" y1="5.64" x2="19.78" y2="4.22"></line></svg>
        <span id="themeText">Light</span>
      </button>
    </div>
  </div>
</header>

<main class="wrap">
  <div id="configStrip" class="config-strip" aria-label="Relay configuration"></div>

  <div id="alertBanner" class="alert-banner" role="status" aria-live="polite">
    <div class="alert-left">
      <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"></path><line x1="12" y1="9" x2="12" y2="13"></line><line x1="12" y1="17" x2="12.01" y2="17"></line></svg>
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
          Live Capacity &amp; Queue
        </div>
        <span id="rtClients" class="card-meta mono">1 viewer</span>
      </div>
      <div class="gauge-wrap">
        <div class="gauge-box">
          <svg width="140" height="96" viewBox="0 0 140 96" aria-label="Requests per minute gauge">
            <path d="M 16 82 A 54 54 0 0 1 124 82" fill="none" stroke="var(--muted-bg)" stroke-width="11" stroke-linecap="round"></path>
            <path id="rpmArc" d="M 16 82 A 54 54 0 0 1 124 82" fill="none" stroke="var(--green)" stroke-width="11" stroke-linecap="round" stroke-dasharray="170" stroke-dashoffset="170"></path>
          </svg>
          <div class="gauge-val">
            <div id="rpmValue" class="gauge-big num">0</div>
            <div id="rpmCap" class="gauge-lbl mono">/ 19 RPM</div>
          </div>
        </div>
        <div class="rt-meters">
          <div class="meter-row">
            <div class="meter-top"><span>Queue Depth</span><strong id="mQueue">0</strong></div>
            <div class="bar-track"><div id="bQueue" class="bar-fill" style="width:0%;background:var(--violet)"></div></div>
          </div>
          <div class="meter-row">
            <div class="meter-top"><span>Retry Tokens</span><strong id="mTokens">30 / 30</strong></div>
            <div class="bar-track"><div id="bTokens" class="bar-fill" style="width:100%;background:var(--sky)"></div></div>
          </div>
          <div class="meter-row">
            <div class="meter-top"><span>In-Flight Turns</span><strong id="mInflight">0</strong></div>
            <div class="bar-track"><div id="bInflight" class="bar-fill" style="width:0%;background:var(--green)"></div></div>
          </div>
          <div class="meter-row">
            <div class="meter-top"><span>Models Cache</span><strong id="mCache">0 entries</strong></div>
          </div>
        </div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <div class="card-title">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"></polygon></svg>
          Active In-Flight Requests
        </div>
        <span id="activeCount" class="card-meta mono">0 active</span>
      </div>
      <div id="activeList" class="active-list">
        <div class="active-empty"><span class="radar-dot"></span><span>No active model requests — listening on localhost</span></div>
      </div>
    </div>
  </section>

  <!-- Row 2: 6 KPI Cards -->
  <section class="kpi-grid" aria-label="Key metrics">
    <div class="kpi" style="--kpi-accent: var(--green)">
      <div class="kpi-label">Success Rate</div>
      <div id="kSuccess" class="kpi-value num">—</div>
      <div id="kSuccessSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--amber)">
      <div class="kpi-label">Overload Rate</div>
      <div id="kOverload" class="kpi-value num">—</div>
      <div id="kOverloadSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--sky)">
      <div class="kpi-label">First Output (p50)</div>
      <div id="kTtfo" class="kpi-value num">—</div>
      <div id="kTtfoSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--green)">
      <div class="kpi-label">Saved by Relay</div>
      <div id="kSaved" class="kpi-value num">—</div>
      <div id="kSavedSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--rose)">
      <div class="kpi-label">429s &amp; Timeouts</div>
      <div id="kLimits" class="kpi-value num">—</div>
      <div id="kLimitsSub" class="kpi-sub"></div>
    </div>
    <div class="kpi" style="--kpi-accent: var(--violet)">
      <div class="kpi-label">Models Cache &amp; Body</div>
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
          Throughput &amp; Overload Timeline
        </div>
        <div class="chart-legend">
          <span class="leg-item"><span class="leg-swatch" style="background:var(--green)"></span>Output</span>
          <span class="leg-item"><span class="leg-swatch" style="background:var(--amber)"></span>Overload</span>
          <span class="leg-item"><span class="leg-swatch" style="background:var(--rose)"></span>429 / Timeout</span>
          <span class="leg-item"><span class="leg-line" style="background:var(--sky)"></span>Overload %</span>
        </div>
      </div>
      <div class="chart-shell" id="chartShell">
        <svg id="timelineSvg" role="img" aria-label="Throughput and overload chart"></svg>
        <div id="chartTooltip" class="tooltip"></div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <div class="card-title">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><rect x="3" y="3" width="18" height="18" rx="2"></rect><line x1="3" y1="9" x2="21" y2="9"></line><line x1="9" y1="21" x2="9" y2="9"></line></svg>
          Latency Profile &amp; Attempts
        </div>
        <span class="card-meta mono">p50 / p90</span>
      </div>
      <div class="sub-section">
        <div class="sub-title">Latency Breakdown</div>
        <div id="waterfall" class="wf-list"></div>
      </div>
      <div class="sub-section">
        <div class="sub-title">Attempts per Call</div>
        <div id="attemptFunnel" class="funnel-grid"></div>
      </div>
      <div class="sub-section">
        <div class="sub-title">First Activity Type</div>
        <div id="activityPills" class="pill-row"></div>
      </div>
    </div>
  </section>

  <!-- Row 4: Live Feed -->
  <section class="card">
    <div class="tabs-bar">
      <div class="tab-btns" role="tablist">
        <button role="tab" data-tab="requests" class="active">Model Requests <span id="tabReqCount" class="mono dim">0</span></button>
        <button role="tab" data-tab="attempts">Attempts <span id="tabAttCount" class="mono dim">0</span></button>
        <button role="tab" data-tab="logs">Live Log <span id="tabLogCount" class="mono dim">0</span></button>
      </div>
      <div class="filter-bar">
        <div id="reqFilters" class="seg">
          <button data-flt="all" class="active">All</button>
          <button data-flt="retried">Retried</button>
          <button data-flt="errors">Errors / 429</button>
          <button data-flt="models">GET /models</button>
        </div>
        <label id="autoScrollWrap" class="hidden" style="display:inline-flex;align-items:center;gap:5px;font-size:12px;color:var(--text-sec);cursor:pointer;">
          <input id="autoScroll" type="checkbox" checked> Auto-scroll
        </label>
        <input id="searchBox" class="search-input" type="search" placeholder="Filter ID, model, error... (/)">
      </div>
    </div>

    <div id="panelRequests" class="table-wrap">
      <table>
        <colgroup>
          <col style="width:78px">
          <col style="width:82px">
          <col style="width:136px">
          <col style="width:128px">
          <col style="width:118px">
          <col style="width:94px">
          <col style="width:74px">
          <col style="width:88px">
          <col style="width:78px">
          <col style="width:80px">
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
            <th class="right">Payload</th>
            <th>Details</th>
          </tr>
        </thead>
        <tbody id="reqTbody"></tbody>
      </table>
    </div>

    <div id="panelAttempts" class="table-wrap hidden">
      <table>
        <colgroup>
          <col style="width:78px">
          <col style="width:62px">
          <col style="width:82px">
          <col style="width:38px">
          <col style="width:124px">
          <col style="width:106px">
          <col style="width:54px">
          <col style="width:74px">
          <col style="width:74px">
          <col style="width:74px">
          <col style="width:64px">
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
            <th class="right">Elapsed</th>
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
      <h2 id="settingsTitle">Relay Settings</h2>
      <div class="dim" style="font-size:11px;">Saved to <span class="mono">relay.config.json</span> · Applies live or with restart</div>
    </div>
    <button id="closeSettingsBtn" aria-label="Close settings">
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><line x1="18" y1="6" x2="6" y2="18"></line><line x1="6" y1="6" x2="18" y2="18"></line></svg>
    </button>
  </div>
  <div class="drawer-body">
    <div class="form-sec">
      <div class="form-sec-title">Traffic &amp; Concurrency</div>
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
      <div class="form-sec-title">Routing &amp; Proxy</div>
      <div class="field full">
        <label for="cfgProxy">Upstream Proxy URL <span id="cfgProxyHint">empty = direct</span></label>
        <input id="cfgProxy" type="text" placeholder="http://127.0.0.1:8080 (leave empty for direct)" autocomplete="off">
        <div class="quick-row">
          <button type="button" id="qProxyDirect">Direct (no proxy)</button>
          <button type="button" id="qProxyLocal">http://127.0.0.1:8080</button>
        </div>
      </div>
    </div>

    <div class="form-sec">
      <div class="form-sec-title">Timeouts &amp; Retry Budget</div>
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
          <label for="cfgModelsTtl">Models Cache TTL (s) <span>0..3600</span></label>
          <input id="cfgModelsTtl" type="number" min="0" max="3600">
        </div>
      </div>
    </div>

    <div class="form-sec">
      <div class="form-sec-title">Experiments &amp; Behavior</div>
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
      <button type="button" id="resetCfgBtn">Reset Defaults</button>
      <div class="foot-right">
        <button type="button" id="applyLiveBtn" class="btn-primary">Apply Live</button>
        <button type="button" id="saveRestartBtn" class="btn-warn">Save &amp; Restart</button>
      </div>
    </div>
  </div>
</aside>

<!-- Restart Confirmation Modal -->
<div id="restartModal" class="modal" role="dialog" aria-modal="true" aria-labelledby="restartTitle">
  <h3 id="restartTitle">Restart Relay Process?</h3>
  <p id="restartDesc">Current PID will exit so the supervisor (<span class="mono">relay-hidden.vbs</span>) respawns a clean instance in ~3 seconds.</p>
  <div id="restartWarn" class="modal-warn hidden"></div>
  <div class="modal-foot">
    <button type="button" id="cancelRestartBtn">Cancel</button>
    <button type="button" id="confirmRestartBtn" class="btn-danger">Restart Now</button>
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
    keys: {},
  };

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
  function applyTheme(t) {
    document.documentElement.setAttribute('data-theme', t);
    $('themeText').textContent = t === 'dark' ? 'Light' : 'Dark';
    localStorage.setItem('relay_ui_theme', t);
  }
  $('themeBtn').addEventListener('click', () => {
    applyTheme(document.documentElement.getAttribute('data-theme') === 'dark' ? 'light' : 'dark');
  });

  function setConnStatus(mode, label) {
    $('livePill').className = 'live-pill ' + mode;
    $('liveLabel').textContent = label;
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
          showToast('Relay restarted cleanly (PID ' + oldPid + ' → ' + snap.config.pid + ')', 'ok', 4200);
        }
        state.clockOffset = snap.now - Date.now();
        state.snap = snap;
        if (Array.isArray(snap.recentLogs) && !state.logs.length) state.logs = snap.recentLogs;
        else if (Array.isArray(snap.recentLogs) && snap.recentLogs.length) {
          const lastTs = state.logs.length ? state.logs[state.logs.length - 1].ts : 0;
          if (snap.recentLogs[snap.recentLogs.length - 1].ts > lastTs) state.logs = snap.recentLogs;
        }
        setConnStatus('live', 'LIVE');
        $('updatedAt').textContent = 'Updated ' + fmtTime(snap.now);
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
    $('pauseText').textContent = state.paused ? 'Resume' : 'Pause';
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

  // Settings Drawer
  function setParallelUi(n) {
    state.selectedParallel = n;
    document.querySelectorAll('[data-par]').forEach((b) => b.classList.toggle('active', Number(b.dataset.par) === n));
    $('cfgHedgeDelay').disabled = n <= 1;
  }
  document.querySelectorAll('[data-par]').forEach((b) => {
    b.addEventListener('click', () => setParallelUi(Number(b.dataset.par)));
  });

  function populateSettingsForm(cfg) {
    if (!cfg) return;
    setParallelUi(cfg.parallel || 1);
    $('cfgHedgeDelay').value = cfg.hedgeDelay ?? 0;
    $('cfgMaxRpm').value = cfg.maxRpm ?? 19;
    $('cfgRetryBurst').value = cfg.retryBurst ?? 30;
    $('cfgHeadersTimeout').value = cfg.headersTimeout ?? 15;
    $('cfgAttemptTimeout').value = cfg.attemptTimeout ?? 30;
    $('cfgHold').value = cfg.hold ?? 180;
    $('cfgMax').value = cfg.max ?? 15;
    $('cfgIdle').value = cfg.idle ?? 300;
    $('cfgModelsTtl').value = cfg.modelsTtl ?? 180;
    $('cfgGzipPost').checked = Boolean(cfg.gzipPost);
    $('cfgSuppressEtag').checked = Boolean(cfg.suppressModelsEtag);
    $('cfgRespectAfter').checked = Boolean(cfg.respectRetryAfter);
    $('cfgRotate').checked = Boolean(cfg.rotate);
    $('cfgRotateEvery').value = cfg.rotateEvery ?? 3;
    $('cfgRotateEvery').disabled = !cfg.rotate;
    $('cfgProxy').value = cfg.proxy || '';
    $('cfgProxyHint').textContent = cfg.hasProxyAuth ? 'credentials masked (edit to replace)' : 'empty = direct';
    state.proxyDirty = false;
    $('cfgError').classList.remove('show');
  }

  $('cfgProxy').addEventListener('input', () => { state.proxyDirty = true; });
  $('cfgRotate').addEventListener('change', (e) => { $('cfgRotateEvery').disabled = !e.target.checked; });
  $('qProxyDirect').addEventListener('click', () => { $('cfgProxy').value = ''; state.proxyDirty = true; });
  $('qProxyLocal').addEventListener('click', () => { $('cfgProxy').value = 'http://127.0.0.1:8080'; state.proxyDirty = true; });

  function readSettingsPayload() {
    return {
      parallel: state.selectedParallel,
      hedgeDelay: Number($('cfgHedgeDelay').value),
      maxRpm: Number($('cfgMaxRpm').value),
      retryBurst: Number($('cfgRetryBurst').value),
      headersTimeout: Number($('cfgHeadersTimeout').value),
      attemptTimeout: Number($('cfgAttemptTimeout').value),
      hold: Number($('cfgHold').value),
      max: Number($('cfgMax').value),
      idle: Number($('cfgIdle').value),
      modelsTtl: Number($('cfgModelsTtl').value),
      gzipPost: $('cfgGzipPost').checked,
      suppressModelsEtag: $('cfgSuppressEtag').checked,
      respectRetryAfter: $('cfgRespectAfter').checked,
      rotate: $('cfgRotate').checked,
      rotateEvery: Number($('cfgRotateEvery').value),
      proxy: state.proxyDirty ? $('cfgProxy').value.trim() : '__KEEP__',
    };
  }

  function openSettings() {
    closeModals();
    populateSettingsForm(state.snap?.config);
    state.drawerOpen = true;
    $('scrim').classList.add('open');
    $('settingsDrawer').classList.add('open');
  }
  function openRestartModal() {
    closeModals();
    const pid = state.snap?.config?.pid ?? '—';
    const act = state.snap?.active?.length ?? 0;
    $('restartDesc').innerHTML = 'Current process (<span class="mono">PID ' + esc(pid) + '</span>) will exit so the supervisor respawns a fresh instance in ~3 seconds.';
    const warn = $('restartWarn');
    if (act > 0) {
      warn.textContent = act + (act === 1 ? ' active request is' : ' active requests are') + ' currently in flight and will be interrupted.';
      warn.classList.remove('hidden');
    } else {
      warn.classList.add('hidden');
    }
    state.modalOpen = true;
    $('scrim').classList.add('open');
    $('restartModal').classList.add('open');
  }
  function closeModals() {
    state.drawerOpen = false;
    state.modalOpen = false;
    $('scrim').classList.remove('open');
    $('settingsDrawer').classList.remove('open');
    $('restartModal').classList.remove('open');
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
      $('cfgError').textContent = (data.errors || ['Failed to save settings']).join('; ');
      $('cfgError').classList.add('show');
      return;
    }
    if (andRestart) {
      closeModals();
      await triggerRestart();
    } else {
      closeModals();
      showToast('Settings applied live & saved to relay.config.json', 'ok');
    }
  }

  async function triggerRestart() {
    const oldPid = state.snap?.config?.pid;
    state.restartingFromPid = oldPid || -1;
    setConnStatus('offline', 'RESTARTING');
    showToast('Restarting relay (PID ' + (oldPid || '?') + ')… waiting for respawn', 'warn', 6000);
    try {
      const { data } = await postUi('/_relay/restart', {});
      if (!data.ok) {
        state.restartingFromPid = null;
        showToast('Restart failed: ' + (data.errors || ['error']).join('; '), 'err');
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
      showToast('Reset to CLI / supervisor defaults', 'ok');
    } else {
      showToast('Reset failed', 'err');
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
    if (state.drawerOpen || state.modalOpen) return;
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
    const cdEnd = state.snap.runtime.routeUntil || 0;
    if (cdEnd > now) $('alertRight').textContent = ((cdEnd - now) / 1000).toFixed(1) + 's remaining';
  }, 200);

  function renderAll() {
    const s = state.snap;
    if (!s) return;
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
    const key = [c.pid, c.port, c.proxy, c.parallel, c.maxRpm, c.headersTimeout, c.attemptTimeout, c.hold, c.gzipPost, c.suppressModelsEtag, c.modelsTtl, c.hasSavedConfig, upStr].join('|');
    if (state.keys.cfg === key) return;
    state.keys.cfg = key;
    const chips = [
      ['PID', c.pid],
      ['Port', '127.0.0.1:' + c.port],
      ['Route', c.proxy ? c.proxy : 'direct'],
      ['Parallel', c.parallel],
      ['Max RPM', c.maxRpm || 'off'],
      ['Timeouts', c.headersTimeout + 's / ' + c.attemptTimeout + 's / ' + c.hold + 's'],
      ['Gzip', c.gzipPost ? 'on' : 'off'],
      ['ETag', c.suppressModelsEtag ? 'suppressed' : 'fwd'],
      ['Models TTL', c.modelsTtl ? c.modelsTtl + 's' : 'off'],
      ['Uptime', upStr],
    ];
    let html = chips.map(([k, v]) => '<span class="cfg-chip">' + esc(k) + ' <strong>' + esc(v) + '</strong></span>').join('');
    if (c.hasSavedConfig) html += '<span class="cfg-chip saved">custom config</span>';
    $('configStrip').innerHTML = html;
  }

  function renderAlerts(s) {
    const rt = s.runtime;
    const banner = $('alertBanner');
    if (rt.proxyCooldownMs > 0) {
      banner.className = 'alert-banner show';
      $('alertText').textContent = 'Proxy circuit breaker active (' + (rt.proxyFailureKey || 'proxy_error') + ')';
      $('alertRight').textContent = (rt.proxyCooldownMs / 1000).toFixed(1) + 's remaining';
    } else if (rt.routeCooldownMs > 0) {
      banner.className = 'alert-banner show warn';
      $('alertText').textContent = 'Route rate-limit cooldown active (HTTP 429 route_rate_limit_exceeded)';
      $('alertRight').textContent = (rt.routeCooldownMs / 1000).toFixed(1) + 's remaining';
    } else {
      banner.className = 'alert-banner';
    }
  }

  function renderOps(s) {
    const rt = s.runtime;
    const maxRpm = rt.rpmMax || 19;
    const ratio = maxRpm ? Math.min(1, rt.rpmUsed / maxRpm) : 0;
    const arc = $('rpmArc');
    arc.style.strokeDashoffset = String(Math.round(170 * (1 - ratio)));
    arc.style.stroke = ratio >= 0.92 ? 'var(--rose)' : ratio >= 0.72 ? 'var(--amber)' : 'var(--green)';
    $('rpmValue').textContent = rt.rpmUsed;
    $('rpmCap').textContent = '/ ' + (rt.rpmMax || '∞') + ' RPM';
    $('rtClients').textContent = rt.sseClients + (rt.sseClients === 1 ? ' viewer' : ' viewers');

    $('mQueue').textContent = String(rt.queuePending);
    $('bQueue').style.width = Math.min(100, rt.queuePending * 20) + '%';

    const tokPct = rt.retryBurst ? Math.round((100 * rt.retryTokens) / rt.retryBurst) : 100;
    $('mTokens').textContent = Math.floor(rt.retryTokens) + ' / ' + rt.retryBurst;
    $('bTokens').style.width = tokPct + '%';
    $('bTokens').style.background = tokPct < 25 ? 'var(--rose)' : tokPct < 55 ? 'var(--amber)' : 'var(--sky)';

    const actCount = s.active.length;
    $('mInflight').textContent = String(actCount);
    $('bInflight').style.width = Math.min(100, actCount * 25) + '%';
    $('mCache').textContent = rt.modelsCacheEntries + (rt.modelsCacheEntries === 1 ? ' entry' : ' entries');
    $('activeCount').textContent = actCount + ' active';

    // Only rebuild active list DOM when structure/stages change (elapsed ticks via 200ms text update)
    const actKey = s.active.map((a) => [a.id, a.stage, a.attempt, a.refused, a.activity, a.last_reason, a.model, a.req_bytes].join(':')).join('|') || 'EMPTY_' + s.config.port;
    if (state.keys.active === actKey) return;
    state.keys.active = actKey;

    const list = $('activeList');
    if (!actCount) {
      list.innerHTML = '<div class="active-empty"><span class="radar-dot"></span><span>No active requests — listening on 127.0.0.1:' + esc(s.config.port) + '</span></div>';
      return;
    }
    const now = s.now;
    const stageMeta = {
      queued: ['Queued', 'b-violet'],
      connecting: ['Headers', 'b-sky'],
      waiting_output: ['Waiting SSE', 'b-sky'],
      streaming: ['Streaming', 'b-green'],
      retrying: ['Retrying', 'b-amber'],
      cooldown: ['Cooldown', 'b-rose'],
      starting: ['Starting', 'b-muted'],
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
    $('kSuccessSub').innerHTML =
      '<span>1st <strong class="num">' + k.firstTry + '</strong> (' + (k.firstTryRate != null ? k.firstTryRate + '%' : '—') + ')</span>' +
      '<span>Fail <strong class="num">' + k.failed + '</strong></span>' +
      '<span>Gone <strong class="num">' + k.clientGone + '</strong></span>';

    $('kOverload').textContent = k.overloadRate != null ? k.overloadRate.toFixed(1) + '%' : '—';
    $('kOverload').style.color = k.overloadRate == null ? 'var(--text)' : k.overloadRate >= 45 ? 'var(--rose)' : k.overloadRate >= 20 ? 'var(--amber)' : 'var(--green)';
    $('kOverloadSub').innerHTML =
      '<span><strong class="num">' + k.overloadCount + '/' + k.knownAttempts + '</strong> att</span>' +
      '<span><strong class="num">' + (k.attemptsPerCall ?? '—') + '</strong>/call</span>' +
      (k.attempt2OverloadPct != null ? '<span>#2 <strong class="num">' + k.attempt2OverloadPct + '%</strong></span>' : '');

    $('kTtfo').textContent = fmtMs(k.ttfo.p50);
    $('kTtfoSub').innerHTML =
      '<span>p90 <strong class="num">' + fmtMs(k.ttfo.p90) + '</strong></span>' +
      '<span>hdr <strong class="num">' + fmtMs(k.headersMs.p50) + '</strong></span>' +
      '<span>srv <strong class="num">' + fmtMs(k.afterHeadersMs.p50) + '</strong></span>';

    $('kSaved').textContent = String(k.saved);
    $('kSavedSub').innerHTML =
      '<span>of <strong class="num">' + k.retried + '</strong> retried</span>' +
      (k.savedWaitSec > 0 ? '<span>~<strong class="num">' + fmtDur(k.savedWaitSec) + '</strong> saved</span>' : '<span>' + k.modelCalls + ' calls</span>');

    $('kLimits').textContent = k.route429Count + ' / ' + k.timeoutsTotal;
    $('kLimits').style.color = (k.route429Count > 5 || k.timeoutsTotal > 3) ? 'var(--rose)' : (k.route429Count > 0 || k.timeoutsTotal > 0) ? 'var(--amber)' : 'var(--green)';
    $('kLimitsSub').innerHTML =
      '<span>q90 <strong class="num">' + fmtMs(k.queueMs.p90) + '</strong></span>' +
      (k.routeWaitMs ? '<span>wait <strong class="num">' + fmtMs(k.routeWaitMs) + '</strong></span>' : '<span>no route stalls</span>');

    const mTotal = k.models.total;
    const hitPct = mTotal ? Math.round((100 * k.models.hit) / mTotal) : null;
    $('kModels').textContent = hitPct != null ? hitPct + '% hit' : fmtBytes(k.reqBytes.p50);
    const topReason = Object.entries(k.models.reasons || {}).sort((a, b) => b[1] - a[1])[0];
    $('kModelsSub').innerHTML =
      '<span>/models <strong class="num">' + k.models.hit + '/' + mTotal + '</strong></span>' +
      '<span>POST <strong class="num">' + fmtBytes(k.reqBytes.p50) + '</strong></span>' +
      (k.gzip ? '<span>gzip <strong class="num">' + k.gzip.ratio + '%</strong></span>' : (topReason ? '<span class="dim">' + esc(topReason[0]) + '</span>' : ''));
  }

  function renderTimeline(s) {
    const svg = $('timelineSvg');
    const shell = $('chartShell');
    const series = s.series || [];
    const W = Math.max(400, shell.clientWidth || 720);
    const chartKey = W + '|' + s.bucketMs + '|' + s.config.maxRpm + '|' + JSON.stringify(series);
    if (state.keys.chart === chartKey) return;
    state.keys.chart = chartKey;

    const H = 284;
    const pad = { top: 16, right: 42, bottom: 26, left: 36 };
    const cw = W - pad.left - pad.right;
    const ch = H - pad.top - pad.bottom;

    const maxBar = Math.max(
      s.bucketMs === 60_000 && s.config.maxRpm ? s.config.maxRpm + 2 : 5,
      ...series.map((b) => b.total),
      4
    );

    const n = series.length || 1;
    const step = cw / n;
    const barW = Math.max(3, Math.min(18, step * 0.68));
    const yBar = (v) => pad.top + ch - (v / maxBar) * ch;
    const yPct = (p) => pad.top + ch - (p / 100) * ch;

    const out = [];
    for (let i = 0; i <= 4; i++) {
      const v = Math.round((maxBar / 4) * i);
      const y = yBar(v);
      out.push('<line x1="' + pad.left + '" y1="' + y + '" x2="' + (W - pad.right) + '" y2="' + y + '" stroke="var(--border)" stroke-dasharray="' + (i === 0 ? '' : '2,3') + '"/>');
      out.push('<text x="' + (pad.left - 7) + '" y="' + (y + 3.5) + '" text-anchor="end" fill="var(--text-dim)" font-size="10" font-family="var(--mono)">' + v + '</text>');
    }
    for (const p of [0, 50, 100]) {
      const y = yPct(p);
      out.push('<text x="' + (W - pad.right + 6) + '" y="' + (y + 3.5) + '" text-anchor="start" fill="var(--text-dim)" font-size="10" font-family="var(--mono)">' + p + '%</text>');
    }
    if (s.bucketMs === 60_000 && s.config.maxRpm > 0 && s.config.maxRpm <= maxBar) {
      const yr = yBar(s.config.maxRpm);
      out.push('<line x1="' + pad.left + '" y1="' + yr + '" x2="' + (W - pad.right) + '" y2="' + yr + '" stroke="var(--rose)" stroke-opacity="0.55" stroke-dasharray="4,4"/>');
      out.push('<text x="' + (W - pad.right - 4) + '" y="' + (yr - 4) + '" text-anchor="end" fill="var(--rose)" font-size="10" font-family="var(--mono)">cap ' + s.config.maxRpm + '/m</text>');
    }

    const pts = [];
    const labelEvery = Math.max(1, Math.ceil(n / 8));
    series.forEach((b, i) => {
      const cx = pad.left + step * i + step / 2;
      const x = cx - barW / 2;
      let acc = 0;
      const segs = [
        [b.output, 'var(--green)'],
        [b.overload, 'var(--amber)'],
        [b.rate429 + b.timeout, 'var(--rose)'],
      ];
      for (const [val, color] of segs) {
        if (!val) continue;
        const yTop = yBar(acc + val);
        const yBot = yBar(acc);
        const h = Math.max(1, yBot - yTop);
        out.push('<rect x="' + x.toFixed(1) + '" y="' + yTop.toFixed(1) + '" width="' + barW.toFixed(1) + '" height="' + h.toFixed(1) + '" rx="1.5" fill="' + color + '" fill-opacity="0.88"/>');
        acc += val;
      }
      if (b.overloadPct != null) pts.push([cx, yPct(b.overloadPct)]);
      const isLast = i === n - 1;
      const tooClose = !isLast && (n - 1 - i) < Math.max(2, Math.floor(labelEvery * 0.6));
      if ((i % labelEvery === 0 && !tooClose) || isLast) {
        out.push('<text x="' + cx.toFixed(1) + '" y="' + (H - 7) + '" text-anchor="middle" fill="var(--text-dim)" font-size="10" font-family="var(--mono)">' + fmtHm(b.ts) + '</text>');
      }
      out.push('<rect class="bar-hit" data-idx="' + i + '" x="' + (pad.left + step * i).toFixed(1) + '" y="' + pad.top + '" width="' + step.toFixed(1) + '" height="' + ch + '" fill="transparent" style="cursor:crosshair"/>');
    });

    if (pts.length >= 2) {
      const d = pts.map(([x, y], i) => (i === 0 ? 'M' : 'L') + x.toFixed(1) + ',' + y.toFixed(1)).join(' ');
      out.push('<path d="' + d + '" fill="none" stroke="var(--sky)" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" style="pointer-events:none"/>');
      for (const [x, y] of pts) {
        out.push('<circle cx="' + x.toFixed(1) + '" cy="' + y.toFixed(1) + '" r="2.3" fill="var(--sky)" style="pointer-events:none"/>');
      }
    }

    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    svg.innerHTML = out.join('');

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
          '<div class="tt-row"><span>Output</span><strong style="color:var(--green)">' + b.output + '</strong></div>' +
          '<div class="tt-row"><span>Overload</span><strong style="color:var(--amber)">' + b.overload + '</strong></div>' +
          '<div class="tt-row"><span>429 / Timeout</span><strong style="color:var(--rose)">' + b.rate429 + ' / ' + b.timeout + '</strong></div>' +
          '<div class="tt-row"><span>Overload %</span><strong style="color:var(--sky)">' + (b.overloadPct != null ? b.overloadPct + '%' : '—') + '</strong></div>' +
          '<div class="tt-row"><span>TTFO p50</span><strong>' + fmtMs(b.ttfoP50) + '</strong></div>';
        const left = pad.left + step * idx + step / 2;
        tt.style.left = (left > W * 0.62 ? Math.max(8, left - 185) : Math.min(W - 180, left + 12)) + 'px';
        tt.style.top = '14px';
        tt.classList.add('show');
      });
      hit.addEventListener('mouseleave', () => {
        hit.setAttribute('fill', 'transparent');
        tt.classList.remove('show');
      });
    });
  }

  function renderAnalytics(s) {
    const k = s.kpi;
    const key = JSON.stringify([k.queueMs, k.headersMs, k.afterHeadersMs, k.streamMs, s.attemptBreakdown, k.activities]);
    if (state.keys.ana === key) return;
    state.keys.ana = key;

    const stages = [
      ['Queue Wait', k.queueMs.p50, k.queueMs.p90, 'var(--violet)'],
      ['HTTP Headers', k.headersMs.p50, k.headersMs.p90, 'var(--sky)'],
      ['Server Decision', k.afterHeadersMs.p50, k.afterHeadersMs.p90, 'var(--amber)'],
      ['Stream Output', k.streamMs.p50, k.streamMs.p90, 'var(--green)'],
    ];
    const maxLat = Math.max(1000, ...stages.map((x) => x[2] || x[1] || 0));
    $('waterfall').innerHTML = stages.map(([lbl, p50, p90, col]) => {
      const w50 = p50 ? Math.min(100, (100 * p50) / maxLat) : 0;
      const w90 = p90 ? Math.min(100, (100 * p90) / maxLat) : 0;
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
    const maxC = Math.max(1, ...ab.map((x) => x.count));
    $('attemptFunnel').innerHTML = ab.map((g) => {
      const w = g.count ? Math.max(2, (100 * g.count) / maxC) : 0;
      const col = g.label === '1' ? 'var(--green)' : g.label === '2' ? 'var(--sky)' : g.label === '3' ? 'var(--amber)' : 'var(--rose)';
      return '<div class="funnel-row">' +
        '<span class="mono muted">Try ' + esc(g.label) + '</span>' +
        '<div class="bar-track" style="height:7px"><div class="bar-fill" style="width:' + w.toFixed(1) + '%;background:' + col + '"></div></div>' +
        '<span class="mono right">' + (g.count ? g.ok + '/' + g.count : '0/0') + ' <span class="dim">· ' + fmtMs(g.ttfoP50) + '</span></span>' +
      '</div>';
    }).join('');

    const acts = Object.entries(k.activities || {}).sort((a, b) => b[1] - a[1]);
    $('activityPills').innerHTML = acts.length
      ? acts.slice(0, 5).map(([name, cnt]) => '<span class="mini-pill">' + esc(name) + ' <strong>' + cnt + '</strong></span>').join('')
      : '<span class="dim">No activity data yet.</span>';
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
    const key = state.filter + '|' + q + '|' + state.expandedId + '|' + all.length + '|' + topId;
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
    if (!rows.length) {
      tb.innerHTML = '<tr><td colspan="11" class="dim" style="text-align:center;padding:24px">No matching requests in this window.</td></tr>';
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
      let html = '<tr class="clickable" data-rid="' + esc(r.request_id) + '">' +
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
        '<td class="muted" title="' + esc(detailParts.join(' · ')) + '">' + esc(detailParts.join(' · ') || '—') + '</td>' +
      '</tr>';
      if (expanded) {
        const clean = { ...r }; delete clean._ts;
        html += '<tr class="detail-row"><td colspan="11">' +
          '<div class="detail-head"><strong class="mono">Request Telemetry · ' + esc(r.request_id) + '</strong>' +
          '<button class="copy-json-btn" data-copy="' + esc(r.request_id) + '">Copy JSON</button></div>' +
          '<pre class="detail-pre">' + esc(JSON.stringify(clean, null, 2)) + '</pre>' +
        '</td></tr>';
      }
      return html;
    }).join('');

    tb.querySelectorAll('tr.clickable').forEach((tr) => {
      tr.addEventListener('click', () => {
        const id = tr.dataset.rid;
        state.expandedId = state.expandedId === id ? null : id;
        state.keys.req = null;
        renderRequests();
      });
    });
    tb.querySelectorAll('.copy-json-btn').forEach((btn) => {
      btn.addEventListener('click', (e) => {
        e.stopPropagation();
        const found = (state.snap?.recentRequests || []).find((x) => x.request_id === btn.dataset.copy);
        if (found) navigator.clipboard?.writeText(JSON.stringify(found, null, 2));
        btn.textContent = 'Copied';
        setTimeout(() => { btn.textContent = 'Copy JSON'; }, 1200);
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
      tb.innerHTML = '<tr><td colspan="12" class="dim" style="text-align:center;padding:24px">No attempts recorded in this window.</td></tr>';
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
