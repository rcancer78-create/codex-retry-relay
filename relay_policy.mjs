import { createHash } from 'node:crypto';

// One dispatcher per upstream. Tokens are charged only when a request actually
// leaves the queue. Two fresh turns may go ahead of the oldest retry.
export class ModelQueue {
  pending = [];
  starts = [];
  priority = 0;
  lastDeep = false;
  lastOwner = null;
  retryUntil = 0;
  regularSinceDeep = 2;
  until = 0;
  resume = 0;
  constructor(rpm, { windowMs = 60000, spacing = 150 } = {}) {
    this.rpm = rpm;
    this.windowMs = windowMs;
    this.spacing = spacing;
  }
  cooldown(until) {
    this.until = Math.max(this.until, until);
    this.pump();
  }
  enqueue({ first, owner = null, deep = () => false, signal, deadline, dispatch, observe }) {
    if (signal.aborted) return Promise.resolve('cancelled');
    return new Promise(resolve => {
      const job = { first, owner, deep, deadline, dispatch, observe, start: Date.now(), routeMs: 0 };
      const cancel = () => this.pump();
      job.signal = signal;
      job.finish = result => {
        signal.removeEventListener('abort', cancel);
        observe(Date.now() - job.start, job.routeMs);
        resolve(result);
      };
      signal.addEventListener('abort', cancel, { once: true });
      this.pending.push(job);
      this.pump();
    });
  }
  trim(now) {
    while (this.starts.length && this.starts[0] <= now - this.windowMs) this.starts.shift();
  }
  // Send an optional copy only into spare room: never wait, never overtake
  // queued work, and stay out of cooldowns and fast-overload waves.
  trySpare(limit, dispatch) {
    const now = Date.now();
    this.trim(now);
    const room = this.rpm ? Math.min(limit, this.rpm) : limit;
    if (this.pending.length || this.starts.length >= room ||
        now < Math.max(this.until, this.resume, this.retryUntil) || !dispatch()) return false;
    this.starts.push(Date.now());
    return true;
  }
  pump() {
    clearTimeout(this.timer);
    const now = Date.now();
    this.trim(now);
    const gate = Math.max(this.until, this.resume);
    this.pending = this.pending.filter(job => {
      if (job.waitFrom != null) job.routeMs += Math.max(0, Math.min(job.waitTo, now) - job.waitFrom);
      job.waitFrom = now;
      job.waitTo = gate;
      if (job.signal.aborted) job.finish('cancelled');
      else if (now >= job.deadline) job.finish('hold');
      else if (this.until >= job.deadline) job.finish('route');
      else return true;
      return false;
    });
    while (this.pending.length) {
      const rpmAt = this.rpm && this.starts.length >= this.rpm ? this.starts[0] + this.windowMs : 0;
      const ready = Math.max(this.until, this.resume, rpmAt);
      if (now < ready) {
        const wake = this.pending.reduce((time, j) => Math.min(time, j.deadline), ready);
        this.timer = setTimeout(() => this.pump(), Math.min(2147483647, wake - now));
        return;
      }
      // A fast-overload wave delays only retries, for at most 1.5 s per job.
      const eligible = j => j.first() || now >= Math.min(this.retryUntil, j.start + 1500);
      if (!this.pending.some(eligible)) {
        const wake = this.pending.reduce((at,j) => Math.min(at, j.start + 1500, j.deadline), this.retryUntil);
        this.timer = setTimeout(() => this.pump(), wake - now);
        return;
      }
      // Alternate third-or-later attempts with regular traffic when both wait.
      // Preserve the fresh/second-attempt fairness counter across deep retries.
      // A single long-running turn gets one in three contested slots.
      // Rotate owners when several turns have reached their third attempt.
      const pick = predicate => this.pending.findIndex(j => eligible(j) && predicate(j));
      let index = pick(j => j.deep() && (j.owner == null || j.owner !== this.lastOwner));
      if (this.lastDeep && pick(j => !j.deep()) >= 0) index = -1;
      if (index < 0 && this.regularSinceDeep >= 2) index = pick(j => j.deep());
      if (index < 0) index = pick(j => !j.deep() && j.first() === (this.priority < 2));
      if (index < 0) index = pick(j => !j.deep());
      const [job] = this.pending.splice(index < 0 ? this.pending.findIndex(eligible) : index, 1);
      const fresh = job.first(), deep = job.deep();
      if (!job.dispatch()) { job.finish('skip'); continue; }
      this.starts.push(Date.now());
      this.lastDeep = deep;
      if (deep) this.lastOwner = job.owner;
      this.regularSinceDeep = deep ? 0 : Math.min(2, this.regularSinceDeep + 1);
      if (!deep) this.priority = fresh ? Math.min(2, this.priority + 1) : 0;
      // Include newcomers while the previous cooldown queue is draining.
      if (job.routeMs || this.resume > now || (this.until && job.start < this.until)) {
        this.resume = Date.now() + this.spacing;
      }
      job.finish('sent');
    }
  }
}

const transientHeaders = new Set(['traceparent', 'tracestate', 'x-request-id', 'x-client-request-id']);
const bypass = /(?:^|,)\s*(?:no-store|no-cache|private|max-age\s*=\s*0\b)/i;
export function modelsKey(req, headers, summary = {}) {
  if (req.method !== 'GET' || req.url.split('?')[0] !== '/models') return null;
  const reasons = [];
  if (bypass.test(headers['cache-control'] || '')) reasons.push('request_cache_control');
  if (headers.pragma) reasons.push('request_pragma');
  if (headers.range) reasons.push('request_range');
  if (Object.keys(headers).some(k => k.startsWith('if-'))) reasons.push('conditional');
  if (reasons.length) {
    summary.models_cache = 'bypass';
    summary.cache_reasons = reasons;
    return null;
  }
  // Include the entire query, credentials, account, version and representation.
  // Only the digest is retained; never print it.
  const keys = Object.keys(headers).filter(k => !transientHeaders.has(k)).sort();
  return createHash('sha256').update(JSON.stringify([req.url, keys.map(k => [k, headers[k]])])).digest('hex');
}

export class ModelsCache {
  entries = new Map();
  inflight = new Map();
  constructor(seconds) { this.ttl = seconds * 1000; }
  get(key, summary = {}) {
    const item = this.entries.get(key);
    if (item && item.until > Date.now()) return item;
    summary.cache_lookup = item ? 'expired' : 'not_found';
    this.entries.delete(key);
    return null;
  }
  // The owner streams immediately. Followers wait only for a complete, reusable
  // representation. A cancelled or uncacheable owner releases all followers.
  begin(key, res) {
    let release;
    const promise = new Promise(resolve => { release = resolve; });
    this.inflight.set(key, promise);
    const finish = item => {
      if (this.inflight.get(key) !== promise) return;
      this.inflight.delete(key);
      const reusable = this.ttl > 0 ? item : null;
      if (reusable) {
        if (this.entries.size >= 8) this.entries.delete(this.entries.keys().next().value);
        this.entries.set(key, reusable);
      }
      release(reusable);
    };
    res.once('close', () => finish(null));
    return finish;
  }
  capture(r, finish, summary = {}) {
    if (!finish) return;
    const h = r.headers;
    const cc = h.get('cache-control') || '';
    const vary = (h.get('vary') || '').toLowerCase().split(',').map(x => x.trim());
    // Only fixed labels enter logs. Never record values of cookies or cache keys.
    const reject = (...reasons) => {
      summary.cache_reasons = reasons;
      finish(null);
    };
    const reasons = [];
    if (r.status !== 200) reasons.push('http_status');
    if (bypass.test(cc)) {
      for (const part of cc.toLowerCase().split(',')) {
        const match = part.trim().match(/^(no-store|no-cache|private|max-age\s*=\s*0\b)/);
        if (match) reasons.push(match[1].replace(/\s/g, ''));
      }
    }
    if (h.has('set-cookie')) reasons.push('set-cookie');
    if (h.has('content-range')) reasons.push('content-range');
    if (h.has('pragma')) reasons.push('pragma');
    if (vary.some(k => k === '*' || transientHeaders.has(k))) reasons.push('vary');
    if (!/^application\/json\b/i.test(h.get('content-type') || '')) reasons.push('not_json');
    if (reasons.length) return reject(...new Set(reasons));
    const now = Date.now();
    const rawAge = Number(h.get('age'));
    const age = Math.max(Number.isFinite(rawAge) && rawAge > 0 ? rawAge * 1000 : 0, now - (Date.parse(h.get('date')) || now), 0);
    const max = cc.match(/(?:^|,)\s*max-age\s*=\s*"?(\d+)/i);
    let ttl = this.ttl;
    if (max) ttl = Math.min(ttl, Number(max[1]) * 1000 - age);
    else if (h.has('expires')) ttl = Math.min(ttl, Date.parse(h.get('expires')) - now);
    if (!(ttl > 0)) return reject('stale');
    const headers = new Headers(h);
    for (const k of ['x-request-id','x-oai-request-id','cf-ray','server-timing','traceparent']) headers.delete(k);
    let size = 0, chunks = [];
    return {
      push(value) {
        if (!chunks) return;
        size += value.byteLength;
        if (size > 4 * 1024 * 1024) { chunks = null; reject('too_large'); }
        else chunks.push(value);
      },
      complete() {
        if (!chunks) return;
        if (!size) return reject('empty');
        if (Date.now() >= now + ttl) return reject('stale');
        const body = Buffer.concat(chunks, size);
        try { JSON.parse(body.toString('utf8')); } catch { return reject('invalid_json'); }
        summary.cache_stored = true;
        finish({ body, headers, until: now + ttl, at: now - age });
      },
    };
  }
}
