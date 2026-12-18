// Is the relay still needed? Reads relay.log and its archives and checks whether the Pro account's
// model calls have been getting through on the first attempt.
//
// usage: node relay_status.mjs [--hours 48 | --minutes 30] [--min-requests 20] [--log path\to\relay.log]
// exit code: 0 = relay looks unnecessary, 1 = relay is still saving requests, 2 = not enough data
//
// What counts as "the relay helped": a model call (POST /responses) that needed more than one attempt,
// or any overload signal (SSE server_is_overloaded, HTTP 5xx, 429 with an overload code, give-up).
// Count upstream rate limits separately from requests completed after a route cooldown.
// Only lines with a full timestamp ("2026-12-11 16:37:34+10:00 ...") are used; older time-only lines are skipped.
import { restoreActivity, timingReport } from './relay_analysis.mjs';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const argv = process.argv.slice(2);
const arg = (name, def) => { const i = argv.lastIndexOf('--' + name); return i === -1 ? def : argv[i + 1]; };
const lastOpt = (name) => { const i = argv.lastIndexOf('--' + name); return i === -1 ? null : { i, val: argv[i + 1] }; };
const hoursOpt = lastOpt('hours');
const minsOpt = lastOpt('minutes');
const USE_MINUTES = Boolean(minsOpt && (!hoursOpt || minsOpt.i > hoursOpt.i));
const WINDOW_VAL = USE_MINUTES ? Number(minsOpt.val) : Number(hoursOpt ? hoursOpt.val : 48);
const WINDOW_MS = USE_MINUTES ? WINDOW_VAL * 60e3 : WINDOW_VAL * 3600e3;
const MIN_REQ = Number(arg('min-requests', 20));
const HERE = path.dirname(fileURLToPath(import.meta.url));
const LOG = arg('log', path.join(HERE, 'relay.log'));
if (!(WINDOW_VAL > 0) || !(MIN_REQ >= 1)) {
  console.error('usage: node relay_status.mjs [--hours 48 | --minutes 30] [--min-requests 20] [--log relay.log]');
  process.exit(2);
}

const STAMP = /^(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d)([+-]\d\d:\d\d) (.*)$/;
const lines = [];
let legacy = 0;
const prefix = path.basename(LOG) + '.';
const dir = path.dirname(LOG);
let archives = [];
try {
  archives = fs.readdirSync(dir).filter(name =>
    name.startsWith(prefix) && /^(?:1|\d{13})$/.test(name.slice(prefix.length))
  ).sort().map(name => path.join(dir, name));
} catch {}
for (const file of [...archives, LOG]) {
  let text;
  try { text = fs.readFileSync(file, 'utf8'); } catch { continue; }
  for (const line of text.split(/\r?\n/)) {
    if (!line) continue;
    const m = STAMP.exec(line);
    if (!m) { legacy++; continue; }
    lines.push({ t: Date.parse(`${m[1]}T${m[2]}${m[3]}`), day: m[1], hm: m[2].slice(0, 5), msg: m[4].replace(/^\[[0-9a-f]{8}\] /, '') });
  }
}
if (!lines.length) {
  console.log(`В ${LOG} нет строк с полной датой${legacy ? ` (строк старого формата: ${legacy})` : ''}. Данных пока нет.`);
  process.exit(2);
}

const now = Date.now();
const from = now - WINDOW_MS;
const firstT = lines[0].t;
const coveredMs = Math.max(0, now - Math.max(firstT, from));
const fmtLabel = USE_MINUTES ? `${WINDOW_VAL} мин` : `${WINDOW_VAL} ч`;
const fmtCovered = (ms) => USE_MINUTES ? `${Math.round(ms / 60e3)} мин` : `${(ms / 3600e3).toFixed(1)} ч`;

const OVERLOAD_LINE = [
  [/overload event/, 'SSE overload'],
  [/: HTTP 5\d\d /, 'HTTP 5xx'],
  [/: HTTP 429 .*(server_is_overloaded|service_unavailable|model_at_capacity)/, '429 overload'],
  [/^giving up/, 'релей сдался'],
  [/net fail/, 'сетевой сбой'],
];
const RATE_LIMIT = /: HTTP 429 .*(turn_rate_limit|route_rate_limit|usage_limit|rate_limit)/;

const days = new Map();     // day -> stats
const dayOf = (d) => {
  if (!days.has(d)) days.set(d, { calls: 0, first: 0, retried: 0, failed: 0, overload: 0, rate: 0 });
  return days.get(d);
};
const total = { calls: 0, first: 0, retried: 0, saved: 0, hedgeSaved: 0, failed: 0, gone: 0, goneWaiting: 0, goneStreaming: 0, overload: 0, rate: 0, upstreamReq: 0, refusedSum: 0, newCalls: 0 };
const kinds = new Map();
const firstEvent = [];
const durations = [], texts = [], sse = [];
const observations = new Map();
const activity = [], queueTimes = [];
const cacheCounts = { hit: 0, joined: 0, miss: 0, bypass: 0 };
const cacheReasons = new Map();
let suppressed = 0, forwarded = 0, modelGets = 0, originalBytes = 0, compressedBytes = 0;
let stored = 0, legacyMiss = 0;
const history = [];
let attemptTimeouts = 0;
const failures = new Map();
const attempts = new Map();
const spare = { calls: 0, sent: 0, won: 0 };
const imageStats = new Map();
let reachedSecond = 0, finishedSecond = 0, cancelledParallel = 0;
let lastSignal = null;
let routeWaits = 0, routeCompleted = 0, routeRecovered = 0;
const completedUsage = [];

for (const l of lines) {
  if (l.msg.startsWith('attempt_summary ')) {
    try {
      const row = JSON.parse(l.msg.slice('attempt_summary '.length));
      if (row.run && Number.isInteger(row.seq) && Number.isFinite(row.started)) {
        history.push(row);
        if (row.started >= from) observations.set(row.run + '/' + row.seq, row);
      }
    } catch { /* incomplete last log line */ }
    continue;
  }
  if (l.t < from) continue;
  if (l.msg.startsWith('request_summary ')) {
    let s;
    try { s = JSON.parse(l.msg.slice('request_summary '.length)); } catch { continue; }
    if (s.method === 'GET' && s.path === '/models') modelGets++;
    if (s.method === 'GET' && s.path === '/models' && Object.hasOwn(cacheCounts, s.models_cache)) {
      cacheCounts[s.models_cache]++;
      if (s.cache_stored) stored++;
      if (Array.isArray(s.cache_reasons)) {
        for (const key of new Set(s.cache_reasons)) cacheReasons.set(key,(cacheReasons.get(key) || 0)+1);
      } else if (s.models_cache === 'miss' && !s.cache_stored) legacyMiss++;
    }
    if (s.method !== 'POST' || s.path !== '/responses') continue;
    if (s.response_completed && Number.isSafeInteger(s.uncached_tokens)) completedUsage.push(s);
    if (s.models_etag === 'suppressed') suppressed++;
    if (s.models_etag === 'forwarded') forwarded++;
    if (s.gzip_bytes && s.attempts) {
      originalBytes += s.req_bytes * s.attempts;
      compressedBytes += s.gzip_bytes * s.attempts;
    }
    if (s.queue_ms > 0) queueTimes.push(s.queue_ms);
    attemptTimeouts += s.timeouts || 0;
    const d = dayOf(l.day);
    total.calls++; d.calls++;
    const ok = s.response_completed === true && s.outcome === 'completed';
    if (s.route_wait_ms > 0) {
      routeWaits++;
      if (ok) routeCompleted++;
    }
    if (ok && s.route_limits > 0 && s.retries > 0) routeRecovered++;
    const gone = s.outcome === 'client_gone_before_completed';
    if (gone) {
      total.gone++;
      if (s.commit_reason) total.goneStreaming++;
      else total.goneWaiting++;
    }
    else if (!ok) {
      total.failed++; d.failed++;
      const reason = s.error_code || (s.outcome === 'completed' ? 'unconfirmed' : s.outcome);
      failures.set(reason, (failures.get(reason) || 0) + 1);
    }
    if (Number.isInteger(s.input_images)) {
      const key = s.input_images === 0 ? '0' : s.input_images < 4 ? '1–3' : '4+';
      const g = imageStats.get(key) ?? { calls: 0, sent: 0, refused: 0 };
      g.calls++; g.sent += s.attempts || 0; g.refused += s.refused || 0;
      imageStats.set(key, g);
    }
    if (s.hedges > 0) {
      spare.calls++; spare.sent += s.hedges;
      if (s.won_by_hedge) spare.won++;
    }
    if (s.parallel === 1 && !s.hedges && s.attempts >= 2) {
      reachedSecond++;
      if (ok && s.attempts === 2) finishedSecond++;
    }
    const group = attempts.get(s.attempts) || { count: 0, ok: 0, times: [] };
    group.count++;
    if (ok) {
      group.ok++;
      if (Number.isFinite(s.first_event_ms)) group.times.push(s.first_event_ms);
      if (Number.isFinite(s.first_activity_ms)) activity.push(s.first_activity_ms);
      if (Number.isFinite(s.first_text_ms)) texts.push(s.first_text_ms);
      if (Number.isFinite(s.first_sse_ms)) sse.push(s.first_sse_ms);
      if (Number.isFinite(s.total_ms)) durations.push(s.total_ms);
    }
    attempts.set(s.attempts, group);
    // v4.3+: refused = attempts the server turned down. attempts also counts parallel attempts that were
    // merely cancelled (--parallel), so it is only a fallback for older log lines.
    const refused = typeof s.refused === 'number' ? s.refused : s.attempts - 1;
    if (typeof s.refused === 'number') { total.upstreamReq += s.attempts; total.refusedSum += s.refused; total.newCalls++; }
    if (typeof s.refused === 'number')
      cancelledParallel += s.cancelled_parallel ?? (s.parallel > 1 ? Math.max(0, s.attempts - refused - 1) : 0);
    const retried = s.retries == null ? refused > 0 && s.attempts > 1 : s.retries > 0;
    const hedgeSaved = !retried && s.won_by_hedge === true;
    if (retried) {
      total.retried++; d.retried++;
      if (ok) total.saved++;
      lastSignal = l;
    } else if (hedgeSaved) {
      if (ok) total.hedgeSaved++;
      lastSignal = l;
    } else if (s.attempts >= 1 && ok) { total.first++; d.first++; }
    if (typeof s.first_event_ms === 'number' && ok) firstEvent.push(s.first_event_ms);
    continue;
  }
  if (RATE_LIMIT.test(l.msg)) { total.rate++; dayOf(l.day).rate++; continue; }
  for (const [re, name] of OVERLOAD_LINE) {
    if (re.test(l.msg)) {
      total.overload++; dayOf(l.day).overload++;
      kinds.set(name, (kinds.get(name) || 0) + 1);
      lastSignal = l;
      break;
    }
  }
}

const pct = (a, b) => (b ? Math.round((100 * a) / b) + '%' : '-');
const median = (a) => {
  if (!a.length) return null;
  const s = [...a].sort((x, y) => x - y);
  return (s[Math.floor((s.length - 1) / 2)] + s[Math.floor(s.length / 2)]) / 2;
};

console.log(`Окно: последние ${fmtLabel}, данные в логе есть за ${fmtCovered(coveredMs)}` +
  (legacy ? ` (пропущено строк старого формата без даты: ${legacy})` : ''));
console.log('');
console.log('День        Запросов  С 1-й попытки  С повтором  Ошибок  Сигналов сбоев  429 лимиты');
for (const [day, d] of [...days].sort()) {
  console.log(`${day}  ${String(d.calls).padStart(8)}  ${String(d.first).padStart(7)} (${pct(d.first, d.calls).padStart(4)})  ${String(d.retried).padStart(10)}  ${String(d.failed).padStart(6)}  ${String(d.overload).padStart(19)}  ${String(d.rate).padStart(10)}`);
}
console.log('');
console.log(`Вызовов модели (POST /responses): ${total.calls}`);
console.log(`  прошли с первой попытки:   ${total.first} (${pct(total.first, total.calls)})`);
if (total.hedgeSaved) console.log(`  ускорено запасной копией:  ${total.hedgeSaved} (${pct(total.hedgeSaved, total.calls)})`);
console.log(`  понадобился повтор:        ${total.retried}, из них релей довёл до ответа: ${total.saved}`);
console.log(`  завершились ошибкой:       ${total.failed}`);
if (total.gone) console.log(`  клиент отключился до завершения:    ${total.gone} (до вывода: ${total.goneWaiting}, во время стриминга: ${total.goneStreaming})`);
if (total.newCalls) {
  console.log(`  запросов к серверу на вызов: ${(total.upstreamReq / total.newCalls).toFixed(1)} (отказов ${total.refusedSum}, оборванных параллельных ${cancelledParallel}; по ${total.newCalls} вызовам с полем refused)`);
}
if (spare.calls) console.log(`  Запасные попытки: отправлено ${spare.sent} в ${spare.calls} вызовах, первыми ответили в ${spare.won} (${pct(spare.won, spare.calls)})`);
{
  const modelStats = new Map();
  for (const row of observations.values()) {
    if ((row.result !== 'output' && row.result !== 'overload') || !row.model) continue;
    const g = modelStats.get(row.model) ?? { n: 0, ov: 0, outMs: [] };
    g.n++;
    if (row.result === 'overload') g.ov++;
    else if (Number.isFinite(row.elapsed_ms)) g.outMs.push(row.elapsed_ms);
    modelStats.set(row.model, g);
  }
  if (modelStats.size > 1) {
    console.log('  По моделям (перегрузки / медиана до вывода):');
    for (const [m, g] of [...modelStats].sort((a, b) => b[1].n - a[1].n)) {
      const medOut = median(g.outMs);
      console.log(`    ${m} — ${g.ov}/${g.n} (${pct(g.ov, g.n)})${medOut === null ? '' : ', вывод ' + (medOut / 1000).toFixed(1) + ' с'}`);
    }
  }
}
if (imageStats.size > 1) for (const key of ['0', '1–3', '4+']) {
  const g = imageStats.get(key);
  if (g) console.log(`  Картинок в запросе ${key} · вызовов ${g.calls}, отказов ${g.refused}/${g.sent} (${pct(g.refused, g.sent)})`);
}
{
  const cut = [...observations.values()].filter((x) => (x.reason === 'content_timeout' || x.reason === 'prelude_idle_timeout') && Number.isFinite(x.elapsed_ms));
  if (cut.length) {
    const silent = cut.map((x) => Math.max(0, x.elapsed_ms - Math.max(x.last_event_ms ?? x.headers_ms ?? 0, x.last_heartbeat_ms ?? 0)));
    console.log(`  Таймауты ожидания вывода: ${cut.length}, из них с сигналами очереди ${cut.filter((x) => x.heartbeats > 0).length}; медиана тишины перед обрывом ${(median(silent) / 1000).toFixed(1)} с`);
  }
}
if (reachedSecond) console.log(`  В последовательном режиме до второй попытки дошло ${reachedSecond}, на ней завершилось ${finishedSecond} (${pct(finishedSecond, reachedSecond)})`);
for (const [reason, count] of failures) console.log(`  ${reason} — ${count}`);
for (const [n, g] of [...attempts].sort(([a], [b]) => a - b)) {
  const ms = median(g.times);
  console.log(`  Попыток ${n} · завершено ${g.ok}/${g.count}${ms === null ? '' : ' · медиана до выдачи ' + (ms / 1000).toFixed(1) + ' с'}`);
}
for (const [label, values] of [['первого текста, вызова инструмента или рассуждения', activity], ['первого SSE от сервера', sse], ['первого текста', texts], ['закрытия запроса', durations]]) {
  if (values.length) console.log(`  Медиана до ${label} — ${(median(values) / 1000).toFixed(1)} с (${values.length})`);
}
if (observations.size) {
  restoreActivity(history);
  // Adjacent dispatches may overlap. Only compare distinct calls whose preceding
  // decision was already available at dispatch. Never join across restarts.
  const groups = new Map();
  const add = (key, row, order = null) => {
    const counts = groups.get(key) || { n: 0, overload: 0, order };
    counts.n++;
    if (row.result === 'overload') counts.overload++;
    groups.set(key, counts);
  };
  const known = row => row?.result === 'output' || row?.result === 'overload';
  for (const row of observations.values()) {
    if (!known(row)) continue;
    add(row.seq % 2 ? 'Нечётная отправка' : 'Чётная отправка', row);
    if (row.attempt !== 1) {
      if (row.attempt === 2) add('Вторая попытка', row);
      continue;
    }
    add('Первая попытка', row);
    const windowStart = new Date(Math.floor(row.started / 600000) * 600000);
    const label = windowStart.toLocaleString('ru-RU', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });
    add('10 мин с ' + label, row, windowStart.getTime());
    add(row.pending ? 'Есть другие попытки в ожидании' : 'Других ожидающих нет', row);
    add(row.bytes < 500000 ? 'Размер < 500 КБ' : row.bytes < 1000000 ? 'Размер 500–999 КБ' : 'Размер ≥ 1 МБ', row);
    const prev = observations.get(row.run + '/' + row.previous_seq);
    if (!known(prev) || row.seq !== prev.seq + 1 || row.pending || row.model !== prev.model ||
        row.request_id === prev.request_id) continue;
    add(prev.result === 'overload' ? 'После отказа другого запроса' : 'После начала другого ответа', row);
    if (row.decision_gap_ms <= 10000) {
      add(prev.bytes < 500000 ? 'До 10 с после запроса < 500 КБ' : 'До 10 с после запроса ≥ 500 КБ', row);
    }
  }
  console.log('Перегрузки среди попыток с известным исходом (перегрузка или начало ответа)');
  console.log('  Время, размер, соседние запросы и ожидание учитываются только для первых попыток.');
  for (const [label, g] of [...groups].sort(([a, ga], [b, gb]) =>
    ga.order != null && gb.order != null ? ga.order - gb.order : a.localeCompare(b, 'ru')))
    console.log(`  ${label} — ${g.overload}/${g.n} (${pct(g.overload, g.n)})`);
}
for (const line of timingReport(observations)) console.log(line);
const directRows = [...observations.values()].filter(x => typeof x.socket_reused === 'boolean');
const firstById = new Map([...observations.values()].filter(x => x.attempt === 1).map(x => [x.request_id, x]));
const previousGroup = new Map(), groupCounts = new Map();
for (const row of [...firstById.values()].sort((a,b) => a.started - b.started)) {
  if (!row.cache_group || !['output','overload'].includes(row.result)) continue;
  const key = [row.run, row.model, row.plan, row.cache_group].join('/');
  const prev = previousGroup.get(key);
  previousGroup.set(key, row);
  if (!prev || row.started < prev.started + prev.elapsed_ms || row.started - prev.started > 60000) continue;
  const counts = groupCounts.get(prev.result) ?? { n: 0, refused: 0 };
  counts.n++;
  if (row.result === 'overload') counts.refused++;
  groupCounts.set(prev.result, counts);
}
for (const [result, g] of groupCounts) {
  console.log(`Тот же ключ кэша за 60 с, первые попытки после ${result === 'output' ? 'вывода' : 'перегрузки'} — перегрузок ${g.refused}/${g.n}`);
}
const usageGroups = new Map();
const byAttempt = new Map(history.map(x => [x.request_id + '/' + x.attempt, x]));
const retryStats = new Map();
for (const row of observations.values()) {
  if (row.attempt < 2) continue;
  const prev = byAttempt.get(row.request_id + '/' + (row.previous_attempt ?? row.attempt - 1));
  if (!prev || prev.result !== 'overload' || typeof prev.fast_overload !== 'boolean') continue;
  const gap = row.retry_gap_ms ?? (row.started - prev.started - prev.elapsed_ms);
  if (!(gap >= 0)) continue;
  const key = (prev.fast_overload ? 'быстрый' : 'обычный') + ' отказ, пауза ' +
    (gap < 1500 ? '<1,5 с' : gap < 3500 ? '1,5–3,5 с' : '≥3,5 с');
  const g = retryStats.get(key) ?? { n:0, output:0, fast:0 };
  g.n++;
  if (row.result === 'output') g.output++;
  if (row.fast_overload) g.fast++;
  retryStats.set(key,g);
}
for (const [label,g] of retryStats)
  console.log(`Повторы — ${label}, начало вывода ${g.output}/${g.n}, быстрых отказов ${g.fast}`);
for (const s of completedUsage) {
  const row = firstById.get(s.request_id);
  const prev = byAttempt.get(s.request_id + '/' + (s.won_attempt - 1));
  const group = [row?.plan ?? 'прочие', row?.model ?? '—',
    s.attempts === 1 ? 'сразу' : s.parallel === 1 && !s.hedges && prev?.result === 'overload' && typeof prev.fast_overload === 'boolean'
      ? (prev.fast_overload ? 'после быстрого отказа' : 'после обычного отказа') : 'прочие повторы'].join(' / ');
  if (!usageGroups.has(group)) usageGroups.set(group, []);
  usageGroups.get(group).push(s.uncached_tokens);
}
for (const [group, values] of usageGroups) {
  console.log(`Кэш входа, ${group} — медиана вне кэша ${median(values)}, менее 256 токенов у ${values.filter(x => x < 256).length}/${values.length}`);
}
for (const reused of [false, true]) {
  const rows = directRows.filter(x => x.attempt === 1 && x.socket_reused === reused && ['overload','output'].includes(x.result));
  if (!rows.length) continue;
  const times = rows.filter(x => x.result === 'output' && Number.isFinite(x.post_sse_ms)).map(x => x.post_sse_ms);
  console.log(`Первичные запросы, ${reused ? 'повторное' : 'новое'} соединение — перегрузок ${rows.filter(x => x.result === 'overload').length}/${rows.length}, от SSE до вывода ${median(times) ?? '—'} мс (медиана)`);
}
if (total.calls) console.log(`GET /models на 100 вызовов — ${(100 * modelGets / total.calls).toFixed(1)} (${modelGets}/${total.calls})`);
if (suppressed || forwarded) console.log(`x-models-etag — исключено ${suppressed}, передано ${forwarded}`);
if (originalBytes) console.log(`gzip POST — ${compressedBytes} из ${originalBytes} байт по попыткам`);
if (Object.values(cacheCounts).some(Boolean)) {
  console.log(`GET /models — кэш ${cacheCounts.hit}, объединено ${cacheCounts.joined}, промахов ${cacheCounts.miss}, обход кэша ${cacheCounts.bypass}, сохранено ${stored}`);
  if (cacheReasons.size) console.log('  Причины отказа от сохранения или обхода кэша (могут сочетаться) — ' +
    [...cacheReasons].sort((a,b) => b[1]-a[1]).map(([key,n]) => key+' '+n).join(', '));
  if (legacyMiss) console.log('  Промахов без данных о сохранении в старом журнале — ' + legacyMiss);
}
if (queueTimes.length) {
  queueTimes.sort((a,b) => a-b);
  console.log(`Ожидание в очереди — ${queueTimes.length} вызовов, медиана ${median(queueTimes)} мс, p95 ${queueTimes[Math.ceil(queueTimes.length * 0.95)-1]} мс`);
}
if (attemptTimeouts) console.log(`Тайм-аутов до начала выдачи — ${attemptTimeouts}`);
const med = median(firstEvent);
if (med !== null) console.log(`  медиана до первого вывода: ${(med / 1000).toFixed(1)} с`);
console.log(`Сигналов сбоев: ${total.overload}${kinds.size ? ' (' + [...kinds].map(([k, v]) => `${k}: ${v}`).join(', ') + ')' : ''}`);
if (total.rate) console.log(`HTTP 429 от сервера по лимитам — ${total.rate}`);
if (routeWaits || routeRecovered)
  console.log(`Запросов с паузой из-за лимита маршрута — ${routeWaits}, из них завершено ${routeCompleted}. Успешных повторов после собственного 429 — ${routeRecovered}.`);
if (lastSignal) {
  const ago = (now - lastSignal.t) / 3600e3;
  console.log(`Последний повтор или сбой: ${lastSignal.day} ${lastSignal.hm} (${ago < 1 ? Math.round(ago * 60) + ' мин' : ago.toFixed(1) + ' ч'} назад)`);
}
console.log('');

if (total.saved || total.hedgeSaved) {
  const parts = [];
  if (total.saved) parts.push(`после повторов завершилось ${total.saved}`);
  if (total.hedgeSaved) parts.push(`запасной копией до отказа — ${total.hedgeSaved}`);
  console.log(`ИТОГ: ${parts.join(', ')} вызовов модели. Релей пока полезен.`);
  process.exit(1);
}
if (total.failed || total.gone || total.overload || total.first !== total.calls) {
  console.log('ИТОГ: есть сбои или неподтверждённые ответы. Недостаточно данных для отключения релея.');
  process.exit(2);
}
if (total.calls < MIN_REQ || coveredMs < WINDOW_MS * 0.9) {
  const need = [];
  if (total.calls < MIN_REQ) need.push(`нужно не меньше ${MIN_REQ} вызовов модели, сейчас ${total.calls}`);
  if (coveredMs < WINDOW_MS * 0.9) need.push(`лог покрывает ${fmtCovered(coveredMs)} из ${fmtLabel}`);
  console.log(`ИТОГ: перегрузок не видно, но данных мало (${need.join('; ')}). Поработайте на Pro ещё и запустите снова.`);
  process.exit(2);
}
console.log(`ИТОГ: похоже, релей больше не нужен — ${total.calls} вызовов за ${fmtLabel}, все с первой попытки, ни одного сигнала перегрузки.`);
console.log('Откат: раздел «Откат» в README.md (убрать codex_relay из config.toml, stop.cmd, убрать автозапуск).');
process.exit(0);
