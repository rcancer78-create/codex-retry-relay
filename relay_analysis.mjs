// First dispatches only. A timeout or HTTP rate limit must not be treated as
// either output or overload. Order by dispatch, not by completion.
const known = r => r?.result === 'overload' || r?.result === 'output';
const gapLabels = ['<1', '1–<3', '3–<10', '10–<30', '≥30'];
const phaseLabels = ['00–09','10–19','20–29','30–39','40–49','50–59'];
const activeLabels = ['<5','5–<15','15–<30','30–<60','≥60'];
const headerLabels = ['<2','2–<3','3–<4','4–<6','≥6'];
const bucket = (x, cuts) => cuts.filter(c => x >= c).length;

export function restoreActivity(rows) {
  // Older logs had no active_ms. Never infer a session start from a truncated
  // window. A reboot, missing sequence or clock reversal breaks continuity.
  const state = new Map();
  for (const r of rows.slice().sort((a,b) => a.seq - b.seq)) {
    const prev = state.get(r.run);
    let since = prev?.since;
    if (r.seq === 1 || r.gap_ms >= 300000) since = r.started;
    else if (!prev || prev.seq + 1 !== r.seq || r.started < prev.started) since = undefined;
    if (Number.isFinite(r.active_ms)) since = r.started - r.active_ms;
    else if (since !== undefined) r.active_ms = r.started - since;
    state.set(r.run, { seq: r.seq, started: r.started, since });
  }
}

// Rank probability for a randomly selected overload having slower headers
// than a randomly selected output. Give tied pairs half a point.
export function headerAuc(rows) {
  const sorted = rows.slice().sort((a,b) => a.headers_ms - b.headers_ms);
  let wins = 0, outputs = 0, overloads = 0;
  for (let i=0; i<sorted.length;) {
    let j=i, good=0, bad=0;
    while (j<sorted.length && sorted[j].headers_ms === sorted[i].headers_ms) {
      if (sorted[j++].result === 'overload') bad++;
      else good++;
    }
    wins += bad * (outputs + good/2);
    outputs += good;
    overloads += bad;
    i = j;
  }
  return { outputs, overloads, auc: outputs && overloads ? wins / (outputs * overloads) : null };
}

export function analyze(observations) {
  const rows = [...observations.values()].filter(r => known(r) && r.attempt === 1 && Number.isFinite(r.started))
    .sort((a,b) => a.started - b.started);
  const make = labels => labels.map(label => ({ label, n:0, overload:0 }));
  const gap = make(gapLabels), phase = make(phaseLabels), active = make(activeLabels), headers = make(headerLabels);
  const latest = make(['перегрузка','вывод']);
  const previous = make(['перегрузка','вывод']);
  const gapAfter = [make(gapLabels), make(gapLabels)];
  const add = (g,r) => { g.n++; if (r.result === 'overload') g.overload++; };
  const headerRows = [];
  for (const r of rows) {
    if (r.seq > 1 && Number.isFinite(r.gap_ms) && r.gap_ms >= 0)
      add(gap[bucket(r.gap_ms,[1000,3000,10000,30000])], r);
    add(phase[Math.floor(r.started / 10000) % 6], r);
    if (Number.isFinite(r.active_ms) && r.active_ms >= 0)
      add(active[bucket(r.active_ms, [300000,900000,1800000,3600000])],r);
    if (r.status === 200 && Number.isFinite(r.headers_ms) && r.headers_ms >= 0) {
      add(headers[bucket(r.headers_ms,[2000,3000,4000,6000])], r);
      headerRows.push(r);
    }
    // Only decisions already known when this request started. Do not include
    // another pending dispatch or the same request as its own predecessor.
    const prev = observations.get(r.run + '/' + r.previous_seq);
    if (!known(prev) || prev.seq >= r.seq || prev.model !== r.model ||
        prev.request_id === r.request_id || !Number.isFinite(r.decision_gap_ms) || r.decision_gap_ms < 0) continue;
    const idx = prev.result === 'overload' ? 0 : 1;
    add(latest[idx],r);
    if (r.seq === prev.seq + 1 && r.pending === 0) add(previous[idx],r);
    add(gapAfter[idx][bucket(r.decision_gap_ms,[1000,3000,10000,30000])],r);
  }
  // Don't choose the direction of prediction on the validation sample.
  const split = Math.floor(headerRows.length * 2/3);
  const cutoff = headerRows[split]?.started ?? Infinity;
  const train = headerAuc(headerRows.slice(0,split).filter(r => r.started + (r.elapsed_ms ?? 0) < cutoff));
  const test = headerAuc(headerRows.slice(split));
  const sufficient = [train,test].every(x => x.outputs >= 10 && x.overloads >= 10);
  const slow = train.auc >= 0.5;
  const score = sufficient ? (slow ? test.auc : 1-test.auc) : null;
  return { count:rows.length, gap, phase, active, headers, latest, previous, gapAfter, train, test, slow, score };
}

export function timingReport(observations) {
  const a = analyze(observations);
  if (!a.count) return [];
  const fmt = g => g.n ? g.overload + '/' + g.n + ' (' + Math.round(100*g.overload/g.n) + '%)' : '—';
  const line = (title, groups) => '  ' + title + '  ' + groups.map(g => g.label + ' · ' + fmt(g)).join('  |  ');
  const out = [
    'Перегрузки на первых попытках по времени отправки · ' + a.count + ' наблюдений',
    line('После предыдущей отправки, с',a.gap),
    line('Секунды минуты',a.phase),
    line('Активность релея, мин',a.active),
    line('Последний известный исход другого запроса',a.latest),
    line('Из них соседние отправки без пересечения',a.previous),
    line('После перегрузки, с',a.gapAfter[0]),
    line('После начала вывода, с',a.gapAfter[1]),
    line('Ожидание заголовков HTTP 200, с',a.headers),
  ];
  const n = a.test.outputs + a.test.overloads;
  if (a.score === null) out.push('  Для проверки прогноза по заголовкам недостаточно примеров обоих исходов.');
  else out.push('  Проверка на последней трети выборки — AUC ' + a.score.toFixed(3) +
    ' (' + n + ' попыток, перегрузок ' + a.test.overloads + '). Ориентир случайного порядка — 0,5. На первых ⅔ признаком выбрано ' +
    (a.slow ? 'долгое' : 'короткое') + ' ожидание заголовков.');
  return out;
}
