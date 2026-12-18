import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RelayTelemetry } from './relay_ui.mjs';

function dashboard(t) {
  const runtime = { queuePending: 0 };
  const ui = new RelayTelemetry({
    logDir: import.meta.dirname, logPath: 'unused-test.log',
    config: { startedAt: Date.now() }, getRuntimeState: () => runtime,
  });
  t.after(() => ui.close());
  return { ui, runtime };
}

test('live scale leaves headroom for both counts and expires old peaks after 60s', t => {
  t.mock.timers.enable({ apis: ['Date'], now: 1_800_000_000_000 });
  const { ui, runtime } = dashboard(t);
  const scale = () => ui.snapshot().runtime.loadScale;
  assert.equal(scale(), 8);
  for (let i = 0; i < 4; i++) ui.onRequestStart({ id: String(i) });
  runtime.queuePending = 5;
  assert.equal(scale(), 8);
  for (let i = 4; i < 12; i++) ui.onRequestStart({ id: String(i) });
  assert.equal(scale(), 16);
  runtime.queuePending = 32;
  assert.equal(scale(), 64);
  runtime.queuePending = 0;
  t.mock.timers.tick(59_999);
  assert.equal(scale(), 64);
  t.mock.timers.tick(1);
  assert.equal(scale(), 16);
  ui.active.clear();
  t.mock.timers.tick(60_000);
  assert.equal(scale(), 8);
});

test('timeline categories account for every attempt without inventing an overload percentage', t => {
  const { ui } = dashboard(t);
  const started = Date.now();
  ui.onAttempt({ result: 'other', status: 500, started });
  ui.onAttempt({ result: 'other', status: 429, started });
  const bucket = ui.snapshot().series.find(b => b.other === 1);
  assert.equal(bucket.total, 2);
  assert.equal(bucket.overloadPct, null);
  assert.equal(bucket.output + bucket.overload + bucket.rate429 + bucket.timeout + bucket.other, bucket.total);
});

test('timeline counts prelude idle timeouts as timeouts', t => {
  const { ui } = dashboard(t);
  const started = Date.now();
  ui.onAttempt({ result: 'other', reason: 'prelude_idle_timeout', started });
  const bucket = ui.snapshot().series.find(b => b.timeout === 1);
  assert.ok(bucket);
  assert.equal(bucket.timeout, 1);
  assert.equal(bucket.other, 0);
});

test('speculative hedge wins count as saved and hedgeSaved instead of firstTry', t => {
  const { ui } = dashboard(t);
  ui.onRequestEnd({
    request_id: 'r1', method: 'POST', path: '/responses', attempts: 2, retries: 0, refused: 0,
    hedges: 1, won_by_hedge: true, response_completed: true, outcome: 'completed',
  });
  ui.onRequestEnd({
    request_id: 'r2', method: 'POST', path: '/responses', attempts: 1, retries: 0, refused: 0,
    response_completed: true, outcome: 'completed',
  });
  const { kpi } = ui.snapshot();
  assert.equal(kpi.firstTry, 1);
  assert.equal(kpi.hedgeSaved, 1);
  assert.equal(kpi.saved, 1);
  assert.equal(kpi.retried, 0);
});

test('snapshot retains attempts belonging to older visible recentRequests', t => {
  const { ui } = dashboard(t);
  const now = Date.now();
  ui.onAttempt({ request_id: 'old-req', seq: 1, attempt: 1, result: 'output', started: now - 5000 });
  ui.onRequestEnd({
    request_id: 'old-req', method: 'POST', path: '/responses', attempts: 1, retries: 0, refused: 0,
    response_completed: true, outcome: 'completed',
  });
  for (let i = 0; i < 130; i++) {
    ui.onAttempt({ request_id: 'newer-' + i, seq: i + 2, attempt: 1, result: 'output', started: now - 1000 + i });
  }
  const snap = ui.snapshot();
  assert.ok(snap.recentRequests.some(r => r.request_id === 'old-req'));
  assert.ok(snap.recentAttempts.some(a => a.request_id === 'old-req'));
  assert.equal(snap.recentAttempts[0].seq, 131);
});

test('snapshot splits clientGone waiting vs streaming and summarizes models and hedges', t => {
  const { ui } = dashboard(t);
  const now = Date.now();
  ui.onAttempt({ request_id: 'a1', seq: 1, attempt: 1, model: 'm-fast', result: 'output', elapsed_ms: 4000, started: now });
  ui.onAttempt({ request_id: 'a2', seq: 2, attempt: 1, model: 'm-slow', result: 'overload', elapsed_ms: 8000, started: now });
  ui.onAttempt({ request_id: 'a2', seq: 3, attempt: 2, model: 'm-slow', result: 'output', elapsed_ms: 10000, started: now });
  ui.onRequestEnd({
    request_id: 'g1', method: 'POST', path: '/responses', attempts: 1, retries: 0, refused: 0,
    response_completed: false, outcome: 'client_gone_before_completed', commit_reason: null,
  });
  ui.onRequestEnd({
    request_id: 'g2', method: 'POST', path: '/responses', attempts: 1, retries: 0, refused: 0,
    response_completed: false, outcome: 'client_gone_before_completed', commit_reason: 'response.output_item.added',
  });
  ui.onRequestEnd({
    request_id: 'h1', method: 'POST', path: '/responses', attempts: 2, retries: 1, refused: 1,
    hedges: 1, won_by_hedge: true, response_completed: true, outcome: 'completed',
  });
  const { kpi } = ui.snapshot();
  assert.equal(kpi.clientGone, 2);
  assert.equal(kpi.clientGoneWaiting, 1);
  assert.equal(kpi.clientGoneStreaming, 1);
  assert.deepEqual(kpi.hedges, { calls: 1, sent: 1, won: 1 });
  assert.equal(kpi.byModel[0].model, 'm-slow');
  assert.equal(kpi.byModel[0].overloadPct, 50);
  assert.equal(kpi.byModel[0].outP50, 10000);
  assert.equal(kpi.byModel[1].model, 'm-fast');
  assert.equal(kpi.byModel[1].overloadPct, 0);
});

test('snapshot aggregates response byte sizes for completed model calls', t => {
  const { ui } = dashboard(t);
  ui.onRequestEnd({
    request_id: 'bytes-1', method: 'POST', path: '/responses', attempts: 1,
    response_completed: true, outcome: 'completed', response_bytes: 120,
  });
  ui.onRequestEnd({
    request_id: 'bytes-2', method: 'POST', path: '/responses', attempts: 1,
    response_completed: true, outcome: 'completed', response_bytes: 380,
  });
  const { kpi } = ui.snapshot();
  assert.deepEqual(kpi.responseBytes, { p50: 120, p90: 120, max: 380 });
});
