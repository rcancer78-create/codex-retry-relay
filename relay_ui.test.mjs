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
