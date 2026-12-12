import test from 'node:test';
import assert from 'node:assert/strict';
import { analyze, headerAuc, restoreActivity, timingReport } from './relay_analysis.mjs';

const row = (seq, overrides = {}) => ({
  run: 'a', seq, request_id: 'request-' + seq, attempt: 1, model: 'm',
  status: 200, started: seq * 10000, elapsed_ms: 2000, headers_ms: 1000,
  gap_ms: seq === 1 ? null : 10000, pending: 0, result: 'output',
  ...overrides,
});
const map = rows => new Map(rows.map(r => [r.run + '/' + r.seq,r]));

test('activity handles partial logs, out-of-order completion, idle periods and restarts', () => {
  const rows = [row(2),row(1),row(3,{started:320000,gap_ms:300000}),row(9,{run:'b'}),
    row(10,{run:'b',active_ms:90000}),row(11,{run:'b'}),row(6,{started:380000})];
  restoreActivity(rows);
  assert.deepEqual(rows.map(r=>r.active_ms),[10000,0,0,undefined,90000,100000,undefined]);
});

test('analysis excludes 429, retries, and unrelated previous decisions', () => {
  const a = analyze(map([
    row(1,{result:'overload'}), row(2,{previous_seq:1,decision_gap_ms:1000}),
    row(3,{attempt:2,result:'overload'}),row(4,{status:429,result:'other'}),
    row(5,{previous_seq:3,decision_gap_ms:500,pending:1}),
    row(6,{previous_seq:5,decision_gap_ms:1000,model:'other'}),
    row(7,{previous_seq:6,decision_gap_ms:1000,model:'other',request_id:'request-6'}),
    row(8,{run:'b',previous_seq:1,decision_gap_ms:1000}),
  ]));
  assert.equal(a.count,6);
  assert.deepEqual(a.latest.map(g=>g.n),[2,0]);
  assert.equal(a.previous[0].n,1);
  assert.deepEqual(a.gapAfter[0].map(g=>g.n),[1,1,0,0,0]);
  assert.equal(a.phase[1].n,2);
  assert.equal(a.score,null);
});

test('header scoring respects ties and uses unseen later attempts for validation', () => {
  assert.equal(headerAuc([row(1),row(2,{result:'overload'})]).auc,0.5);
  const rows = Array.from({length:90},(_,i)=>row(i+1,{
    result: i%2 ? 'output':'overload', headers_ms: ((i<60) === (i%2===0)) ? 1500:600,
  }));
  const result=analyze(map(rows.reverse()));
  assert.equal(result.train.auc,1);
  assert.equal(result.score,0);
  assert.equal(result.test.outputs,15);
  assert.ok(timingReport(map(rows)).join(' ').includes('AUC 0.000'));
});

test('only HTTP 200 contributes to early header signal', () => {
  const rows=[row(1,{status:503,result:'overload'}),row(2,{headers_ms:null}),row(3,{headers_ms:2000})];
  assert.deepEqual(analyze(map(rows)).headers.map(g=>g.n),[0,1,0,0,0]);
});
