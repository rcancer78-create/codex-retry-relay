import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ModelQueue } from './relay_policy.mjs';
import { setTimeout as delay } from 'node:timers/promises';

function enqueue(queue, events, id, first, signal = new AbortController().signal) {
  return queue.enqueue({
    first: () => first, deadline: Date.now() + 3000, signal, observe() {},
    dispatch() { events.push({ id, time: Date.now() }); return true; },
  });
}

test('fresh turns get priority, but an older retry still runs after two turns', async () => {
  const q = new ModelQueue(19, { spacing: 5 });
  const events = [];
  q.cooldown(Date.now() + 80);
  await Promise.all(['retry', 'a', 'b', 'c'].map(id => enqueue(q, events, id, id !== 'retry')));
  assert.deepEqual(events.map(e => e.id), ['a', 'b', 'retry', 'c']);
});

test('cancelled queue members do not consume a sliding window slot', async () => {
  const q = new ModelQueue(1, { windowMs: 160 });
  const events = [];
  const ac = new AbortController();
  await enqueue(q, events, 'first', true);
  const cancelled = enqueue(q, events, 'skip', true, ac.signal);
  const last = enqueue(q, events, 'retry', false);
  ac.abort();
  assert.equal(await cancelled, 'cancelled');
  await last;
  assert.deepEqual(events.map(e => e.id), ['first', 'retry']);
  assert.ok(events[1].time - events[0].time >= 155);
});

test('new arrivals cannot bypass recovery spacing after the first wakeup', async () => {
  const q = new ModelQueue(0, { spacing: 120 });
  const events = [];
  q.cooldown(Date.now() + 70);
  await enqueue(q, events, 'first', false);
  await delay(5);
  await enqueue(q, events, 'next', true);
  assert.ok(events[1].time - events[0].time >= 115);
});

test('third and later attempts alternate with ordinary traffic without starving second attempts', async () => {
  const queue = new ModelQueue(0, { spacing: 3 });
  queue.cooldown(Date.now()+60);
  const order = [];
  await Promise.all(['new1','new2','new3','second','deep1','deep2','deep3','deep4'].map(id =>
    queue.enqueue({ first:()=>id.startsWith('new'), deep:()=>id.startsWith('deep'),
      deadline:Date.now()+2000, signal:new AbortController().signal, observe(){},
      dispatch(){ order.push(id); return true; } })));
  assert.deepEqual(order,['deep1','new1','deep2','new2','deep3','second','deep4','new3']);
});
