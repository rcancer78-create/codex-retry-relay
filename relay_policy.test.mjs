import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ModelQueue, ModelsCache } from './relay_policy.mjs';
import { EventEmitter } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';

test('a single owner gets one deep retry per three contested slots', async () => {
  const q = new ModelQueue(0, { spacing: 2 }), sent = [];
  q.cooldown(Date.now()+50);
  await Promise.all(['d','d','d','1','2','3','4'].map(owner => q.enqueue({
    owner, first:()=>owner!=='d', deep:()=>owner==='d', deadline:Date.now()+2000,
    signal:new AbortController().signal, observe(){}, dispatch(){sent.push(owner);return true;}
  })));
  assert.equal(sent.join(''),'d12d34d');
});

test('retry gate lets fresh calls through and expires queued deadlines', async () => {
  const q = new ModelQueue(0), events = [];
  q.retryUntil = Date.now()+120;
  const retry = enqueue(q,events,'retry',false);
  const expired = q.enqueue({ first:()=>false, deadline:Date.now()+30, signal:new AbortController().signal,
    observe(){}, dispatch(){assert.fail('expired retry dispatched');} });
  await enqueue(q,events,'fresh',true);
  assert.equal(await expired,'hold');
  await retry;
  assert.deepEqual(events.map(x=>x.id),['fresh','retry']);
});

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

test('spare sends use only free room and yield to queued work and cooldowns', async () => {
  const q = new ModelQueue(3), yes = () => true;
  assert.equal(q.trySpare(2, yes), true);
  assert.equal(q.trySpare(2, () => false), false);
  assert.equal(q.trySpare(2, yes), true);
  assert.equal(q.trySpare(2, yes), false);
  assert.equal(q.trySpare(9, yes), true);
  assert.equal(q.trySpare(9, yes), false);               // never above maxRpm
  const idle = new ModelQueue(0);
  idle.until = Date.now() + 1000;
  assert.equal(idle.trySpare(5, yes), false);
  idle.until = 0;
  idle.pending.push({});
  assert.equal(idle.trySpare(5, yes), false);
});

test('ModelsCache ignores non-numeric Age headers and skips storing when TTL is disabled mid-flight', async () => {
  const cache = new ModelsCache(60);
  const finish = cache.begin('k1', new EventEmitter());
  const cap = cache.capture({
    status: 200,
    headers: new Headers({ 'content-type': 'application/json', age: 'invalid' }),
  }, finish, {});
  cap.push(Buffer.from('{"models":[]}'));
  cap.complete();
  const hit = cache.get('k1');
  assert.ok(hit);
  assert.ok(Number.isFinite(hit.at));

  const finish2 = cache.begin('k2', new EventEmitter());
  const follower = cache.inflight.get('k2');
  const cap2 = cache.capture({
    status: 200,
    headers: new Headers({ 'content-type': 'application/json' }),
  }, finish2, {});
  cap2.push(Buffer.from('{"models":[]}'));
  cache.ttl = 0;
  cap2.complete();
  assert.equal(await follower, null);
  assert.equal(cache.entries.has('k2'), false);
});
